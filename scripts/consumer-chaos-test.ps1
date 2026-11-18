[CmdletBinding()]
param(
    [int]$EventCount = 200000,
    [string]$GroupId = "finbud-chaos-consumer",
    [string]$Topic = "EVENT_PROFILE_UPDATED_CHAOS",
    [string]$DLQTopic = "EVENT_PROFILE_UPDATED_DLQ",
    [int]$ConsumerBatchSize = 500,
    [int]$LoadgenBatchSize = 1000,
    [int]$LoadgenWorkers = 8,
    [ValidateSet("A", "B", "C")]
    [string]$KillConsumer = "B",
    [ValidateCount(3, 3)]
    [int[]]$Ports = @(2113, 2123, 2133),
    [int]$TimeoutSeconds = 600,
    [string]$KafkaContainer = "finbud-kafka",
    [string]$PostgresContainer = "finbud-postgres",
    [string]$PostgresUser = "finbud",
    [string]$PostgresDatabase = "finbud_db",
    [switch]$SkipBuild,
    [switch]$KeepConsumers
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
$artifactRoot = Join-Path $repoRoot ".consumer-chaos"
$runStamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
$runDirectory = Join-Path $artifactRoot "chaos-$runStamp"
$stateFile = Join-Path $runDirectory "consumer-cluster-state.json"
$loadgenExe = Join-Path $repoRoot "bin\loadgen.exe"
$loadgenStdout = Join-Path $runDirectory "loadgen.stdout.log"
$loadgenStderr = Join-Path $runDirectory "loadgen.stderr.log"
$runID = "chaos-$(Get-Date -Format 'yyyyMMddHHmmss')-$([guid]::NewGuid().ToString('N').Substring(0,8))"
$consumerExe = $null
$consumers = @()
$loadgenProcess = $null
$killed = $false
$result = "FAIL"

function Stop-OwnedProcess {
    param(
        [int]$ProcessId,
        [string]$ExpectedPath
    )

    $process = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if ($null -eq $process) {
        return
    }
    if ([System.IO.Path]::GetFullPath($process.Path) -ne [System.IO.Path]::GetFullPath($ExpectedPath)) {
        throw "Refusing to stop PID $ProcessId because its path does not match $ExpectedPath"
    }
    Stop-Process -Id $ProcessId -Force
}

function Test-MetricsEndpoint {
    param([int]$Port)

    try {
        $response = Invoke-WebRequest `
            -UseBasicParsing `
            -Uri "http://127.0.0.1:$Port/metrics" `
            -TimeoutSec 2
        return $response.StatusCode -eq 200
    } catch {
        return $false
    }
}

function Invoke-NativeCapture {
    param([scriptblock]$Command)

    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        $output = @(& $Command 2>&1)
        $exitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousPreference
    }

    return [pscustomobject]@{
        Output = $output
        ExitCode = $exitCode
    }
}

function Invoke-PostgresQuery {
    param([string]$Sql)

    $nativeResult = Invoke-NativeCapture {
        & docker exec $PostgresContainer `
            psql `
            -U $PostgresUser `
            -d $PostgresDatabase `
            -t `
            -A `
            -F "|" `
            -c $Sql
    }
    $output = @($nativeResult.Output)
    if ($nativeResult.ExitCode -ne 0) {
        throw "PostgreSQL query failed: $($output -join [Environment]::NewLine)"
    }
    return ($output | Where-Object { -not [string]::IsNullOrWhiteSpace($_) } | Select-Object -Last 1).Trim()
}

function Get-TopicEndOffset {
    param([string]$TopicName)

    $nativeResult = Invoke-NativeCapture {
        & docker exec $KafkaContainer `
            /opt/kafka/bin/kafka-get-offsets.sh `
            --bootstrap-server localhost:9092 `
            --topic $TopicName
    }
    $output = @($nativeResult.Output)
    if ($nativeResult.ExitCode -ne 0) {
        throw "Failed to read end offsets for $TopicName`: $($output -join [Environment]::NewLine)"
    }

    [long]$sum = 0
    foreach ($line in $output) {
        if ($line -match "^.+:\d+:(\d+)$") {
            $sum += [long]$Matches[1]
        }
    }
    return $sum
}

function Get-ConsumerGroupStatus {
    $nativeResult = Invoke-NativeCapture {
        & docker exec $KafkaContainer `
            /opt/kafka/bin/kafka-consumer-groups.sh `
            --bootstrap-server localhost:9092 `
            --describe `
            --group $GroupId
    }
    $output = @($nativeResult.Output)

    [long]$lag = 0
    $rows = @($output | Where-Object {
        $_ -match ("^" + [regex]::Escape($GroupId) + "\s")
    })
    foreach ($row in $rows) {
        $columns = @($row -split "\s+" | Where-Object { $_ -ne "" })
        if ($columns.Count -ge 6 -and $columns[5] -match "^\d+$") {
            $lag += [long]$columns[5]
        }
    }

    return [pscustomobject]@{
        Lag = $lag
        PartitionRows = $rows.Count
        Raw = $output
    }
}

function Get-ConsumerGroupMemberCount {
    $nativeResult = Invoke-NativeCapture {
        & docker exec $KafkaContainer `
            /opt/kafka/bin/kafka-consumer-groups.sh `
            --bootstrap-server localhost:9092 `
            --describe `
            --group $GroupId `
            --members `
            --verbose
    }
    $output = @($nativeResult.Output)
    return @($output | Where-Object {
        $_ -match ("^" + [regex]::Escape($GroupId) + "\s")
    }).Count
}

function Wait-ForInitialZeroLag {
    param([datetime]$Deadline)

    do {
        $status = Get-ConsumerGroupStatus
        if ($status.PartitionRows -eq 3 -and $status.Lag -eq 0) {
            return
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $Deadline)

    throw "Consumer group did not reach an initial zero-lag state before timeout"
}

if ($EventCount -le 0 -or $ConsumerBatchSize -le 0 -or $LoadgenBatchSize -le 0 -or $LoadgenWorkers -le 0) {
    throw "EventCount, batch sizes, and worker count must be positive"
}
if ($TimeoutSeconds -le 0) {
    throw "TimeoutSeconds must be positive"
}

New-Item -ItemType Directory -Path $runDirectory -Force | Out-Null
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)

Push-Location $repoRoot
try {
    Write-Host "Ensuring dedicated chaos topic exists (no topic or offset will be deleted/reset)..."
    $nativeResult = Invoke-NativeCapture {
        & docker exec $KafkaContainer `
            /opt/kafka/bin/kafka-topics.sh `
            --bootstrap-server localhost:9092 `
            --create `
            --if-not-exists `
            --topic $Topic `
            --partitions 3 `
            --replication-factor 1
    }
    $topicOutput = @($nativeResult.Output)
    if ($nativeResult.ExitCode -ne 0) {
        throw "Failed to ensure chaos topic exists: $($topicOutput -join [Environment]::NewLine)"
    }

    & (Join-Path $PSScriptRoot "start-consumer-cluster.ps1") `
        -GroupId $GroupId `
        -Topic $Topic `
        -BatchSize $ConsumerBatchSize `
        -Ports $Ports `
        -StartupTimeoutSeconds ([Math]::Min(60, $TimeoutSeconds)) `
        -KafkaContainer $KafkaContainer `
        -StateFile $stateFile `
        -SkipBuild:$SkipBuild

    $state = Get-Content -LiteralPath $stateFile -Raw | ConvertFrom-Json
    $consumerExe = $state.ConsumerExecutable
    $consumers = @($state.Consumers)

    if ((Get-ConsumerGroupMemberCount) -ne 3) {
        throw "Expected three Kafka group members before the workload"
    }
    Wait-ForInitialZeroLag -Deadline $deadline

    [long]$baselineRows = Invoke-PostgresQuery "SELECT count(*) FROM ingested_events;"
    [long]$baselineDistinct = Invoke-PostgresQuery "SELECT count(DISTINCT event_id) FROM ingested_events;"
    [long]$baselineDLQ = Get-TopicEndOffset -TopicName $DLQTopic

    Write-Host "Baseline rows=$baselineRows distinct=$baselineDistinct dlq_end_offset=$baselineDLQ"
    if (-not $SkipBuild) {
        Write-Host "Building load generator..."
        & go build -o $loadgenExe ./cmd/loadgen
        if ($LASTEXITCODE -ne 0) {
            throw "go build loadgen failed with exit code $LASTEXITCODE"
        }
    }
    if (-not (Test-Path -LiteralPath $loadgenExe)) {
        throw "Load generator executable not found: $loadgenExe"
    }
    $loadgenExe = (Resolve-Path -LiteralPath $loadgenExe).Path

    $loadgenArgs = @(
        "-count", $EventCount.ToString(),
        "-topic", $Topic,
        "-workers", $LoadgenWorkers.ToString(),
        "-batch-size", $LoadgenBatchSize.ToString(),
        "-run-id", $runID,
        "-timeout", "10m"
    )
    $loadgenProcess = Start-Process `
        -FilePath $loadgenExe `
        -ArgumentList $loadgenArgs `
        -WorkingDirectory $repoRoot `
        -WindowStyle Hidden `
        -RedirectStandardOutput $loadgenStdout `
        -RedirectStandardError $loadgenStderr `
        -PassThru

    Write-Host "Started workload run_id=$runID loadgen_pid=$($loadgenProcess.Id)"

    [long]$lagAtKill = 0
    do {
        $status = Get-ConsumerGroupStatus
        Write-Host "Waiting to inject failure: lag=$($status.Lag)"
        if ($status.Lag -gt 0) {
            $target = $consumers | Where-Object { $_.Label -eq $KillConsumer } | Select-Object -First 1
            if ($null -eq $target) {
                throw "Consumer $KillConsumer was not found in the recorded cluster state"
            }

            $lagAtKill = $status.Lag
            Stop-OwnedProcess -ProcessId $target.PID -ExpectedPath $consumerExe
            $killed = $true
            Write-Host "Force-killed consumer $KillConsumer PID=$($target.PID) while lag=$lagAtKill"
            break
        }

        $loadgenProcess.Refresh()
        if ($loadgenProcess.HasExited) {
            throw "Load generator exited before positive lag was observed; chaos kill was not performed"
        }
        Start-Sleep -Milliseconds 250
    } while ((Get-Date) -lt $deadline)

    if (-not $killed) {
        throw "No consumer was killed because positive Kafka lag was not observed before timeout"
    }

    $remaining = @($consumers | Where-Object { $_.Label -ne $KillConsumer })
    foreach ($consumer in $remaining) {
        if ($null -eq (Get-Process -Id $consumer.PID -ErrorAction SilentlyContinue)) {
            throw "Remaining consumer $($consumer.Label) PID=$($consumer.PID) exited unexpectedly"
        }
        if (-not (Test-MetricsEndpoint -Port $consumer.MetricsPort)) {
            throw "Remaining consumer $($consumer.Label) metrics endpoint is unhealthy"
        }
    }

    do {
        $memberCount = Get-ConsumerGroupMemberCount
        if ($memberCount -eq 2) {
            break
        }
        Start-Sleep -Milliseconds 500
    } while ((Get-Date) -lt $deadline)
    if ($memberCount -ne 2) {
        throw "Kafka group did not rebalance to two members after the kill"
    }

    do {
        $loadgenProcess.Refresh()
        $status = Get-ConsumerGroupStatus
        Write-Host "Recovery progress: loadgen_exited=$($loadgenProcess.HasExited) lag=$($status.Lag)"
        if ($loadgenProcess.HasExited -and $status.Lag -eq 0) {
            break
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)

    if (-not $loadgenProcess.HasExited) {
        throw "Load generator did not finish before timeout"
    }
    $loadgenProcess.WaitForExit()
    $loadgenProcess.Refresh()
    $loadgenExitCode = $loadgenProcess.ExitCode
    $loadgenLog = Get-Content -LiteralPath $loadgenStderr -Raw -ErrorAction SilentlyContinue
    $completionPattern = "loadgen: complete published=$EventCount(?:\s|$)"
    if (($null -ne $loadgenExitCode -and $loadgenExitCode -ne 0) -or $loadgenLog -notmatch $completionPattern) {
        $displayExitCode = if ($null -eq $loadgenExitCode) { "unavailable" } else { $loadgenExitCode }
        throw "Load generator did not complete successfully (exit code $displayExitCode): $loadgenLog"
    }
    if ($status.Lag -ne 0) {
        throw "Kafka lag did not recover to zero before timeout; final lag=$($status.Lag)"
    }

    do {
        $runCounts = Invoke-PostgresQuery "SELECT count(*), count(DISTINCT event_id) FROM ingested_events WHERE event_id LIKE '$runID-%';"
        $countParts = $runCounts -split "\|"
        [long]$runRows = $countParts[0]
        [long]$runDistinct = $countParts[1]
        Write-Host "Persistence progress: rows=$runRows/$EventCount distinct=$runDistinct"
        if ($runRows -eq $EventCount) {
            break
        }
        Start-Sleep -Seconds 1
    } while ((Get-Date) -lt $deadline)

    [long]$finalRows = Invoke-PostgresQuery "SELECT count(*) FROM ingested_events;"
    [long]$finalDistinct = Invoke-PostgresQuery "SELECT count(DISTINCT event_id) FROM ingested_events;"
    [long]$finalDLQ = Get-TopicEndOffset -TopicName $DLQTopic
    [long]$duplicates = $runRows - $runDistinct

    if ($runRows -ne $EventCount) {
        throw "Expected $EventCount persisted events for run $runID, found $runRows"
    }
    if ($runDistinct -ne $EventCount -or $duplicates -ne 0) {
        throw "Run $runID contains missing or duplicate event IDs: rows=$runRows distinct=$runDistinct"
    }
    if ($finalDLQ -ne $baselineDLQ) {
        throw "DLQ increased from $baselineDLQ to $finalDLQ"
    }
    foreach ($consumer in $remaining) {
        if (-not (Test-MetricsEndpoint -Port $consumer.MetricsPort)) {
            throw "Remaining consumer $($consumer.Label) became unhealthy after recovery"
        }
    }

    $result = "PASS"
    Write-Host "PASS: consumer $KillConsumer was killed at lag=$lagAtKill and two consumers recovered to lag=0"
    Write-Host "run_id=$runID run_rows=$runRows distinct=$runDistinct duplicates=$duplicates"
    Write-Host "database_rows=$baselineRows->$finalRows database_distinct=$baselineDistinct->$finalDistinct dlq=$baselineDLQ->$finalDLQ"
} catch {
    Write-Error "FAIL: $($_.Exception.Message)"
    throw
} finally {
    if ($null -ne $loadgenProcess) {
        $loadgenProcess.Refresh()
        if (-not $loadgenProcess.HasExited -and $null -ne $loadgenExe -and (Test-Path -LiteralPath $loadgenExe)) {
            Stop-OwnedProcess -ProcessId $loadgenProcess.Id -ExpectedPath $loadgenExe
        }
    }

    if (-not $KeepConsumers -and $null -ne $consumerExe) {
        foreach ($consumer in $consumers) {
            try {
                Stop-OwnedProcess -ProcessId $consumer.PID -ExpectedPath $consumerExe
            } catch {
                Write-Warning $_.Exception.Message
            }
        }
    }

    Write-Host "Chaos test result: $result"
    Write-Host "Artifacts: $runDirectory"
    Pop-Location
}
