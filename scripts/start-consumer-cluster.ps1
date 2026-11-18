[CmdletBinding()]
param(
    [string]$GroupId = "finbud-chaos-consumer",
    [string]$Topic = "EVENT_PROFILE_UPDATED_CHAOS",
    [int]$BatchSize = 500,
    [ValidateCount(3, 3)]
    [int[]]$Ports = @(2113, 2123, 2133),
    [int]$StartupTimeoutSeconds = 45,
    [string]$KafkaContainer = "finbud-kafka",
    [int]$TopicPartitions = 3,
    [string]$StateFile = "",
    [switch]$SkipBuild,
    [switch]$SkipTopicEnsure,
    [switch]$SkipKafkaVerification
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot
$artifactRoot = Join-Path $repoRoot ".consumer-chaos"
$runStamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
$runDirectory = Join-Path $artifactRoot "cluster-$runStamp"
$consumerExe = Join-Path $repoRoot "bin\consumer-bench.exe"

if ([string]::IsNullOrWhiteSpace($StateFile)) {
    $StateFile = Join-Path $artifactRoot "consumer-cluster-state.json"
} elseif (-not [System.IO.Path]::IsPathRooted($StateFile)) {
    $StateFile = Join-Path $repoRoot $StateFile
}

function Test-TcpPortOpen {
    param([int]$Port)

    $client = [System.Net.Sockets.TcpClient]::new()
    try {
        $task = $client.ConnectAsync("127.0.0.1", $Port)
        return $task.Wait(750) -and $client.Connected
    } catch {
        return $false
    } finally {
        $client.Dispose()
    }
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

function Stop-OwnedConsumer {
    param(
        [int]$ProcessId,
        [string]$ExpectedPath
    )

    $process = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if ($null -eq $process) {
        return
    }

    if ([System.IO.Path]::GetFullPath($process.Path) -ne [System.IO.Path]::GetFullPath($ExpectedPath)) {
        Write-Warning "Refusing to stop PID $ProcessId because its executable path does not match $ExpectedPath"
        return
    }

    Stop-Process -Id $ProcessId -Force
}

function Start-IsolatedConsumer {
    param(
        [string]$Label,
        [int]$Port,
        [string]$Executable,
        [string]$WorkingDirectory,
        [string]$LogDirectory
    )

    $stdoutPath = Join-Path $LogDirectory "consumer-$Label.stdout.log"
    $stderrPath = Join-Path $LogDirectory "consumer-$Label.stderr.log"
    $overrides = [ordered]@{
        CONSUMER_METRICS_PORT = $Port.ToString()
        KAFKA_CONSUMER_GROUP_ID = $GroupId
        KAFKA_CONSUMER_BATCH_SIZE = $BatchSize.ToString()
        KAFKA_TOPIC_PROFILE_UPDATED = $Topic
    }
    $saved = @{}

    try {
        foreach ($entry in $overrides.GetEnumerator()) {
            $saved[$entry.Key] = [Environment]::GetEnvironmentVariable($entry.Key, "Process")
            [Environment]::SetEnvironmentVariable($entry.Key, $entry.Value, "Process")
        }

        $process = Start-Process `
            -FilePath $Executable `
            -WorkingDirectory $WorkingDirectory `
            -WindowStyle Hidden `
            -RedirectStandardOutput $stdoutPath `
            -RedirectStandardError $stderrPath `
            -PassThru
    } finally {
        foreach ($entry in $overrides.GetEnumerator()) {
            [Environment]::SetEnvironmentVariable($entry.Key, $saved[$entry.Key], "Process")
        }
    }

    return [pscustomobject]@{
        Label = $Label
        PID = $process.Id
        MetricsPort = $Port
        MetricsUrl = "http://127.0.0.1:$Port/metrics"
        StdoutLog = $stdoutPath
        StderrLog = $stderrPath
    }
}

if ($BatchSize -le 0) {
    throw "BatchSize must be positive"
}
if ($StartupTimeoutSeconds -le 0) {
    throw "StartupTimeoutSeconds must be positive"
}
if ($TopicPartitions -le 0) {
    throw "TopicPartitions must be positive"
}
if (($Ports | Sort-Object -Unique).Count -ne 3) {
    throw "Ports must contain three distinct values"
}

New-Item -ItemType Directory -Path $runDirectory -Force | Out-Null
New-Item -ItemType Directory -Path (Split-Path -Parent $StateFile) -Force | Out-Null

foreach ($port in $Ports) {
    if (Test-TcpPortOpen -Port $port) {
        throw "Port $port is already in use. No consumers were started."
    }
}

Push-Location $repoRoot
try {
    if (-not $SkipTopicEnsure) {
        $topicResult = Invoke-NativeCapture {
            & docker exec $KafkaContainer `
                /opt/kafka/bin/kafka-topics.sh `
                --bootstrap-server localhost:9092 `
                --create `
                --if-not-exists `
                --topic $Topic `
                --partitions $TopicPartitions `
                --replication-factor 1
        }
        if ($topicResult.ExitCode -ne 0) {
            throw "Failed to ensure topic $Topic exists: $($topicResult.Output -join [Environment]::NewLine)"
        }
    }

    if (-not $SkipBuild) {
        Write-Host "Building consumer executable..."
        & go build -o $consumerExe ./cmd/consumer
        if ($LASTEXITCODE -ne 0) {
            throw "go build consumer failed with exit code $LASTEXITCODE"
        }
    }

    if (-not (Test-Path -LiteralPath $consumerExe)) {
        throw "Consumer executable not found: $consumerExe"
    }

    $consumerExe = (Resolve-Path -LiteralPath $consumerExe).Path
    $started = @()

    try {
        $labels = @("A", "B", "C")
        for ($index = 0; $index -lt 3; $index++) {
            $started += Start-IsolatedConsumer `
                -Label $labels[$index] `
                -Port $Ports[$index] `
                -Executable $consumerExe `
                -WorkingDirectory $repoRoot `
                -LogDirectory $runDirectory
        }

        $deadline = (Get-Date).AddSeconds($StartupTimeoutSeconds)
        do {
            $ready = 0
            foreach ($consumer in $started) {
                $process = Get-Process -Id $consumer.PID -ErrorAction SilentlyContinue
                if ($null -ne $process -and (Test-MetricsEndpoint -Port $consumer.MetricsPort)) {
                    $ready++
                }
            }
            if ($ready -eq 3) {
                break
            }
            Start-Sleep -Milliseconds 500
        } while ((Get-Date) -lt $deadline)

        if ($ready -ne 3) {
            foreach ($consumer in $started) {
                Write-Host "--- Consumer $($consumer.Label) stderr ---"
                Get-Content -LiteralPath $consumer.StderrLog -ErrorAction SilentlyContinue
            }
            throw "Only $ready of 3 consumers exposed healthy metrics endpoints before timeout"
        }

        $groupOutput = @()
        if (-not $SkipKafkaVerification) {
            do {
                $nativeResult = Invoke-NativeCapture {
                    & docker exec $KafkaContainer `
                        /opt/kafka/bin/kafka-consumer-groups.sh `
                        --bootstrap-server localhost:9092 `
                        --describe `
                        --group $GroupId `
                        --members `
                        --verbose
                }
                $groupOutput = @($nativeResult.Output)
                $memberLines = @($groupOutput | Where-Object {
                    $_ -match ("^" + [regex]::Escape($GroupId) + "\s")
                })
                $assignedPartitions = @($memberLines | ForEach-Object {
                    if ($_ -match ([regex]::Escape($Topic) + "\((\d+)\)")) {
                        $Matches[1]
                    }
                } | Sort-Object -Unique)
                if ($memberLines.Count -eq 3 -and $assignedPartitions.Count -eq $TopicPartitions) {
                    break
                }
                Start-Sleep -Seconds 1
            } while ((Get-Date) -lt $deadline)

            if ($memberLines.Count -ne 3 -or $assignedPartitions.Count -ne $TopicPartitions) {
                $groupOutput | ForEach-Object { Write-Host $_ }
                throw "Kafka group $GroupId did not stabilize at 3 members with $TopicPartitions partition assignments before timeout"
            }
        }

        $state = [ordered]@{
            StartedAt = (Get-Date).ToUniversalTime().ToString("o")
            GroupId = $GroupId
            Topic = $Topic
            BatchSize = $BatchSize
            ConsumerExecutable = $consumerExe
            RunDirectory = $runDirectory
            Consumers = $started
        }
        $state | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $StateFile -Encoding UTF8

        Write-Host "Three consumers are healthy. State: $StateFile"
        $started | Format-Table Label, PID, MetricsPort, MetricsUrl -AutoSize
        if ($groupOutput.Count -gt 0) {
            $groupOutput | ForEach-Object { Write-Host $_ }
        }
    } catch {
        foreach ($consumer in $started) {
            Stop-OwnedConsumer -ProcessId $consumer.PID -ExpectedPath $consumerExe
        }
        throw
    }
} finally {
    Pop-Location
}
