# Repeatable, non-destructive Kafka consumer benchmark matrix for Windows PowerShell 5.1+.
# Each run gets a NEW topic and consumer group; no database truncation or offset resets.
param(
    [int]$Count = 200000,
    [int]$Repeats = 3,
    [int]$TimeoutSeconds = 600,
    [int]$Workers = 8,
    [int]$ProducerBatchSize = 1000,
    [string]$KafkaContainer = 'finbud-kafka',
    [string]$PostgresContainer = 'finbud-postgres',
    [string]$PgUser = 'finbud',
    [string]$PgDb = 'finbud_db',
    [string]$ConsumerExecutable = '.\consumer-bench.exe',
    [string]$OutputDirectory = 'bench\consumer-matrix',
    [int]$PollSeconds = 2,
    [int[]]$ConsumerCounts = @(),
    [int[]]$BatchSizes = @(),
    [int]$ProfileIntervalMilliseconds = 1000,
    [switch]$DisableProfiling
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if ($Count -lt 1 -or $Repeats -lt 1 -or $TimeoutSeconds -lt 30 -or $PollSeconds -lt 1) { throw 'Invalid Count, Repeats, TimeoutSeconds, or PollSeconds.' }
if (-not $DisableProfiling -and ($ProfileIntervalMilliseconds -lt 500 -or $ProfileIntervalMilliseconds -gt 60000)) { throw 'ProfileIntervalMilliseconds must be between 500 and 60000.' }
$root = (Get-Location).Path
$exe = [IO.Path]::GetFullPath((Join-Path $root $ConsumerExecutable))
$out = [IO.Path]::GetFullPath((Join-Path $root $OutputDirectory))
New-Item -ItemType Directory -Force -Path $out | Out-Null
if (-not (Test-Path -LiteralPath $exe)) { throw "Missing $exe. Run: go build -o consumer-bench.exe ./cmd/consumer" }
foreach ($tool in @('docker', 'go')) { if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "Missing $tool" } }

function Invoke-Checked([string]$Label, [scriptblock]$Block, [string]$LogPath = '') {
    # Windows PowerShell surfaces native stderr as ErrorRecord objects. With the
    # script-wide preference set to Stop, normal stderr logging (including Go's
    # log package) would otherwise terminate the pipeline before the exit code
    # can be checked.
    $previousPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $output = @(& $Block 2>&1)
        $exitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previousPreference
    }

    $lines = @($output | ForEach-Object {
        if ($_ -is [System.Management.Automation.ErrorRecord]) {
            $_.Exception.Message
        } else {
            [string]$_
        }
    })
    $result = ($lines -join [Environment]::NewLine).Trim()
    if ($LogPath) { $result | Set-Content -Path $LogPath }
    if ($exitCode -ne 0) { throw "$Label failed (exit $exitCode): $result" }
    return $result
}
function SqlScalar([string]$Query) {
    $s = Invoke-Checked 'PostgreSQL query' { docker exec $PostgresContainer psql -X -q -t -A -U $PgUser -d $PgDb -c $Query }
    $v = $s.Trim()
    if ($v -notmatch '^\d+$') { throw "Expected numeric SQL result, got: $v" }
    return [long]$v
}
function DlqOffset {
    $s = Invoke-Checked 'DLQ offsets' { docker exec $KafkaContainer /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic EVENT_PROFILE_UPDATED_DLQ --time -1 }
    $total = [long]0
    foreach ($line in ($s -split "`r?`n")) { if ($line -match '^EVENT_PROFILE_UPDATED_DLQ:\d+:(\d+)$') { $total += [long]$Matches[1] } }
    if ($s -notmatch 'EVENT_PROFILE_UPDATED_DLQ:\d+:\d+') { throw "Cannot parse DLQ offsets: $s" }
    return $total
}
function PortOwner([int]$Port) {
    $c = @(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue)
    if ($c.Count -eq 0) { return $null }
    return [int]$c[0].OwningProcess
}
function ConsumerGroupLag([string]$Group) {
    $s = Invoke-Checked 'Kafka consumer group' { docker exec $KafkaContainer /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $Group }
    $lags = @()
    foreach ($line in ($s -split "`r?`n")) {
        # Standard kafka-consumer-groups --describe columns: GROUP TOPIC PARTITION CURRENT LOG-END LAG ...
        if ($line -match '^\s*\S+\s+\S+\s+\d+\s+\d+\s+\d+\s+(\d+)(?:\s|$)') { $lags += [long]$Matches[1] }
    }
    if ($lags.Count -ne 3) { return $null }  # group may still be joining/rebalancing
    return [long](($lags | Measure-Object -Sum).Sum)
}
function Convert-Percent([string]$Value) {
    if ([string]::IsNullOrWhiteSpace($Value)) { return $null }
    return [double]::Parse($Value.Trim().TrimEnd('%'), [Globalization.CultureInfo]::InvariantCulture)
}
function Convert-SizeMB([string]$Value) {
    if ([string]::IsNullOrWhiteSpace($Value)) { return $null }
    if ($Value.Trim() -notmatch '^([0-9.]+)\s*([KMGT]?i?B)$') { return $null }
    $number = [double]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture)
    switch ($Matches[2]) {
        'B'   { return $number / 1MB }
        'kB'  { return $number / 1000 }
        'KB'  { return $number / 1000 }
        'KiB' { return $number / 1024 }
        'MB'  { return $number }
        'MiB' { return $number }
        'GB'  { return $number * 1000 }
        'GiB' { return $number * 1024 }
        'TB'  { return $number * 1000000 }
        'TiB' { return $number * 1048576 }
    }
    return $null
}
function Convert-IOPair([string]$Value) {
    $parts = @($Value -split '\s*/\s*')
    if ($parts.Count -ne 2) { return @($null, $null) }
    return @((Convert-SizeMB $parts[0]), (Convert-SizeMB $parts[1]))
}
function Get-ProcessUsage([Diagnostics.Process[]]$Processes, [hashtable]$State) {
    $now = Get-Date
    $cpuCorePercent = [double]0
    $hasCpuSample = $false
    $workingSetMB = [double]0
    $privateMB = [double]0
    $pids = @()
    foreach ($process in $Processes) {
        try {
            $process.Refresh()
            if ($process.HasExited) { continue }
            $pids += $process.Id
            $workingSetMB += $process.WorkingSet64 / 1MB
            $privateMB += $process.PrivateMemorySize64 / 1MB
            $key = [string]$process.Id
            $cpu = [double]$process.CPU
            if ($State.ContainsKey($key)) {
                $prior = $State[$key]
                $seconds = ($now - $prior.Time).TotalSeconds
                if ($seconds -gt 0) {
                    $cpuCorePercent += (($cpu - $prior.Cpu) / $seconds) * 100
                    $hasCpuSample = $true
                }
            }
            $State[$key] = [pscustomobject]@{ Cpu=$cpu; Time=$now }
        } catch {}
    }
    if (-not $hasCpuSample) { $cpuCorePercent = $null }
    return [pscustomobject]@{
        Pids=($pids -join ';')
        CpuCorePercent=$cpuCorePercent
        WorkingSetMB=$workingSetMB
        PrivateMB=$privateMB
    }
}
function Get-PrometheusValue([string]$Text, [string]$Metric) {
    $pattern = '(?m)^' + [regex]::Escape($Metric) + '\s+([-+0-9.eE]+)\s*$'
    if ($Text -match $pattern) {
        return [double]::Parse($Matches[1], [Globalization.CultureInfo]::InvariantCulture)
    }
    return [double]0
}
function Get-PrometheusSum([string]$Text, [string]$Metric) {
    $pattern = '(?m)^' + [regex]::Escape($Metric) + '(?:\{[^}]*\})?\s+([-+0-9.eE]+)\s*$'
    $total = [double]0
    foreach ($match in [regex]::Matches($Text, $pattern)) {
        $total += [double]::Parse($match.Groups[1].Value, [Globalization.CultureInfo]::InvariantCulture)
    }
    return $total
}
function Get-ConsumerMetricSnapshot([int[]]$Ports, [System.Collections.Generic.List[string]]$Errors) {
    $totals = @{
        BatchCount=0.0; BatchSumMS=0.0; ParseCount=0.0; ParseSumMS=0.0;
        PersistCount=0.0; PersistSumMS=0.0; EventSuccess=0.0; ReportedLag=0.0
    }
    foreach ($port in $Ports) {
        try {
            $text = (Invoke-WebRequest -UseBasicParsing -Uri "http://127.0.0.1:$port/metrics" -TimeoutSec 1).Content
            $totals.BatchCount += Get-PrometheusValue $text 'ingest_batch_processing_latency_ms_count'
            $totals.BatchSumMS += Get-PrometheusValue $text 'ingest_batch_processing_latency_ms_sum'
            $totals.ParseCount += Get-PrometheusValue $text 'ingest_batch_parse_latency_ms_count'
            $totals.ParseSumMS += Get-PrometheusValue $text 'ingest_batch_parse_latency_ms_sum'
            $totals.PersistCount += Get-PrometheusValue $text 'ingest_batch_persist_latency_ms_count'
            $totals.PersistSumMS += Get-PrometheusValue $text 'ingest_batch_persist_latency_ms_sum'
            $totals.EventSuccess += Get-PrometheusValue $text 'ingest_events_total{status="success"}'
            $totals.ReportedLag += Get-PrometheusSum $text 'ingest_consumer_lag'
        } catch {
            $Errors.Add("metrics:$port=$($_.Exception.Message)")
        }
    }
    return [pscustomobject]$totals
}
function Collect-ProfileSample {
    param(
        [string]$Configuration,
        [int]$Repeat,
        [Diagnostics.Process[]]$ConsumerProcesses,
        [int[]]$MetricPorts,
        [string]$DockerStatsPath,
        [Diagnostics.Stopwatch]$RunWatch,
        [hashtable]$ConsumerCpuState,
        [hashtable]$VMCpuState,
        [Diagnostics.PerformanceCounter]$HostCpuCounter,
        [Diagnostics.PerformanceCounter]$HostMemoryCounter,
        [object]$PreviousSampleElapsed,
        [object]$LastExactKafkaLag,
        [object]$LastExactKafkaLagElapsed
    )
    $collectionWatch = [Diagnostics.Stopwatch]::StartNew()
    $errors = [System.Collections.Generic.List[string]]::new()
    $elapsed = $RunWatch.Elapsed.TotalSeconds
    $actualIntervalMS = $null
    if ($null -ne $PreviousSampleElapsed) { $actualIntervalMS = ($elapsed - [double]$PreviousSampleElapsed) * 1000 }

    $pgCpu = $null; $pgMem = $null; $pgMemPercent = $null; $pgBlockRead = $null; $pgBlockWrite = $null; $pgNetIn = $null; $pgNetOut = $null
    $kafkaCpu = $null; $kafkaMem = $null; $kafkaMemPercent = $null; $kafkaBlockRead = $null; $kafkaBlockWrite = $null; $kafkaNetIn = $null; $kafkaNetOut = $null
    try {
        $statsLines = @(Get-Content -LiteralPath $DockerStatsPath -Tail 10 -ErrorAction Stop)
        [array]::Reverse($statsLines)
        $seenContainers = @{}
        foreach ($line in $statsLines) {
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            $ansiPattern = ([string][char]27) + '\[[0-9;?]*[ -/]*[@-~]'
            $line = ([regex]::Replace($line, $ansiPattern, '')).Trim()
            if ([string]::IsNullOrWhiteSpace($line)) { continue }
            $stat = @($line -split '\|', 6)
            if ($stat.Count -ne 6 -or $seenContainers.ContainsKey($stat[0])) { continue }
            $seenContainers[$stat[0]] = $true
            $memoryParts = @($stat[2] -split '\s*/\s*')
            $block = Convert-IOPair $stat[4]
            $network = Convert-IOPair $stat[5]
            if ($stat[0] -eq $PostgresContainer) {
                $pgCpu = Convert-Percent $stat[1]; $pgMem = Convert-SizeMB $memoryParts[0]; $pgMemPercent = Convert-Percent $stat[3]
                $pgBlockRead = $block[0]; $pgBlockWrite = $block[1]; $pgNetIn = $network[0]; $pgNetOut = $network[1]
            } elseif ($stat[0] -eq $KafkaContainer) {
                $kafkaCpu = Convert-Percent $stat[1]; $kafkaMem = Convert-SizeMB $memoryParts[0]; $kafkaMemPercent = Convert-Percent $stat[3]
                $kafkaBlockRead = $block[0]; $kafkaBlockWrite = $block[1]; $kafkaNetIn = $network[0]; $kafkaNetOut = $network[1]
            }
        }
        if (-not $seenContainers.ContainsKey($PostgresContainer) -or -not $seenContainers.ContainsKey($KafkaContainer)) { throw 'Docker stats stream has not produced both container samples yet.' }
    } catch { $errors.Add("docker=$($_.Exception.Message)") }

    $pg = @($null) * 23
    try {
        $pgQuery = "WITH activity AS (SELECT count(*) FILTER (WHERE pid <> pg_backend_pid()) AS connections_total, count(*) FILTER (WHERE pid <> pg_backend_pid() AND state = 'active') AS connections_active, count(*) FILTER (WHERE pid <> pg_backend_pid() AND state = 'idle in transaction') AS connections_idle_tx FROM pg_stat_activity), waits AS (SELECT wait_event_type, wait_event, count(*) AS n FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND wait_event IS NOT NULL GROUP BY wait_event_type, wait_event) SELECT a.connections_total, a.connections_active, a.connections_idle_tx, COALESCE((SELECT string_agg(wait_event_type || ':' || wait_event || '=' || n, ';' ORDER BY wait_event_type, wait_event) FROM waits), ''), w.wal_records, w.wal_fpi, w.wal_bytes, w.wal_buffers_full, w.wal_write, w.wal_sync, w.wal_write_time, w.wal_sync_time, d.xact_commit, d.blks_read, d.blks_hit, d.temp_bytes, d.blk_read_time, d.blk_write_time, b.checkpoints_timed, b.checkpoints_req, b.checkpoint_write_time, b.checkpoint_sync_time, b.buffers_checkpoint FROM activity a CROSS JOIN pg_stat_wal w CROSS JOIN pg_stat_bgwriter b CROSS JOIN pg_stat_database d WHERE d.datname = current_database();"
        $pgText = Invoke-Checked 'PostgreSQL profile sample' { docker exec $PostgresContainer psql -X -q -t -A -F '|' -U $PgUser -d $PgDb -c $pgQuery }
        $pg = @($pgText.Trim() -split '\|', 23)
        if ($pg.Count -ne 23) { throw "Expected 23 PostgreSQL fields, got $($pg.Count)" }
    } catch { $errors.Add("postgres=$($_.Exception.Message)") }

    $consumerUsage = Get-ProcessUsage $ConsumerProcesses $ConsumerCpuState
    $vmProcesses = @(Get-Process -Name 'vmmem','vmmemWSL' -ErrorAction SilentlyContinue)
    $vmUsage = Get-ProcessUsage $vmProcesses $VMCpuState
    $hostCpu = $null; $hostAvailableMB = $null
    try { $hostCpu = [double]$HostCpuCounter.NextValue() } catch { $errors.Add("host_cpu=$($_.Exception.Message)") }
    try { $hostAvailableMB = [double]$HostMemoryCounter.NextValue() } catch { $errors.Add("host_memory=$($_.Exception.Message)") }
    $metric = Get-ConsumerMetricSnapshot $MetricPorts $errors
    $logicalProcessors = [Environment]::ProcessorCount
    $consumerHostPercent = $null
    if ($null -ne $consumerUsage.CpuCorePercent -and $logicalProcessors -gt 0) { $consumerHostPercent = $consumerUsage.CpuCorePercent / $logicalProcessors }
    $lagAgeSec = $null
    if ($null -ne $LastExactKafkaLagElapsed) { $lagAgeSec = $elapsed - [double]$LastExactKafkaLagElapsed }

    $sample = [pscustomobject]@{
        SampleUtc=(Get-Date).ToUniversalTime().ToString('o'); Configuration=$Configuration; Repeat=$Repeat;
        ElapsedSec=[math]::Round($elapsed,3); ActualIntervalMS=$actualIntervalMS; ProfileCollectionMS=$null;
        PostgresCpuPercent=$pgCpu; PostgresMemoryMB=$pgMem; PostgresMemoryPercent=$pgMemPercent;
        PostgresBlockReadMB=$pgBlockRead; PostgresBlockWriteMB=$pgBlockWrite; PostgresNetInputMB=$pgNetIn; PostgresNetOutputMB=$pgNetOut;
        KafkaCpuPercent=$kafkaCpu; KafkaMemoryMB=$kafkaMem; KafkaMemoryPercent=$kafkaMemPercent;
        KafkaBlockReadMB=$kafkaBlockRead; KafkaBlockWriteMB=$kafkaBlockWrite; KafkaNetInputMB=$kafkaNetIn; KafkaNetOutputMB=$kafkaNetOut;
        ConsumerPids=$consumerUsage.Pids; ConsumerCpuCorePercent=$consumerUsage.CpuCorePercent; ConsumerCpuHostPercent=$consumerHostPercent;
        ConsumerWorkingSetMB=$consumerUsage.WorkingSetMB; ConsumerPrivateMemoryMB=$consumerUsage.PrivateMB;
        HostCpuPercent=$hostCpu; HostAvailableMemoryMB=$hostAvailableMB; WslVmCpuCorePercent=$vmUsage.CpuCorePercent; WslVmWorkingSetMB=$vmUsage.WorkingSetMB;
        PostgresConnectionsTotal=$pg[0]; PostgresConnectionsActive=$pg[1]; PostgresConnectionsIdleInTransaction=$pg[2]; PostgresWaitEvents=$pg[3];
        WalRecords=$pg[4]; WalFullPageImages=$pg[5]; WalBytes=$pg[6]; WalBuffersFull=$pg[7]; WalWrites=$pg[8]; WalSyncs=$pg[9]; WalWriteTimeMS=$pg[10]; WalSyncTimeMS=$pg[11];
        DbTransactionsCommitted=$pg[12]; DbBlocksRead=$pg[13]; DbBlocksHit=$pg[14]; DbTempBytes=$pg[15]; DbBlockReadTimeMS=$pg[16]; DbBlockWriteTimeMS=$pg[17];
        CheckpointsTimed=$pg[18]; CheckpointsRequested=$pg[19]; CheckpointWriteTimeMS=$pg[20]; CheckpointSyncTimeMS=$pg[21]; CheckpointBuffers=$pg[22];
        KafkaConsumerLag=$LastExactKafkaLag; KafkaLagSampleAgeSec=$lagAgeSec; ConsumerReportedLag=$metric.ReportedLag;
        BatchLatencyCount=$metric.BatchCount; BatchLatencySumMS=$metric.BatchSumMS;
        ParseLatencyCount=$metric.ParseCount; ParseLatencySumMS=$metric.ParseSumMS; PersistLatencyCount=$metric.PersistCount; PersistLatencySumMS=$metric.PersistSumMS;
        ConsumerEventsSucceeded=$metric.EventSuccess; SampleErrors=($errors -join ' | ')
    }
    $collectionWatch.Stop()
    $sample.ProfileCollectionMS = [math]::Round($collectionWatch.Elapsed.TotalMilliseconds,1)
    return $sample
}
function Launch-DockerStats([string]$OutputPath, [string]$ErrorPath) {
    $format = '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}|{{.BlockIO}}|{{.NetIO}}'
    return Start-Process -FilePath 'docker' -ArgumentList @('stats','--format',$format,$PostgresContainer,$KafkaContainer) `
        -PassThru -WindowStyle Hidden -RedirectStandardOutput $OutputPath -RedirectStandardError $ErrorPath
}
function Wait-DockerStatsReady([Diagnostics.Process]$Process, [string]$OutputPath, [int]$TimeoutSeconds = 10) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $ansiPattern = ([string][char]27) + '\[[0-9;?]*[ -/]*[@-~]'
    while ((Get-Date) -lt $deadline) {
        $Process.Refresh()
        if ($Process.HasExited) { throw "Docker stats process exited early (code $($Process.ExitCode))." }
        if (Test-Path -LiteralPath $OutputPath) {
            $text = ((Get-Content -LiteralPath $OutputPath -Tail 10) -join "`n")
            $text = [regex]::Replace($text, $ansiPattern, '')
            if ($text -match [regex]::Escape($PostgresContainer) -and $text -match [regex]::Escape($KafkaContainer)) { return }
        }
        Start-Sleep -Milliseconds 100
    }
    throw "Docker stats did not produce samples for both containers within $TimeoutSeconds seconds."
}
function LaunchConsumer([string]$Group, [string]$Topic, [int]$BatchSize, [int]$Port, [string]$LogPrefix) {
    if ($null -ne (PortOwner $Port)) { throw "Metrics port $Port is already occupied." }
    $names = @('KAFKA_CONSUMER_GROUP_ID','KAFKA_TOPIC_PROFILE_UPDATED','KAFKA_CONSUMER_BATCH_SIZE','CONSUMER_METRICS_PORT')
    $saved = @{}
    foreach ($n in $names) { $saved[$n] = [Environment]::GetEnvironmentVariable($n, 'Process') }
    try {
        [Environment]::SetEnvironmentVariable('KAFKA_CONSUMER_GROUP_ID',$Group,'Process')
        [Environment]::SetEnvironmentVariable('KAFKA_TOPIC_PROFILE_UPDATED',$Topic,'Process')
        [Environment]::SetEnvironmentVariable('KAFKA_CONSUMER_BATCH_SIZE',[string]$BatchSize,'Process')
        [Environment]::SetEnvironmentVariable('CONSUMER_METRICS_PORT',[string]$Port,'Process')
        $p = Start-Process -FilePath $exe -WorkingDirectory $root -PassThru -WindowStyle Hidden `
            -RedirectStandardOutput "$LogPrefix.stdout.log" -RedirectStandardError "$LogPrefix.stderr.log"
        return $p
    } finally {
        foreach ($n in $names) { [Environment]::SetEnvironmentVariable($n,$saved[$n],'Process') }
    }
}

# Unique per-benchmark Kafka topics allow exact per-run verification via ingested_events.kafka_topic.
# They are intentionally retained (not deleted) to preserve evidence.
$defaultConfigs = @(
    [pscustomobject]@{Consumers=1; BatchSize=100},
    [pscustomobject]@{Consumers=1; BatchSize=500},
    [pscustomobject]@{Consumers=3; BatchSize=100},
    [pscustomobject]@{Consumers=3; BatchSize=500},
    [pscustomobject]@{Consumers=3; BatchSize=1000}
)
if ($ConsumerCounts.Count -eq 0 -and $BatchSizes.Count -eq 0) {
    $configs = $defaultConfigs
} else {
    if ($ConsumerCounts.Count -eq 0) { $ConsumerCounts = @($defaultConfigs.Consumers | Select-Object -Unique) }
    if ($BatchSizes.Count -eq 0) { $BatchSizes = @($defaultConfigs.BatchSize | Select-Object -Unique) }
    $configs = @(
        foreach ($consumerCount in ($ConsumerCounts | Select-Object -Unique)) {
            foreach ($batchSize in ($BatchSizes | Select-Object -Unique)) {
                [pscustomobject]@{ Consumers=[int]$consumerCount; BatchSize=[int]$batchSize }
            }
        }
    )
}
foreach ($config in $configs) {
    if ($config.Consumers -lt 1 -or $config.Consumers -gt 3) { throw 'Consumer counts must be between 1 and 3 (the topic has three partitions).' }
    if ($config.BatchSize -lt 1) { throw 'Batch sizes must be positive.' }
}
$stamp = Get-Date -Format 'yyyyMMddHHmmss'
$prefix = "BENCH_PROFILE_$stamp"
$results = [System.Collections.Generic.List[object]]::new()
$csvPath = Join-Path $out "runs_$stamp.csv"
$summaryPath = Join-Path $out "summary_$stamp.csv"
Write-Host "Benchmark: $($configs.Count) configurations x $Repeats repeats; $Count unique events/run" -ForegroundColor Cyan
Write-Host "Creates $($configs.Count * $Repeats) Kafka topics. No existing records or topics are deleted." -ForegroundColor Yellow
Write-Host "Please stop other ingestion load generators before proceeding; this script launches only its own consumers."
if ($DisableProfiling) { Write-Host 'Resource profiling is disabled.' -ForegroundColor Yellow }
else { Write-Host "Profiles active ingestion every $ProfileIntervalMilliseconds ms; profiling commands add measurement overhead." }

# Preflight: services are reachable and topic-specific row count works.
[void](SqlScalar 'SELECT count(*) FROM ingested_events;')
[void](DlqOffset)
$ports = @(24113,24123,24133)
$maxConsumers = [int](($configs | Measure-Object -Property Consumers -Maximum).Maximum)
foreach ($port in $ports[0..($maxConsumers-1)]) { if ($null -ne (PortOwner $port)) { throw "Port $port is occupied. Stop the conflicting process first." } }
$hostCpuCounter = $null
$hostMemoryCounter = $null
if (-not $DisableProfiling) {
    $hostCpuCounter = New-Object Diagnostics.PerformanceCounter('Processor', '% Processor Time', '_Total')
    $hostMemoryCounter = New-Object Diagnostics.PerformanceCounter('Memory', 'Available MBytes')
    [void]$hostCpuCounter.NextValue()
    [void]$hostMemoryCounter.NextValue()
}

try {
    foreach ($config in $configs) {
        for ($run = 1; $run -le $Repeats; $run++) {
            $name = "c$($config.Consumers)_b$($config.BatchSize)_r$run"
            $topic = "${prefix}_$name"
            $group = "bench-$stamp-$name"
            $logPrefix = Join-Path $out "${stamp}_$name"
            $profilePath = "$logPrefix.profile.csv"
            $procs = @()
            $dockerStatsProc = $null
            $status = 'FAIL'
            $why = ''
            $elapsed = $null
            $throughput = $null
            $countFound = $null
            $distinctFound = $null
            $lag = $null
            $dlqDelta = $null
            Write-Host "`n== $name ==" -ForegroundColor Cyan
            try {
                # Kafka topic name composed strictly from controlled alphanumerics and underscores.
                [void](Invoke-Checked 'Create topic' { docker exec $KafkaContainer /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $topic --partitions 3 --replication-factor 1 })
                $dlqBefore = DlqOffset
                # Confirm no records from previous tests share this new topic.
                $initial = SqlScalar "SELECT count(*) FROM ingested_events WHERE kafka_topic = '$topic';"
                if ($initial -ne 0) { throw "New benchmark topic already has $initial stored rows." }
                # Publisher runs BEFORE consumers: measures consumer drain, not producer throughput.
                $loadgenOutput = Invoke-Checked 'Load generator' { go run ./cmd/loadgen -count $Count -workers $Workers -batch-size $ProducerBatchSize -topic $topic } "$logPrefix.loadgen.log"
                if ($loadgenOutput -notmatch "complete\s+published=$Count(?:\s|$)") { throw "Loadgen output did not confirm published=$Count. See $logPrefix.loadgen.log" }

                if (-not $DisableProfiling) {
                    $dockerStatsProc = Launch-DockerStats "$logPrefix.docker-stats.raw.log" "$logPrefix.docker-stats.stderr.log"
                    Wait-DockerStatsReady $dockerStatsProc "$logPrefix.docker-stats.raw.log"
                }
                $watch = [Diagnostics.Stopwatch]::StartNew()
                for ($i=0; $i -lt $config.Consumers; $i++) {
                    $proc = LaunchConsumer $group $topic $config.BatchSize $ports[$i] "$logPrefix.consumer$($i+1)"
                    $procs += $proc
                }
                $metricPorts = @($ports[0..($config.Consumers-1)])
                $consumerCpuState = @{}
                $vmCpuState = @{}
                $previousSampleElapsed = $null
                $nextCountPollElapsed = [double]0
                $lastExactLag = $null
                $lastExactLagElapsed = $null
                $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
                while ((Get-Date) -lt $deadline) {
                    $iterationWatch = [Diagnostics.Stopwatch]::StartNew()
                    foreach ($proc in $procs) { $proc.Refresh(); if ($proc.HasExited) { throw "Consumer PID $($proc.Id) exited early (code $($proc.ExitCode)); see $logPrefix.consumer*.stderr.log" } }
                    if (-not $DisableProfiling) {
                        $profileSample = Collect-ProfileSample -Configuration $name -Repeat $run `
                            -ConsumerProcesses $procs -MetricPorts $metricPorts -DockerStatsPath "$logPrefix.docker-stats.raw.log" -RunWatch $watch `
                            -ConsumerCpuState $consumerCpuState -VMCpuState $vmCpuState `
                            -HostCpuCounter $hostCpuCounter -HostMemoryCounter $hostMemoryCounter `
                            -PreviousSampleElapsed $previousSampleElapsed -LastExactKafkaLag $lastExactLag `
                            -LastExactKafkaLagElapsed $lastExactLagElapsed
                        $previousSampleElapsed = [double]$profileSample.ElapsedSec
                        if (Test-Path -LiteralPath $profilePath) {
                            $profileSample | Export-Csv -NoTypeInformation -Encoding UTF8 -Append -Path $profilePath
                        } else {
                            $profileSample | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $profilePath
                        }
                    }
                    if ($watch.Elapsed.TotalSeconds -ge $nextCountPollElapsed) {
                        $countFound = SqlScalar "SELECT count(*) FROM ingested_events WHERE kafka_topic = '$topic';"
                        if ($countFound -gt $Count) { throw "More than $Count records for topic: $countFound" }
                        if ($countFound -eq $Count) {
                            $lag = ConsumerGroupLag $group
                            $lastExactLag = $lag
                            $lastExactLagElapsed = $watch.Elapsed.TotalSeconds
                            if ($null -ne $lag -and $lag -eq 0) { break }
                        }
                        $nextCountPollElapsed = $watch.Elapsed.TotalSeconds + $PollSeconds
                    }
                    if ($DisableProfiling) {
                        Start-Sleep -Seconds $PollSeconds
                    } else {
                        $remainingMS = $ProfileIntervalMilliseconds - [int]$iterationWatch.Elapsed.TotalMilliseconds
                        if ($remainingMS -gt 0) { Start-Sleep -Milliseconds $remainingMS }
                    }
                }
                $watch.Stop()
                $elapsed = [math]::Round($watch.Elapsed.TotalSeconds,3)
                $countFound = SqlScalar "SELECT count(*) FROM ingested_events WHERE kafka_topic = '$topic';"
                $distinctFound = SqlScalar "SELECT count(DISTINCT event_id) FROM ingested_events WHERE kafka_topic = '$topic';"
                $lag = ConsumerGroupLag $group
                $dlqDelta = (DlqOffset) - $dlqBefore
                if ($countFound -ne $Count -or $distinctFound -ne $Count -or $null -eq $lag -or $lag -ne 0 -or $dlqDelta -ne 0) {
                    throw "Correctness check failed: count=$countFound distinct=$distinctFound lag=$lag DLQ_delta=$dlqDelta"
                }
                $throughput = [math]::Round(($Count / $elapsed),2)
                $status = 'PASS'
                Write-Host "PASS: $throughput events/s; $elapsed s; $countFound unique rows; lag=$lag; DLQ delta=$dlqDelta" -ForegroundColor Green
            } catch {
                $why = $_.Exception.Message
                Write-Warning "FAIL $name : $why"
            } finally {
                # Only terminate processes created by this benchmark; no global Stop-Process by name.
                if ($null -ne $dockerStatsProc) {
                    try { $dockerStatsProc.Refresh(); if (-not $dockerStatsProc.HasExited) { Stop-Process -Id $dockerStatsProc.Id -Force -ErrorAction Stop } } catch { Write-Warning "Could not stop owned docker stats PID $($dockerStatsProc.Id): $_" }
                }
                foreach ($proc in $procs) {
                    try { $proc.Refresh(); if (-not $proc.HasExited) { Stop-Process -Id $proc.Id -Force -ErrorAction Stop } } catch { Write-Warning "Could not stop owned PID $($proc.Id): $_" }
                }
                $results.Add([pscustomobject]@{
                    Configuration=$name; Consumers=$config.Consumers; BatchSize=$config.BatchSize; Repeat=$run;
                    EventsExpected=$Count; EventsStored=$countFound; DistinctEventIds=$distinctFound;
                    DurationSec=$elapsed; EventsPerSec=$throughput; FinalLag=$lag; DlqDelta=$dlqDelta;
                    Status=$status; Error=$why; Topic=$topic; Group=$group;
                    ProfileCsv=$(if ($DisableProfiling) { '' } else { $profilePath })
                })
                $results | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $csvPath
            }
            # Stop at first failure to avoid producing misleading summary or wasting resources.
            if ($status -ne 'PASS') { throw "Benchmark $name failed. See $csvPath and logs in $out. Existing topic '$topic' was retained." }
        }
    }
} finally {
    $results | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $csvPath
}

$summary = foreach ($config in $configs) {
    $values = @($results | Where-Object { $_.Consumers -eq $config.Consumers -and $_.BatchSize -eq $config.BatchSize -and $_.Status -eq 'PASS' } | ForEach-Object { [double]$_.EventsPerSec } | Sort-Object)
    if ($values.Count -ne $Repeats) { throw 'Cannot summarize incomplete configuration.' }
    $middle = if ($values.Count % 2 -eq 1) { $values[[int][math]::Floor($values.Count/2)] } else { ($values[$values.Count/2-1] + $values[$values.Count/2]) / 2 }
    [pscustomobject]@{ Consumers=$config.Consumers; BatchSize=$config.BatchSize; Runs=$values.Count; MinEventsPerSec=$values[0]; MedianEventsPerSec=[math]::Round($middle,2); MaxEventsPerSec=$values[$values.Count-1] }
}
$summary | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $summaryPath
$summary | Format-Table -AutoSize
Write-Host "`nSaved: $csvPath" -ForegroundColor Green
Write-Host "Saved: $summaryPath" -ForegroundColor Green
Write-Host 'Note: duration starts before launching consumers and includes startup and polling overhead; not steady-state throughput.'
