param(
    [Parameter(Mandatory=$true)]
    [string]$RunsCsv,
    [string]$OutputDirectory = ''
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Convert-Number($Value) {
    if ([string]::IsNullOrWhiteSpace([string]$Value)) { return $null }
    return [double]::Parse([string]$Value, [Globalization.CultureInfo]::InvariantCulture)
}

function Get-Numbers([object[]]$Rows, [string]$Property) {
    return @($Rows | ForEach-Object {
        $number = Convert-Number $_.$Property
        if ($null -ne $number) { $number }
    } | Sort-Object)
}

function Get-Percentile([double[]]$Values, [double]$Percentile) {
    if ($Values.Count -eq 0) { return $null }
    $index = [math]::Ceiling($Percentile * $Values.Count) - 1
    if ($index -lt 0) { $index = 0 }
    return $Values[$index]
}

function Get-Average([double[]]$Values) {
    if ($Values.Count -eq 0) { return $null }
    return [double](($Values | Measure-Object -Average).Average)
}

function Get-Delta([object[]]$Rows, [string]$Property) {
    $values = @($Rows | ForEach-Object {
        $number = Convert-Number $_.$Property
        if ($null -ne $number) { $number }
    })
    if ($values.Count -eq 0) { return $null }
    return $values[-1] - $values[0]
}

function Round-Value($Value, [int]$Digits = 2) {
    if ($null -eq $Value) { return $null }
    return [math]::Round([double]$Value, $Digits)
}

$runsPath = [IO.Path]::GetFullPath($RunsCsv)
if (-not (Test-Path -LiteralPath $runsPath)) { throw "Runs CSV does not exist: $runsPath" }
if ([string]::IsNullOrWhiteSpace($OutputDirectory)) { $OutputDirectory = Split-Path -Parent $runsPath }
$output = [IO.Path]::GetFullPath($OutputDirectory)
New-Item -ItemType Directory -Force -Path $output | Out-Null

$stamp = [IO.Path]::GetFileNameWithoutExtension($runsPath) -replace '^runs_', ''
$summaryPath = Join-Path $output "profile-summary_$stamp.csv"
$waitPath = Join-Path $output "profile-waits_$stamp.csv"
$runs = @(Import-Csv -LiteralPath $runsPath)
$waitRows = [System.Collections.Generic.List[object]]::new()

$summary = foreach ($run in $runs) {
    if ([string]::IsNullOrWhiteSpace($run.ProfileCsv) -or -not (Test-Path -LiteralPath $run.ProfileCsv)) {
        throw "Missing profile CSV for $($run.Configuration): $($run.ProfileCsv)"
    }
    $rows = @(Import-Csv -LiteralPath $run.ProfileCsv)
    if ($rows.Count -eq 0) { throw "Empty profile CSV: $($run.ProfileCsv)" }
    $active = @($rows | Where-Object { (Convert-Number $_.BatchLatencyCount) -gt 0 })
    $last = $rows[-1]

    $waitCounts = @{}
    foreach ($row in $active) {
        foreach ($entry in @($row.PostgresWaitEvents -split ';')) {
            if ($entry -match '^([^=]+)=(\d+)$') {
                $key = $Matches[1]
                if (-not $waitCounts.ContainsKey($key)) { $waitCounts[$key] = [pscustomobject]@{Samples=0; Backends=0} }
                $waitCounts[$key].Samples++
                $waitCounts[$key].Backends += [int]$Matches[2]
            }
        }
    }
    foreach ($key in ($waitCounts.Keys | Sort-Object)) {
        $waitRows.Add([pscustomobject]@{
            Configuration=$run.Configuration; Repeat=$run.Repeat; WaitEvent=$key;
            SamplesObserved=$waitCounts[$key].Samples; BackendsObserved=$waitCounts[$key].Backends;
            ActiveSamples=$active.Count
        })
    }

    $batchCount = Convert-Number $last.BatchLatencyCount
    $processingMS = Convert-Number $last.BatchLatencySumMS
    $parseMS = Convert-Number $last.ParseLatencySumMS
    $persistMS = Convert-Number $last.PersistLatencySumMS
    $dbBlocksRead = Get-Delta $rows 'DbBlocksRead'
    $dbBlocksHit = Get-Delta $rows 'DbBlocksHit'
    $hitRatio = $null
    if (($dbBlocksRead + $dbBlocksHit) -gt 0) { $hitRatio = 100 * $dbBlocksHit / ($dbBlocksRead + $dbBlocksHit) }

    $pgCpu = @(Get-Numbers $active 'PostgresCpuPercent')
    $kafkaCpu = @(Get-Numbers $active 'KafkaCpuPercent')
    $consumerCpu = @(Get-Numbers $active 'ConsumerCpuCorePercent')
    $hostCpuValues = @(Get-Numbers $active 'HostCpuPercent')
    $wslCpuValues = @(Get-Numbers $active 'WslVmCpuCorePercent')
    $connections = @(Get-Numbers $active 'PostgresConnectionsActive')
    $reportedLag = @(Get-Numbers $active 'ConsumerReportedLag')
    $intervals = @(Get-Numbers $rows 'ActualIntervalMS')
    $collectionTimes = @(Get-Numbers $rows 'ProfileCollectionMS')
    $availableMemory = @(Get-Numbers $active 'HostAvailableMemoryMB')

    [pscustomobject]@{
        Configuration=$run.Configuration; Repeat=$run.Repeat; Events=$run.EventsExpected;
        DurationSec=$run.DurationSec; EventsPerSec=$run.EventsPerSec; Samples=$rows.Count; ActiveSamples=$active.Count;
        MedianSampleIntervalMS=Round-Value (Get-Percentile $intervals 0.5) 1;
        MedianCollectionMS=Round-Value (Get-Percentile $collectionTimes 0.5) 1;
        ErrorSamples=@($rows | Where-Object { -not [string]::IsNullOrWhiteSpace($_.SampleErrors) }).Count;
        BatchCount=$batchCount; AvgBatchProcessingMS=Round-Value ($processingMS / $batchCount);
        AvgBatchParseMS=Round-Value ($parseMS / $batchCount); AvgBatchPersistMS=Round-Value ($persistMS / $batchCount);
        ParseSharePercent=Round-Value (100 * $parseMS / $processingMS) 1;
        PersistSharePercent=Round-Value (100 * $persistMS / $processingMS) 1;
        PostgresCpuMedian=Round-Value (Get-Percentile $pgCpu 0.5) 1; PostgresCpuP95=Round-Value (Get-Percentile $pgCpu 0.95) 1;
        KafkaCpuMedian=Round-Value (Get-Percentile $kafkaCpu 0.5) 1; KafkaCpuP95=Round-Value (Get-Percentile $kafkaCpu 0.95) 1;
        ConsumerCpuCoresMedian=Round-Value ((Get-Percentile $consumerCpu 0.5) / 100);
        ConsumerCpuCoresP95=Round-Value ((Get-Percentile $consumerCpu 0.95) / 100);
        HostCpuMedian=Round-Value (Get-Percentile $hostCpuValues 0.5) 1; HostCpuP95=Round-Value (Get-Percentile $hostCpuValues 0.95) 1;
        WslVmCpuCoresMedian=Round-Value ((Get-Percentile $wslCpuValues 0.5) / 100);
        WslVmCpuCoresP95=Round-Value ((Get-Percentile $wslCpuValues 0.95) / 100);
        WslVmWorkingSetMaxMB=Round-Value (Get-Percentile @(Get-Numbers $active 'WslVmWorkingSetMB') 1) 1;
        PostgresActiveConnectionsAverage=Round-Value (Get-Average $connections);
        PostgresActiveConnectionsMax=Get-Percentile $connections 1;
        MaxConsumerReportedLag=Get-Percentile $reportedLag 1;
        WalMB=Round-Value ((Get-Delta $rows 'WalBytes') / 1MB) 1;
        WalBytesPerEvent=Round-Value ((Get-Delta $rows 'WalBytes') / [double]$run.EventsExpected) 1;
        WalFullPageImages=Get-Delta $rows 'WalFullPageImages'; WalBuffersFull=Get-Delta $rows 'WalBuffersFull';
        WalWrites=Get-Delta $rows 'WalWrites'; WalSyncs=Get-Delta $rows 'WalSyncs';
        DbReadMB=Round-Value ($dbBlocksRead * 8 / 1024) 1; DbBufferHitPercent=Round-Value $hitRatio 2;
        CheckpointsRequested=Get-Delta $rows 'CheckpointsRequested'; CheckpointBuffers=Get-Delta $rows 'CheckpointBuffers';
        PostgresBlockWriteMB=Round-Value (Get-Delta $rows 'PostgresBlockWriteMB') 1;
        KafkaNetOutputMB=Round-Value (Get-Delta $rows 'KafkaNetOutputMB') 1;
        ConsumerWorkingSetMaxMB=Round-Value (Get-Percentile @(Get-Numbers $active 'ConsumerWorkingSetMB') 1) 1;
        PostgresMemoryMaxMB=Round-Value (Get-Percentile @(Get-Numbers $active 'PostgresMemoryMB') 1) 1;
        KafkaMemoryMaxMB=Round-Value (Get-Percentile @(Get-Numbers $active 'KafkaMemoryMB') 1) 1;
        HostAvailableMemoryMinMB=Round-Value (Get-Percentile $availableMemory 0) 1
    }
}

$summary | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $summaryPath
$waitRows | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $waitPath
$summary | Format-Table Repeat,EventsPerSec,AvgBatchProcessingMS,AvgBatchParseMS,AvgBatchPersistMS,PostgresCpuMedian,KafkaCpuMedian,ConsumerCpuCoresMedian,WalMB -AutoSize
Write-Host "Saved: $summaryPath"
Write-Host "Saved: $waitPath"
