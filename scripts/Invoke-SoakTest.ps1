<#
.SYNOPSIS
    Soak test (NFT-04): continuous traffic through the real publisher and consumer processes for a fixed time.

.DESCRIPTION
    Sends messages at a steady rate, samples the memory of both processes, and at the end checks that every
    accepted message was stored exactly once and that neither application logged errors or crashed.
    Writes docs/evidence/Soak-Test.md. Prerequisites: docker compose up -d, dotnet build.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts/Invoke-SoakTest.ps1 -DurationMinutes 10 -MessagesPerSecond 20
#>
[CmdletBinding()]
param(
    [int] $DurationMinutes = 10,
    [int] $MessagesPerSecond = 20,
    [int] $MaxConcurrentRequests = 8,
    [string] $ApiUrl = 'http://localhost:5100',
    [string] $Configuration = 'Debug'
)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Net.Http
# Allow concurrent requests like several API clients (the .NET Framework default is 2 connections per host).
[System.Net.ServicePointManager]::DefaultConnectionLimit = $MaxConcurrentRequests
[System.Net.ServicePointManager]::Expect100Continue = $false
$repoRoot = Split-Path -Parent $PSScriptRoot
$logDir = Join-Path $repoRoot 'logs/soak'
$evidenceFile = Join-Path $repoRoot 'docs/evidence/Soak-Test.md'
$sqlContainer = 'kafka-messaging-sqlserver'
$kafkaContainer = 'kafka-messaging-kafka'
$saPassword = $null
foreach ($line in Get-Content -LiteralPath (Join-Path $repoRoot '.env')) {
    if ($line -match '^\s*MSSQL_SA_PASSWORD=(.*)$') { $saPassword = $Matches[1].Trim() }
}
if (-not $saPassword) { throw 'MSSQL_SA_PASSWORD not found in .env (run scripts/Initialize-LocalEnvironment.ps1).' }

function Get-RowCount {
    $ErrorActionPreference = 'Continue'
    $output = docker exec -e "SQLCMDPASSWORD=$saPassword" $sqlContainer /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -d MessagesDb -h -1 -W -Q "SET NOCOUNT ON; SELECT COUNT(*) FROM dbo.Messages; SELECT COUNT(DISTINCT MessageId) FROM dbo.Messages"
    $values = @($output | Where-Object { $_ -match '^\d+$' })
    return [pscustomobject]@{ Rows = [int] $values[0]; Distinct = [int] $values[1] }
}

function Get-Lag {
    # Native tools write progress to stderr; that must not become a terminating error.
    $ErrorActionPreference = 'Continue'
    $output = docker exec $kafkaContainer /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group messages-consumer 2>&1
    $lag = 0
    foreach ($line in $output) {
        $columns = "$line".Trim() -split '\s+'
        if ($columns.Count -ge 6 -and $columns[1] -eq 'messages') { if ($columns[5] -match '^\d+$') { $lag += [int] $columns[5] } else { $lag += 1000000 } }
    }
    return $lag
}

function Get-GroupMemberCount {
    $ErrorActionPreference = 'Continue'
    $output = docker exec $kafkaContainer /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group messages-consumer --members 2>&1
    return @($output | Where-Object { "$_".Trim() -match '^messages-consumer\s' }).Count
}

function Start-App([string] $Dll, [hashtable] $Environment) {
    $info = New-Object System.Diagnostics.ProcessStartInfo
    $info.FileName = 'dotnet'
    $info.Arguments = "`"$Dll`""
    $info.WorkingDirectory = Split-Path -Parent $Dll
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    foreach ($key in $Environment.Keys) { $info.EnvironmentVariables[$key] = [string] $Environment[$key] }
    return [System.Diagnostics.Process]::Start($info)
}

function Receive-Responses([switch] $Wait) {
    for ($i = $script:pending.Count - 1; $i -ge 0; $i--) {
        $task = $script:pending[$i]
        if ($Wait) { try { [void] $task.Wait(30000) } catch { } }
        if (-not $task.IsCompleted) { continue }
        $completed = $task.Status -eq [System.Threading.Tasks.TaskStatus]::RanToCompletion
        if ($completed -and [int] $task.Result.StatusCode -eq 202) { $script:accepted++ } else { $script:rejected++ }
        if ($completed) { $task.Result.Dispose() }
        $script:pending.RemoveAt($i)
    }
}

# Instances started by hand would share the port and the consumer group with the instances this script starts.
$probe = New-Object System.Net.Http.HttpClient
try { [void] $probe.GetAsync("$ApiUrl/health").GetAwaiter().GetResult(); $apiInUse = $true } catch { $apiInUse = $false } finally { $probe.Dispose() }
if ($apiInUse) { throw "Something is already listening on $ApiUrl. Stop the publisher you started yourself (Ctrl+C) before running this script." }
if ((Get-GroupMemberCount) -gt 0) { throw 'Consumer group messages-consumer has active members. Stop the consumers you started yourself (Ctrl+C) before running this script; a killed consumer stays a member for up to 45 seconds.' }

if (Test-Path $logDir) { Remove-Item -Recurse -Force $logDir }
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

$publisher = Start-App (Join-Path $repoRoot "src/Messaging.Publisher.Api/bin/$Configuration/net10.0/Messaging.Publisher.Api.dll") @{
    ASPNETCORE_ENVIRONMENT = 'Development'; ASPNETCORE_URLS = $ApiUrl
    FileLogging__Enabled = 'true'; FileLogging__Path = (Join-Path $logDir 'publisher-.log')
}
$consumer = Start-App (Join-Path $repoRoot "src/Messaging.Consumer.Worker/bin/$Configuration/net10.0/Messaging.Consumer.Worker.dll") @{
    DOTNET_ENVIRONMENT = 'Development'
    FileLogging__Enabled = 'true'; FileLogging__Path = (Join-Path $logDir 'consumer-.log')
}

$http = New-Object System.Net.Http.HttpClient
$samples = New-Object System.Collections.Generic.List[object]
$pending = New-Object System.Collections.Generic.List[object]
$accepted = 0
$rejected = 0
try {
    $deadline = (Get-Date).AddSeconds(60)
    while ($true) {
        try { if ([int]$http.GetAsync("$ApiUrl/health").GetAwaiter().GetResult().StatusCode -eq 200) { break } } catch { }
        if ((Get-Date) -gt $deadline) { throw 'The publisher did not become healthy.' }
        Start-Sleep -Milliseconds 500
    }
    # Let the consumer join the group and drain anything left over from earlier runs before counting rows.
    $drainStartDeadline = (Get-Date).AddMinutes(2)
    do { Start-Sleep -Seconds 5 } while ((Get-Lag) -ne 0 -and (Get-Date) -lt $drainStartDeadline)
    $start = Get-RowCount
    $started = Get-Date
    $end = $started.AddMinutes($DurationMinutes)
    $nextSample = $started
    $interval = [TimeSpan]::FromMilliseconds(1000 / $MessagesPerSecond)
    $sequence = 0
    Write-Host "Soak test: $DurationMinutes min at $MessagesPerSecond msg/s"

    while ((Get-Date) -lt $end) {
        $tick = Get-Date
        $sequence++
        $body = '{"content":"soak message ' + $sequence + '","sender":"soak-' + ($sequence % 25) + '"}'
        $content = New-Object System.Net.Http.StringContent($body, [System.Text.Encoding]::UTF8, 'application/json')
        $pending.Add($http.PostAsync("$ApiUrl/api/messages", $content))
        Receive-Responses
        while ($pending.Count -ge $MaxConcurrentRequests) {
            [void] [System.Threading.Tasks.Task]::WaitAny([System.Threading.Tasks.Task[]] $pending.ToArray(), 1000)
            Receive-Responses
        }

        if ($tick -ge $nextSample) {
            $publisher.Refresh(); $consumer.Refresh()
            $samples.Add([pscustomobject]@{
                Minute = [math]::Round(($tick - $started).TotalMinutes, 1)
                Accepted = $accepted
                PublisherMB = [math]::Round($publisher.WorkingSet64 / 1MB)
                ConsumerMB = [math]::Round($consumer.WorkingSet64 / 1MB)
                Lag = (Get-Lag)
            })
            $nextSample = $tick.AddSeconds(30)
            Write-Host ("  {0,5} min  accepted={1,6}  publisher={2} MB  consumer={3} MB  lag={4}" -f $samples[-1].Minute, $accepted, $samples[-1].PublisherMB, $samples[-1].ConsumerMB, $samples[-1].Lag)
        }

        # Schedule against the start time so request latency and the sampling pauses do not lower the average rate.
        $remaining = $started.AddTicks($interval.Ticks * $sequence) - (Get-Date)
        if ($remaining -gt [TimeSpan]::Zero) { Start-Sleep -Milliseconds ([int][Math]::Ceiling($remaining.TotalMilliseconds)) }
    }
    $sendSeconds = ((Get-Date) - $started).TotalSeconds
    Receive-Responses -Wait

    $drainDeadline = (Get-Date).AddMinutes(3)
    while ((Get-Lag) -ne 0 -and (Get-Date) -lt $drainDeadline) { Start-Sleep -Seconds 2 }
    $finish = Get-RowCount
    $publisher.Refresh(); $consumer.Refresh()
    $alive = -not $publisher.HasExited -and -not $consumer.HasExited
}
finally {
    foreach ($process in @($publisher, $consumer)) { if ($process -and -not $process.HasExited) { Stop-Process -Id $process.Id -Force } }
}

$logText = (Get-ChildItem $logDir -Filter '*.log' | ForEach-Object { Get-Content $_.FullName -Raw }) -join "`n"
$errorLines = @(($logText -split "`r?`n") | Where-Object { $_ -match '\] (ERR|FTL|CRT)\]|\s(ERR|FTL)\]' })
$stored = $finish.Rows - $start.Rows
$duplicates = $finish.Rows - $finish.Distinct
$warmup = @($samples | Where-Object { $_.Minute -ge 2 } | Select-Object -First 1)
if ($warmup.Count -eq 0) { $warmup = @($samples | Select-Object -First 1) }
$last = $samples[$samples.Count - 1]
$memoryStable = ($last.ConsumerMB -le 2 * $warmup[0].ConsumerMB) -and ($last.PublisherMB -le 2 * $warmup[0].PublisherMB)
$passed = $alive -and $rejected -eq 0 -and $stored -eq $accepted -and $duplicates -eq 0 -and $errorLines.Count -eq 0 -and $memoryStable

$report = New-Object System.Collections.Generic.List[string]
$report.Add('# Soak test evidence (NFT-04)')
$report.Add('')
$report.Add("Generated by ``scripts/Invoke-SoakTest.ps1`` on $($started.ToString('yyyy-MM-dd HH:mm zzz')): $DurationMinutes minutes of continuous traffic (target $MessagesPerSecond messages/s, up to $MaxConcurrentRequests concurrent requests) through the real publisher and consumer processes (docker compose environment).")
$report.Add('')
$report.Add("**Result: $(if ($passed) { 'PASS' } else { 'FAIL' })**")
$report.Add('')
$report.Add('| Check | Value |')
$report.Add('|---|---|')
$report.Add("| Requests accepted (202) / rejected | $accepted / $rejected |")
$report.Add("| Achieved request rate | $([math]::Round($accepted / $sendSeconds, 1)) messages/s |")
$report.Add("| Rows stored during the test | $stored |")
$report.Add("| Duplicate MessageIds in dbo.Messages | $duplicates |")
$report.Add("| Final consumer lag | $(Get-Lag) |")
$report.Add("| Both processes still running at the end | $alive |")
$report.Add("| ERR/FTL entries in the application logs | $($errorLines.Count) |")
$report.Add("| Memory after warm-up -> at the end (publisher) | $($warmup[0].PublisherMB) MB -> $($last.PublisherMB) MB |")
$report.Add("| Memory after warm-up -> at the end (consumer) | $($warmup[0].ConsumerMB) MB -> $($last.ConsumerMB) MB |")
$report.Add('')
$report.Add('Samples (every 30 s):')
$report.Add('')
$report.Add('| Minute | Accepted | Publisher working set (MB) | Consumer working set (MB) | Consumer lag |')
$report.Add('|---|---|---|---|---|')
foreach ($sample in $samples) { $report.Add("| $($sample.Minute) | $($sample.Accepted) | $($sample.PublisherMB) | $($sample.ConsumerMB) | $($sample.Lag) |") }
if ($errorLines.Count -gt 0) { $report.Add(''); $report.Add('Error log entries:'); $report.Add('```'); $errorLines | Select-Object -First 20 | ForEach-Object { $report.Add($_) }; $report.Add('```') }
[System.IO.File]::WriteAllText($evidenceFile, ($report -join "`n") + "`n", (New-Object System.Text.UTF8Encoding($false)))
Write-Host "Soak test $(if ($passed) { 'PASSED' } else { 'FAILED' }); report: docs/evidence/Soak-Test.md"
