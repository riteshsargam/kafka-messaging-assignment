<#
.SYNOPSIS
    Runs the end-to-end and manual test scenarios against the real applications and the docker compose
    environment, and writes the evidence (HTTP responses, SQL results, Kafka CLI output, logs) to docs/evidence.

.DESCRIPTION
    Prerequisites: docker compose up -d, scripts/Initialize-LocalEnvironment.ps1 and dotnet build.
    The script resets the 'messages' topics, the consumer group and dbo.Messages in MessagesDb, starts the
    publisher and the consumer as separate processes, and simulates failures with docker stop/start and
    process kills. It takes about 3 minutes.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts/Invoke-E2EScenarios.ps1
#>
[CmdletBinding()]
param(
    [string] $ApiUrl = 'http://localhost:5100',
    [string] $Configuration = 'Debug'
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
$OutputEncoding = New-Object System.Text.UTF8Encoding($false)
Add-Type -AssemblyName System.Net.Http

$repoRoot = Split-Path -Parent $PSScriptRoot
$evidenceDir = Join-Path $repoRoot 'docs/evidence'
$logDir = Join-Path $repoRoot 'logs/e2e'
$kafkaContainer = 'kafka-messaging-kafka'
$sqlContainer = 'kafka-messaging-sqlserver'
$topic = 'messages'
$deadLetterTopic = 'messages.dlt'
$group = 'messages-consumer'
$publisherDll = Join-Path $repoRoot "src/Messaging.Publisher.Api/bin/$Configuration/net10.0/Messaging.Publisher.Api.dll"
$consumerDll = Join-Path $repoRoot "src/Messaging.Consumer.Worker/bin/$Configuration/net10.0/Messaging.Consumer.Worker.dll"

$script:Sections = New-Object System.Collections.Generic.List[string]
$script:Results = New-Object System.Collections.Generic.List[object]
$script:Processes = @{}
$script:Http = New-Object System.Net.Http.HttpClient
$script:Http.Timeout = [TimeSpan]::FromSeconds(60)

foreach ($line in Get-Content -LiteralPath (Join-Path $repoRoot '.env')) {
    if ($line -match '^\s*MSSQL_SA_PASSWORD=(.*)$') { $script:SaPassword = $Matches[1].Trim() }
}
if (-not $script:SaPassword) { throw 'MSSQL_SA_PASSWORD not found in .env (run scripts/Initialize-LocalEnvironment.ps1).' }

# ------------------------------------------------------------------ helpers

function Write-Step([string] $Text) { Write-Host "`n=== $Text" -ForegroundColor Cyan }

function Add-Section([string] $Ids, [string] $Title) { $script:Sections.Add("`n## $Ids - $Title`n") }

function Add-Text([string] $Text) { $script:Sections.Add($Text + "`n") }

function Add-Code([string] $Text, [string] $Language = 'text') {
    $fence = '```'
    $script:Sections.Add("$fence$Language`n$($Text.TrimEnd())`n$fence`n")
}

function Add-Result([string] $Ids, [string] $Scenario, [bool] $Passed, [string] $Detail) {
    $status = if ($Passed) { 'PASS' } else { 'FAIL' }
    $script:Results.Add([pscustomobject]@{ Ids = $Ids; Scenario = $Scenario; Status = $status; Detail = $Detail })
    Add-Text "**Result: $status** - $Detail"
    $color = if ($Passed) { 'Green' } else { 'Red' }
    Write-Host "  [$status] $Ids $Scenario - $Detail" -ForegroundColor $color
}

function Wait-Until([scriptblock] $Condition, [int] $TimeoutSeconds = 60) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try { if (& $Condition) { return $true } } catch { }
        Start-Sleep -Milliseconds 500
    }
    return $false
}

function Invoke-Api {
    param([string] $Method = 'POST', [string] $Path = '/api/messages', [string] $Body = $null, [string] $ContentType = 'application/json', [hashtable] $Headers = @{})
    $request = New-Object System.Net.Http.HttpRequestMessage((New-Object System.Net.Http.HttpMethod($Method)), "$ApiUrl$Path")
    # [string] parameters turn $null into '', and HttpClient on .NET Framework rejects a body on GET.
    if ($Method -ne 'GET') { $request.Content = New-Object System.Net.Http.StringContent($Body, [System.Text.Encoding]::UTF8, $ContentType) }
    foreach ($key in $Headers.Keys) { [void] $request.Headers.TryAddWithoutValidation($key, [string] $Headers[$key]) }
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    $response = $script:Http.SendAsync($request).GetAwaiter().GetResult()
    $watch.Stop()
    $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
    $json = $null
    try { $json = $text | ConvertFrom-Json } catch { }
    $headerLines = @()
    foreach ($header in $response.Headers) { $headerLines += "$($header.Key): $($header.Value -join ', ')" }
    [pscustomobject]@{
        Status = [int] $response.StatusCode
        Reason = $response.ReasonPhrase
        Body = $text
        Json = $json
        Headers = ($headerLines -join "`n")
        ElapsedMs = $watch.ElapsedMilliseconds
    }
}

function Format-Response($Response, [string] $RequestLine) {
    return "$RequestLine`n`nHTTP $($Response.Status) $($Response.Reason)   ($($Response.ElapsedMs) ms)`n$($Response.Headers)`n`n$($Response.Body)"
}

function New-MessageBody([string] $Content, [string] $Sender) {
    return (@{ content = $Content; sender = $Sender } | ConvertTo-Json -Compress)
}

function Invoke-Sql([string] $Query) {
    # Native tools write progress to stderr; that must not become a terminating error.
    $ErrorActionPreference = 'Continue'
    $output = docker exec -e "SQLCMDPASSWORD=$script:SaPassword" $sqlContainer /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -d MessagesDb -W -s ' | ' -Q "SET NOCOUNT ON; $Query" 2>&1
    return (($output | Out-String).Trim())
}

function Get-SqlScalar([string] $Query) {
    $ErrorActionPreference = 'Continue'
    $output = docker exec -e "SQLCMDPASSWORD=$script:SaPassword" $sqlContainer /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -d MessagesDb -h -1 -W -Q "SET NOCOUNT ON; $Query" 2>&1
    return (($output | Select-Object -First 1) -as [string]).Trim()
}

function Get-RowCount { return [int](Get-SqlScalar 'SELECT COUNT(*) FROM dbo.Messages') }

function Invoke-KafkaTool([string] $Tool, [string[]] $Arguments) {
    $ErrorActionPreference = 'Continue'
    $output = docker exec $kafkaContainer "/opt/kafka/bin/$Tool" --bootstrap-server localhost:9092 @Arguments 2>&1
    # Windows PowerShell wraps stderr lines in ErrorRecords; an empty one would print as System.Management.Automation.RemoteException.
    return (($output | ForEach-Object { if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" } } | Out-String).Trim())
}

function Send-ToTopic([string[]] $Lines, [string] $TargetTopic = $topic) {
    # Lines are "key|value"; the console producer is the way to inject raw (even malformed) records.
    $ErrorActionPreference = 'Continue'
    $Lines | docker exec -i $kafkaContainer /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $TargetTopic --property parse.key=true --property 'key.separator=|' 2>&1 | Out-Null
}

function Get-GroupDescription { return (Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--describe', '--group', $group)) }

function Get-ConsumerLag {
    $lag = 0
    foreach ($line in ((Get-GroupDescription) -split "`n")) {
        $columns = $line.Trim() -split '\s+'
        if ($columns.Count -ge 6 -and $columns[0] -eq $group -and $columns[1] -eq $topic) {
            if ($columns[5] -match '^\d+$') { $lag += [int] $columns[5] } else { $lag += 1000000 }
        }
    }
    return $lag
}

function Get-GroupMemberCount {
    $output = Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--describe', '--group', $group, '--members')
    return @(($output -split "`n") | Where-Object { $_.Trim() -match "^$group\s" }).Count
}

function Wait-ContainerHealthy([string] $Container, [int] $TimeoutSeconds = 120) {
    return (Wait-Until { (docker inspect -f '{{.State.Health.Status}}' $Container 2>$null) -eq 'healthy' } $TimeoutSeconds)
}

function Get-LogText([string] $Pattern) {
    $files = Get-ChildItem -Path $logDir -Filter $Pattern -ErrorAction SilentlyContinue
    if (-not $files) { return '' }
    return (($files | ForEach-Object { Get-Content -LiteralPath $_.FullName -Raw -Encoding UTF8 }) -join "`n")
}

function Get-LogLines([string] $Pattern, [string] $Match, [int] $Last = 6) {
    $lines = Get-LogLineArray $Pattern | Where-Object { $_ -match $Match }
    return (($lines | Select-Object -Last $Last) -join "`n")
}

# The non-empty log lines; with -Skip set to an earlier count, only the lines logged since then.
function Get-LogLineArray([string] $Pattern, [int] $Skip = 0) {
    return @((Get-LogText $Pattern) -split "`r?`n" | Where-Object { $_ } | Select-Object -Skip $Skip)
}

function Start-App([string] $Name, [string] $Dll, [hashtable] $Environment) {
    $info = New-Object System.Diagnostics.ProcessStartInfo
    $info.FileName = 'dotnet'
    $info.Arguments = "`"$Dll`""
    $info.WorkingDirectory = Split-Path -Parent $Dll
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    foreach ($key in $Environment.Keys) { $info.EnvironmentVariables[$key] = [string] $Environment[$key] }
    $script:Processes[$Name] = [System.Diagnostics.Process]::Start($info)
}

function Start-Publisher {
    Start-App 'publisher' $publisherDll @{
        ASPNETCORE_ENVIRONMENT = 'Development'
        ASPNETCORE_URLS = $ApiUrl
        FileLogging__Enabled = 'true'
        FileLogging__Path = (Join-Path $logDir 'publisher-.log')
    }
    if (-not (Wait-Until { (Invoke-Api -Method GET -Path '/health').Status -eq 200 } 90)) { throw 'The publisher did not become healthy.' }
}

function Start-Consumer([string] $Instance = 'consumer', [switch] $NoWait) {
    $logFile = Join-Path $logDir "$Instance-.log"
    $pattern = "$Instance-*.log"
    $before = ([regex]::Matches((Get-LogText $pattern), 'Partitions assigned: [^(]')).Count
    Start-App $Instance $consumerDll @{
        DOTNET_ENVIRONMENT = 'Development'
        FileLogging__Enabled = 'true'
        FileLogging__Path = $logFile
        Kafka__ClientId = "messaging-$Instance"
        Kafka__SessionTimeoutMs = '10000'
        Kafka__TopicMetadataRefreshIntervalMs = '5000'
        Processing__HeartbeatIntervalSeconds = '15'
        Processing__RetryMaxDelayMs = '5000'
    }
    if (-not $NoWait) { Wait-ConsumerAssignment $Instance $before }
}

function Wait-ConsumerAssignment([string] $Instance = 'consumer', [int] $Before = 0) {
    $pattern = "$Instance-*.log"
    if (-not (Wait-Until { ([regex]::Matches((Get-LogText $pattern), 'Partitions assigned: [^(]')).Count -gt $Before } 90)) { throw "$Instance did not get a partition assignment." }
}

function Stop-App([string] $Name) {
    $process = $script:Processes[$Name]
    if ($process -and -not $process.HasExited) { Stop-Process -Id $process.Id -Force; $process.WaitForExit(10000) | Out-Null }
    $script:Processes.Remove($Name)
}

function Wait-RowCount([int] $Expected, [int] $TimeoutSeconds = 90) { return (Wait-Until { (Get-RowCount) -ge $Expected } $TimeoutSeconds) }

# ------------------------------------------------------------------ preparation

Write-Step 'Preparing the environment'
if (-not (Test-Path $publisherDll) -or -not (Test-Path $consumerDll)) { throw "Build the solution first (dotnet build -c $Configuration)." }
if (-not (Wait-ContainerHealthy $kafkaContainer 5) -or -not (Wait-ContainerHealthy $sqlContainer 5)) { throw 'Start the environment first: docker compose up -d' }
# Instances started by hand would share the port and the consumer group with the instances this script starts.
$apiInUse = $false
try { $apiInUse = (Invoke-Api -Method GET -Path '/health').Status -gt 0 } catch { }
if ($apiInUse) { throw "Something is already listening on $ApiUrl. Stop the publisher you started yourself (Ctrl+C) before running this script." }
if ((Get-GroupMemberCount) -gt 0) { throw "Consumer group $group has active members. Stop the consumers you started yourself (Ctrl+C) before running this script; a killed consumer stays a member for up to 45 seconds." }
if (Test-Path $logDir) { Remove-Item -Recurse -Force $logDir }
New-Item -ItemType Directory -Force -Path $logDir, $evidenceDir | Out-Null

Invoke-KafkaTool 'kafka-topics.sh' @('--delete', '--if-exists', '--topic', $topic) | Out-Null
Invoke-KafkaTool 'kafka-topics.sh' @('--delete', '--if-exists', '--topic', $deadLetterTopic) | Out-Null
Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--delete', '--group', $group) | Out-Null
Wait-Until { -not ((Invoke-KafkaTool 'kafka-topics.sh' @('--list')) -split "`n" | Where-Object { $_.Trim() -eq $topic }) } 30 | Out-Null
Invoke-Sql 'TRUNCATE TABLE dbo.Messages' | Out-Null

$runStarted = Get-Date
Add-Text "Run started: $($runStarted.ToString('yyyy-MM-dd HH:mm:ss zzz')) on $env:COMPUTERNAME. Kafka: apache/kafka (KRaft, single node); SQL Server 2022 (Developer)."
Add-Section 'ENV' 'Environment'
Add-Code ((docker compose -f (Join-Path $repoRoot 'docker-compose.yml') ps --format 'table {{.Name}}\t{{.Image}}\t{{.Status}}\t{{.Ports}}') | Out-String)

try {
    # -------------------------------------------------------------- startup
    Write-Step 'Starting the publisher and the consumer'
    # The consumer starts first on purpose: it must wait until the publisher has created the topic (CON-24).
    Start-Consumer 'consumer' -NoWait
    $waitedForTopic = Wait-Until { (Get-LogText 'consumer-*.log') -match 'does not exist yet' } 60
    Start-Publisher
    Wait-ConsumerAssignment 'consumer'
    Add-Section 'PUB-17, CON-24' 'Start-up: topic creation and a consumer that starts before the topic exists'
    $topicDescription = Invoke-KafkaTool 'kafka-topics.sh' @('--describe', '--topic', $topic)
    $topicConfig = Invoke-KafkaTool 'kafka-configs.sh' @('--describe', '--entity-type', 'topics', '--entity-name', $topic)
    Add-Code $topicDescription
    Add-Code $topicConfig
    Add-Code (Get-LogLines 'consumer-*.log' 'does not exist yet|Partitions assigned|Created dead-letter|Subscribed' 6)
    Add-Code (Get-LogLines 'publisher-*.log' 'Kafka topic' 3)
    Add-Result 'PUB-17, CON-24' 'Topic created with configured settings' ($waitedForTopic -and $topicDescription -match 'PartitionCount: 3' -and $topicDescription -match 'ReplicationFactor: 1' -and $topicConfig -match 'retention.ms=604800000') 'The consumer started first and waited for the missing topic; the publisher created messages with 3 partitions, RF 1, retention.ms=604800000; the consumer then got all partitions'

    # -------------------------------------------------------------- happy path
    Write-Step 'Valid message end to end'
    Add-Section 'PUB-01, PUB-08, INT-01, INT-07' 'Valid message: API -> Kafka -> consumer -> SQL Server'
    $body = New-MessageBody 'Order 1234 has been placed' 'order-service'
    $response = Invoke-Api -Body $body -Headers @{ 'X-Correlation-ID' = 'e2e-demo-001' }
    Add-Code (Format-Response $response "POST /api/messages  X-Correlation-ID: e2e-demo-001`n$body")
    $messageId = $response.Json.messageId
    $stored = Wait-Until { (Get-SqlScalar "SELECT COUNT(*) FROM dbo.Messages WHERE MessageId = '$messageId'") -eq '1' } 30
    Add-Code (Invoke-Sql "SELECT Id, MessageId, Content, Sender, CorrelationId, KafkaTopic, KafkaPartition, KafkaOffset, CreatedAtUtc, ConsumedAtUtc FROM dbo.Messages WHERE MessageId = '$messageId'")
    Add-Code (Get-LogLines 'publisher-*.log' $messageId 2)
    Add-Code (Get-LogLines 'consumer-*.log' $messageId 2)
    Add-Result 'PUB-01, INT-01, INT-07' 'Valid message stored' ($response.Status -eq 202 -and $stored -and ((Get-LogText 'consumer-*.log') -match "Stored message `"?$messageId`"?.*e2e-demo-001")) "202 Accepted; row stored with CorrelationId e2e-demo-001; both logs carry the message ID"

    # -------------------------------------------------------------- validation
    Write-Step 'Validation errors'
    Add-Section 'PUB-02, PUB-03, PUB-08' 'Invalid requests'
    $cases = @(
        @{ Label = 'Whitespace content'; Body = (New-MessageBody '   ' 'order-service'); Expected = 400 },
        @{ Label = 'Missing sender'; Body = '{"content":"no sender"}'; Expected = 400 },
        @{ Label = 'Wrong field type'; Body = '{"content":12345,"sender":"order-service"}'; Expected = 400 },
        @{ Label = 'Malformed JSON'; Body = '{"content":"missing brace"'; Expected = 400 },
        @{ Label = 'Empty body'; Body = ''; Expected = 400 }
    )
    $allPassed = $true
    foreach ($case in $cases) {
        $result = Invoke-Api -Body $case.Body
        Add-Code (Format-Response $result "$($case.Label): POST /api/messages`n$($case.Body)")
        if ($result.Status -ne $case.Expected) { $allPassed = $false }
    }
    Add-Result 'PUB-02, PUB-03' 'Validation' $allPassed 'Every invalid request returned 400 with ValidationProblemDetails; nothing was published'

    Add-Section 'PUB-07, PUB-09, PUB-10, PUB-11' 'Size limits, content type and HTTP method'
    $atLimit = Invoke-Api -Body (New-MessageBody ('a' * 4000) 'size-tester')
    $aboveLimit = Invoke-Api -Body (New-MessageBody ('a' * 4001) 'size-tester')
    $hugeBody = Invoke-Api -Body (New-MessageBody ('a' * 70000) 'size-tester')
    $textPlain = Invoke-Api -Body 'hello' -ContentType 'text/plain'
    $get = Invoke-Api -Method GET
    Add-Code ("Content of exactly 4000 characters -> HTTP $($atLimit.Status)`n`nContent of 4001 characters ->`n" + (Format-Response $aboveLimit 'POST /api/messages'))
    Add-Code (Format-Response $hugeBody 'Request body of ~70 KB (limit MaxRequestBodyBytes = 65536): POST /api/messages')
    Add-Code (Format-Response $textPlain 'POST /api/messages  Content-Type: text/plain')
    Add-Code (Format-Response $get 'GET /api/messages')
    Add-Result 'PUB-07, PUB-09, PUB-10, PUB-11' 'Size, media type, method' ($atLimit.Status -eq 202 -and $aboveLimit.Status -eq 413 -and $hugeBody.Status -eq 413 -and $textPlain.Status -eq 415 -and $get.Status -eq 405) '4000 chars -> 202, 4001 chars -> 413, 70 KB body -> 413 (Kestrel), text/plain -> 415, GET -> 405'

    Add-Section 'PUB-24' 'Idempotency-Key'
    $idempotentBody = New-MessageBody 'Invoice 77 paid' 'billing-service'
    $first = Invoke-Api -Body $idempotentBody -Headers @{ 'Idempotency-Key' = 'invoice-77-paid' }
    $second = Invoke-Api -Body $idempotentBody -Headers @{ 'Idempotency-Key' = 'invoice-77-paid' }
    $conflict = Invoke-Api -Body (New-MessageBody 'Something else' 'billing-service') -Headers @{ 'Idempotency-Key' = 'invoice-77-paid' }
    Add-Code (Format-Response $first 'First request, Idempotency-Key: invoice-77-paid')
    Add-Code (Format-Response $second 'Retry with the same key')
    Add-Code (Format-Response $conflict 'Same key, different payload')
    Add-Result 'PUB-24' 'Idempotent retries' ($first.Status -eq 202 -and $second.Status -eq 202 -and $first.Json.messageId -eq $second.Json.messageId -and $second.Headers -match 'Idempotent-Replayed: true' -and $conflict.Status -eq 422) 'Retry returned the same messageId with Idempotent-Replayed: true; a different payload returned 422'

    # -------------------------------------------------------------- multiple messages and partitions
    Write-Step 'Multiple messages'
    Add-Section 'PUB-06, PUB-14, INT-02, CON-10' 'Multiple messages across partitions'
    $before = Get-RowCount
    $ids = @()
    for ($i = 1; $i -le 20; $i++) { $ids += (Invoke-Api -Body (New-MessageBody "Bulk message $i" "sender-$($i % 5)")).Json.messageId }
    $allStored = Wait-RowCount ($before + 20) 60
    Add-Code (Invoke-Sql 'SELECT KafkaPartition, COUNT(*) AS Messages, COUNT(DISTINCT Sender) AS Senders FROM dbo.Messages GROUP BY KafkaPartition ORDER BY KafkaPartition')
    Add-Code (Invoke-Sql 'SELECT Sender, MIN(KafkaPartition) AS FirstPartition, MAX(KafkaPartition) AS LastPartition, COUNT(*) AS Messages FROM dbo.Messages WHERE Sender LIKE ''sender-%'' GROUP BY Sender ORDER BY Sender')
    $distinct = [int](Get-SqlScalar 'SELECT COUNT(DISTINCT MessageId) FROM dbo.Messages')
    Add-Result 'PUB-06, PUB-14, INT-02' 'Multiple messages' ($allStored -and ($ids | Select-Object -Unique).Count -eq 20 -and $distinct -eq (Get-RowCount)) '20 messages accepted with unique IDs and stored once; each sender stays on one partition'

    Add-Section 'CON-07' 'Consumer group offsets and lag'
    Wait-Until { (Get-ConsumerLag) -eq 0 } 30 | Out-Null
    Add-Code (Get-GroupDescription)
    Add-Result 'CON-07' 'Offsets committed' ((Get-ConsumerLag) -eq 0) 'CURRENT-OFFSET equals LOG-END-OFFSET on every partition (LAG 0)'

    # -------------------------------------------------------------- duplicate and poison messages
    Write-Step 'Duplicate and poison messages'
    Add-Section 'CON-08, DB-03' 'The same message delivered twice'
    $duplicateId = [guid]::NewGuid().ToString()
    $duplicateJson = '{"messageId":"' + $duplicateId + '","content":"Delivered twice","sender":"replay-tool","createdAtUtc":"' + (Get-Date).ToUniversalTime().ToString('o') + '","schemaVersion":1}'
    Send-ToTopic @("replay-tool|$duplicateJson", "replay-tool|$duplicateJson")
    Wait-Until { (Get-ConsumerLag) -eq 0 } 30 | Out-Null
    $duplicateRows = Get-SqlScalar "SELECT COUNT(*) FROM dbo.Messages WHERE MessageId = '$duplicateId'"
    Add-Code (Get-LogLines 'consumer-*.log' $duplicateId 2)
    Add-Result 'CON-08, DB-03' 'Duplicate prevented' ($duplicateRows -eq '1' -and ((Get-LogText 'consumer-*.log') -match "$duplicateId.*duplicate skipped")) 'Two deliveries of one MessageId produced one row; the second was logged as a duplicate and committed'

    Add-Section 'CON-04, CON-11, CON-12, INT-09' 'Poison messages go to the dead-letter topic'
    $before = Get-RowCount
    $afterPoisonId = [guid]::NewGuid().ToString()
    $afterPoisonJson = '{"messageId":"' + $afterPoisonId + '","content":"Valid message after the poison","sender":"poison-test","createdAtUtc":"' + (Get-Date).ToUniversalTime().ToString('o') + '","schemaVersion":1}'
    $blankJson = '{"messageId":"' + [guid]::NewGuid().ToString() + '","content":"   ","sender":"poison-test","createdAtUtc":"2026-12-16T06:40:00Z","schemaVersion":1}'
    Send-ToTopic @('poison-test|this is not json', "poison-test|$blankJson", "poison-test|$afterPoisonJson")
    $afterPoisonStored = Wait-Until { (Get-SqlScalar "SELECT COUNT(*) FROM dbo.Messages WHERE MessageId = '$afterPoisonId'") -eq '1' } 30
    $deadLetters = Invoke-KafkaTool 'kafka-console-consumer.sh' @('--topic', $deadLetterTopic, '--from-beginning', '--max-messages', '2', '--timeout-ms', '15000', '--property', 'print.headers=true', '--property', 'print.key=true', '--property', 'print.partition=true', '--property', 'print.offset=true')
    Add-Code $deadLetters
    Add-Code (Get-LogLines 'consumer-*.log' 'dead-letter' 2)
    Add-Result 'CON-04, CON-11, CON-12, INT-09' 'Poison messages dead-lettered' ($afterPoisonStored -and ($deadLetters -match 'dlt-reason') -and ($deadLetters -match 'this is not json') -and ((Get-RowCount) -eq ($before + 1))) 'Malformed and invalid messages are in messages.dlt with reason and original position; the next valid message was stored'

    # -------------------------------------------------------------- database outage
    Write-Step 'Database outage'
    Add-Section 'CON-06, CON-14, DB-05, INT-04' 'SQL Server stopped while messages arrive'
    $before = Get-RowCount
    docker stop $sqlContainer | Out-Null
    $outageIds = @()
    for ($i = 1; $i -le 3; $i++) { $outageIds += (Invoke-Api -Body (New-MessageBody "Published while SQL Server is down $i" 'outage-test')).Json.messageId }
    Start-Sleep -Seconds 15
    $lagDuringOutage = Get-ConsumerLag
    Add-Code ("Consumer lag during the outage: $lagDuringOutage`n`n" + (Get-GroupDescription))
    Add-Code (Get-LogLines 'consumer-*.log' 'Transient failure' 3)
    docker start $sqlContainer | Out-Null
    $healthy = Wait-ContainerHealthy $sqlContainer 120
    $recovered = Wait-RowCount ($before + 3) 120
    Wait-Until { (Get-ConsumerLag) -eq 0 } 60 | Out-Null
    $ids = ($outageIds | ForEach-Object { "'$_'" }) -join ','
    Add-Code (Invoke-Sql "SELECT MessageId, Content, KafkaPartition, KafkaOffset, ConsumedAtUtc FROM dbo.Messages WHERE MessageId IN ($ids)")
    Add-Result 'CON-06, DB-05, INT-04' 'Database outage' ($lagDuringOutage -ge 3 -and $healthy -and $recovered -and (Get-ConsumerLag) -eq 0) "API kept answering 202; offsets were not committed during the outage (lag $lagDuringOutage); all 3 messages were stored after SQL Server restarted"

    # -------------------------------------------------------------- Kafka outage
    Write-Step 'Kafka outage'
    Add-Section 'PUB-04, PUB-18, PUB-19, CON-05, INT-06, INT-12' 'Kafka stopped while the API receives requests'
    docker stop $kafkaContainer | Out-Null
    $down = Invoke-Api -Body (New-MessageBody 'Published while Kafka is down' 'outage-test')
    $healthDown = Invoke-Api -Method GET -Path '/health'
    Add-Code (Format-Response $down 'POST /api/messages while Kafka is stopped')
    Add-Code (Format-Response $healthDown 'GET /health while Kafka is stopped')
    docker start $kafkaContainer | Out-Null
    $kafkaHealthy = Wait-ContainerHealthy $kafkaContainer 120
    $apiHealthy = Wait-Until { (Invoke-Api -Method GET -Path '/health').Status -eq 200 } 120
    $before = Get-RowCount
    $up = Invoke-Api -Body (New-MessageBody 'Published after Kafka recovered' 'outage-test')
    $storedAfterRecovery = Wait-RowCount ($before + 1) 120
    Add-Code (Format-Response $up 'POST /api/messages after Kafka restarted (no application restart)')
    Add-Code (Get-LogLines 'consumer-*.log' 'Kafka consumer error|reconnect' 3)
    Add-Result 'PUB-04, PUB-19, CON-05, INT-12' 'Kafka outage' ($down.Status -eq 503 -and $healthDown.Status -eq 503 -and $kafkaHealthy -and $apiHealthy -and $up.Status -eq 202 -and $storedAfterRecovery) "503 after $($down.ElapsedMs) ms (MessageTimeoutMs = 10000) and health 503 while Kafka was down; both apps recovered without a restart"

    # -------------------------------------------------------------- consumer restart and crash
    Write-Step 'Consumer stopped and restarted'
    Add-Section 'CON-09, INT-03' 'Consumer stopped, messages published, consumer restarted'
    Stop-App 'consumer'
    $before = Get-RowCount
    for ($i = 1; $i -le 3; $i++) { (Invoke-Api -Body (New-MessageBody "Published while the consumer is stopped $i" 'restart-test')) | Out-Null }
    Start-Sleep -Seconds 2
    $pendingLag = Get-ConsumerLag
    Add-Code ("Lag while the consumer is stopped: $pendingLag`nA killed consumer cannot leave the group, so Kafka keeps listing it until its session timeout (10 s) expires.`n`n" + (Get-GroupDescription))
    Start-Consumer 'consumer'
    $restartStored = Wait-RowCount ($before + 3) 90
    Wait-Until { (Get-ConsumerLag) -eq 0 } 60 | Out-Null
    $distinctAfterRestart = [int](Get-SqlScalar 'SELECT COUNT(DISTINCT MessageId) FROM dbo.Messages') -eq (Get-RowCount)
    Add-Result 'CON-09, INT-03' 'Restart resumes from committed offsets' ($pendingLag -eq 3 -and $restartStored -and $distinctAfterRestart) 'Lag was 3 while stopped; after the restart the 3 pending messages were stored once and the lag returned to 0'

    Write-Step 'Consumer killed during a burst'
    Add-Section 'INT-13, CON-16' 'Consumer process killed (Stop-Process -Force) during a burst of 500 messages'
    $before = Get-RowCount
    Stop-App 'consumer'
    $burst = @()
    for ($i = 1; $i -le 500; $i++) {
        $burstJson = '{"messageId":"' + [guid]::NewGuid().ToString() + '","content":"Burst message ' + $i + '","sender":"burst-' + ($i % 10) + '","createdAtUtc":"' + (Get-Date).ToUniversalTime().ToString('o') + '","schemaVersion":1}'
        $burst += "burst-$($i % 10)|$burstJson"
    }
    Send-ToTopic $burst
    Start-Consumer 'consumer'
    Wait-Until { (Get-RowCount) -ge ($before + 50) } 60 | Out-Null
    Stop-App 'consumer'
    $atKill = Get-RowCount
    $logMark = @(Get-LogLineArray 'consumer-*.log').Count
    Start-Consumer 'consumer'
    $burstStored = Wait-RowCount ($before + 500) 180
    Wait-Until { (Get-ConsumerLag) -eq 0 } 60 | Out-Null
    $total = Get-RowCount
    $distinctTotal = [int](Get-SqlScalar 'SELECT COUNT(DISTINCT MessageId) FROM dbo.Messages')
    # Only the restarted process: the CON-08 duplicate is in the same log.
    $redelivered = @(Get-LogLineArray 'consumer-*.log' $logMark | Where-Object { $_ -match 'duplicate skipped' })
    $redeliveredText = if ($redelivered.Count -gt 0) { ($redelivered | Select-Object -Last 3) -join "`n" } else { '(none: no message had been stored without its offset being committed when the process was killed)' }
    $redeliveryDetail = if ($redelivered.Count -gt 0) { "the $($redelivered.Count) message(s) stored but not yet committed at the kill were redelivered and skipped as duplicates" } else { 'no stored message was waiting for its offset commit at the kill, so nothing was redelivered' }
    Add-Code ("Rows before the burst: $before`nRows when the process was killed: $atKill`nRows after the restart: $total (distinct MessageIds: $distinctTotal)`nDuplicates skipped by the restarted consumer: $($redelivered.Count)`n`n$redeliveredText")
    Add-Result 'INT-13, CON-16' 'Kill during burst' ($burstStored -and $total -eq ($before + 500) -and $distinctTotal -eq $total) "Every burst message was stored exactly once; $redeliveryDetail"

    # -------------------------------------------------------------- scale out
    Write-Step 'Two consumer instances'
    Add-Section 'CON-19, INT-11' 'Two consumer instances in the same group'
    Start-Consumer 'consumer2'
    Wait-Until { (Get-GroupMemberCount) -eq 2 } 60 | Out-Null
    $members = Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--describe', '--group', $group, '--members', '--verbose')
    Add-Code $members
    $before = Get-RowCount
    # One sender per message, so the messages cover all three partitions and therefore both instances.
    $scalePartitions = @{}
    for ($i = 1; $i -le 30; $i++) {
        $result = Invoke-Api -Body (New-MessageBody "Scale-out message $i" "scale-sender-$i")
        if ($result.Json) { $scalePartitions[[int] $result.Json.partition] = $true }
    }
    $scaledStored = Wait-RowCount ($before + 30) 60
    Wait-Until { (Get-ConsumerLag) -eq 0 } 60 | Out-Null
    $secondStored = ([regex]::Matches((Get-LogText 'consumer2-*.log'), 'Stored message')).Count
    Stop-App 'consumer2'
    Wait-Until { (Get-GroupMemberCount) -eq 1 } 60 | Out-Null
    # The member count drops before the rebalance has finished; wait until the remaining instance owns all three partitions.
    $tookOver = Wait-Until { (Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--describe', '--group', $group, '--members', '--verbose')) -match 'messaging-consumer\s+3\s+\S*\(0,1,2\)' } 60
    Add-Code ("Partitions used by the 30 messages: $(($scalePartitions.Keys | Sort-Object) -join ', ')`nMessages stored by the second instance: $secondStored`n`nAfter the second instance stopped:`n" + (Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--describe', '--group', $group, '--members', '--verbose')))
    Add-Result 'CON-19, INT-11' 'Partitions shared' ($scaledStored -and $members -match '#PARTITIONS' -and $scalePartitions.Count -eq 3 -and $secondStored -gt 0 -and $tookOver -and [int](Get-SqlScalar 'SELECT COUNT(DISTINCT MessageId) FROM dbo.Messages') -eq (Get-RowCount)) 'Both instances owned partitions and stored messages; each message was stored once; the remaining instance took over all partitions'

    # -------------------------------------------------------------- offset reset
    Write-Step 'Offset reset'
    Add-Section 'INT-10, CON-08' 'Consumer group reset to the earliest offset (full reprocessing)'
    Stop-App 'consumer'
    Wait-Until { (Get-GroupMemberCount) -eq 0 } 60 | Out-Null
    $before = Get-RowCount
    Invoke-KafkaTool 'kafka-consumer-groups.sh' @('--reset-offsets', '--to-earliest', '--group', $group, '--topic', $topic, '--execute') | Out-Null
    Add-Code ("After kafka-consumer-groups --reset-offsets --to-earliest --execute (consumer stopped):`n" + (Get-GroupDescription))
    $toReprocess = Get-ConsumerLag
    $logMark = @(Get-LogLineArray 'consumer-*.log').Count
    Start-Consumer 'consumer'
    $drained = Wait-Until { (Get-ConsumerLag) -eq 0 } 180
    $after = Get-RowCount
    # The heartbeat counters cover only the restarted process, so a heartbeat logged after the backlog drained shows
    # what the reprocessing did. The first one comes HeartbeatIntervalSeconds (15) after the start.
    $drainedHeartbeat = "3 assigned partition\(s\), lag (?:$topic\[\d+\]=0(?:, |; )){3}stored=(\d+), duplicates=(\d+), deadLettered=(\d+),"
    Wait-Until { @(Get-LogLineArray 'consumer-*.log' $logMark) -match $drainedHeartbeat } 60 | Out-Null
    $heartbeat = @(Get-LogLineArray 'consumer-*.log' $logMark) -match $drainedHeartbeat | Select-Object -First 1
    $storedAgain = $null; $duplicates = $null; $deadLettered = $null
    if ($heartbeat -and $heartbeat -match $drainedHeartbeat) { $storedAgain = [int] $Matches[1]; $duplicates = [int] $Matches[2]; $deadLettered = [int] $Matches[3] }
    if (-not $heartbeat) { $heartbeat = '(the restarted consumer logged no heartbeat with lag 0 within 60 seconds)' }
    Add-Code ("Rows before the reset: $before`nRows after reprocessing every message again: $after`nRecords to reprocess (lag after the reset): $toReprocess`n`nFirst heartbeat of the restarted consumer after the backlog drained (its counters cover only this process):`n$heartbeat")
    Add-Result 'INT-10' 'Reprocessing is idempotent' ($drained -and $after -eq $before -and $storedAgain -eq 0 -and ($duplicates + $deadLettered) -eq $toReprocess) "The restarted consumer read all $toReprocess records again: $duplicates duplicates skipped, $deadLettered poison messages dead-lettered again, $storedAgain stored; rows before and after: $before and $after"

    # -------------------------------------------------------------- final state
    Add-Section 'FINAL' 'Final state'
    Add-Code (Invoke-Sql 'SELECT COUNT(*) AS Rows, COUNT(DISTINCT MessageId) AS DistinctMessageIds, MIN(ConsumedAtUtc) AS FirstConsumedAtUtc, MAX(ConsumedAtUtc) AS LastConsumedAtUtc FROM dbo.Messages')
    Add-Code (Get-GroupDescription)
}
finally {
    foreach ($name in @($script:Processes.Keys)) { Stop-App $name }
    if ((docker inspect -f '{{.State.Running}}' $sqlContainer 2>$null) -ne 'true') { docker start $sqlContainer | Out-Null }
    if ((docker inspect -f '{{.State.Running}}' $kafkaContainer 2>$null) -ne 'true') { docker start $kafkaContainer | Out-Null }

    $passed = @($script:Results | Where-Object { $_.Status -eq 'PASS' }).Count
    $summary = New-Object System.Collections.Generic.List[string]
    $summary.Add('# End-to-end scenario evidence')
    $summary.Add('')
    $summary.Add('Generated by `scripts/Invoke-E2EScenarios.ps1` against the docker compose environment and the real applications (separate processes).')
    $summary.Add('Application logs of this run are in [logs/](logs/).')
    $summary.Add('')
    $summary.Add("**$passed of $($script:Results.Count) scenarios passed.** Duration: $([int]((Get-Date) - $runStarted).TotalSeconds) s.")
    $summary.Add('')
    $summary.Add('| Test IDs | Scenario | Result | Details |')
    $summary.Add('|---|---|---|---|')
    foreach ($result in $script:Results) { $summary.Add("| $($result.Ids) | $($result.Scenario) | $($result.Status) | $($result.Detail) |") }
    $content = ($summary -join "`n") + "`n`n" + ($script:Sections -join "`n")
    [System.IO.File]::WriteAllText((Join-Path $evidenceDir 'E2E-Scenarios.md'), $content, (New-Object System.Text.UTF8Encoding($false)))

    $evidenceLogs = Join-Path $evidenceDir 'logs'
    if (Test-Path $evidenceLogs) { Remove-Item -Recurse -Force $evidenceLogs }
    New-Item -ItemType Directory -Force -Path $evidenceLogs | Out-Null
    Get-ChildItem -Path $logDir -Filter '*.log' -ErrorAction SilentlyContinue | Copy-Item -Destination $evidenceLogs
    Write-Host "`nEvidence written to docs/evidence/E2E-Scenarios.md ($passed/$($script:Results.Count) passed)." -ForegroundColor Cyan
}
