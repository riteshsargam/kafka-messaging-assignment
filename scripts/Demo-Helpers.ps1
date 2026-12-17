<#
.SYNOPSIS
    Short commands for a live demonstration: send requests to the publisher API, show the topic, the consumer
    group and the rows in dbo.Messages, and reset the docker compose environment to an empty state.

.DESCRIPTION
    Load the script once per terminal with a leading dot and a space (dot-sourcing), so that the functions stay
    available in that terminal:

        Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force
        . .\scripts\Demo-Helpers.ps1

    The first line allows scripts for the current terminal only. Prerequisites: docker compose up -d and
    scripts/Initialize-LocalEnvironment.ps1 (.env holds the sa password used by the SQL commands).

    Send-Message      POST /api/messages; shows the status code, the duration, selected headers and the body
    Show-Health       GET /health
    Show-Rows         Row counts and the latest rows in dbo.Messages
    Show-Lag          Committed offset, log-end offset and lag per partition for the consumer group
    Show-Members      Consumer group members and the partitions assigned to each
    Show-Topic        Partitions, leader and replicas of the topic
    Send-Poison       Writes a raw record to the topic, bypassing the API's validation
    Show-DeadLetters  Records in the dead-letter topic, with the reason headers
    Reset-Offsets     Moves the consumer group back to the start of the topic (stop the consumer first)
    Reset-Demo        Deletes both topics and the consumer group and empties dbo.Messages; refuses to run while
                      the publisher or a consumer is running

.EXAMPLE
    . .\scripts\Demo-Helpers.ps1
    Reset-Demo
#>

if ($MyInvocation.InvocationName -ne '.') {
    Write-Warning 'Load this script with a leading dot and a space, otherwise its functions disappear when it ends: . .\scripts\Demo-Helpers.ps1'
    return
}

$DemoRepo = Split-Path -Parent $PSScriptRoot
$DemoApi = 'http://localhost:5100'
$DemoKafka = 'kafka-messaging-kafka'
$DemoSql = 'kafka-messaging-sqlserver'
$DemoDatabase = 'MessagesDb'
$DemoTopic = 'messages'
$DemoDeadLetterTopic = 'messages.dlt'
$DemoGroup = 'messages-consumer'
$ProgressPreference = 'SilentlyContinue'

# Native error-stream lines arrive as ErrorRecords under 2>&1; show them as plain text.
function ConvertTo-DemoText {
    process { if ($_ -is [System.Management.Automation.ErrorRecord]) { $_.Exception.Message } else { "$_" } }
}

function Invoke-Kafka { docker exec $DemoKafka @args 2>&1 | ConvertTo-DemoText }

function Get-DemoErrorResponse([System.Net.WebException] $Exception) {
    $reader = New-Object System.IO.StreamReader($Exception.Response.GetResponseStream())
    try { $reader.ReadToEnd() } finally { $reader.Dispose() }
}

function Send-Message {
    param(
        [string] $Content = 'Order 1234 has been placed',
        [string] $Sender = 'order-service',
        [hashtable] $Headers = @{},
        [string] $Body,
        [string] $ContentType = 'application/json'
    )
    if (-not $PSBoundParameters.ContainsKey('Body')) { $Body = @{ content = $Content; sender = $Sender } | ConvertTo-Json -Compress }
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $response = Invoke-WebRequest -UseBasicParsing -Method Post -Uri "$DemoApi/api/messages" -ContentType $ContentType -Headers $Headers -Body ([System.Text.Encoding]::UTF8.GetBytes($Body))
        $status = [int] $response.StatusCode; $responseHeaders = $response.Headers; $text = $response.Content
    }
    catch [System.Net.WebException] {
        if (-not $_.Exception.Response) { throw }
        $status = [int] $_.Exception.Response.StatusCode; $responseHeaders = $_.Exception.Response.Headers
        $text = Get-DemoErrorResponse $_.Exception
    }
    $shown = foreach ($name in 'X-Correlation-ID', 'Idempotent-Replayed', 'Retry-After') {
        if ($responseHeaders[$name]) { "${name}: $($responseHeaders[$name])" }
    }
    "HTTP $status in $($watch.ElapsedMilliseconds) ms   $($shown -join '   ')"
    $text
}

function Show-Health {
    try { $response = Invoke-WebRequest -UseBasicParsing "$DemoApi/health"; "HTTP $([int] $response.StatusCode)"; $response.Content }
    catch [System.Net.WebException] {
        if (-not $_.Exception.Response) { throw }
        "HTTP $([int] $_.Exception.Response.StatusCode)"; Get-DemoErrorResponse $_.Exception
    }
}

# Runs a query as sa. The password comes from .env and reaches sqlcmd through an environment variable, so it
# never appears on a command line.
function Invoke-Sql([string] $Query) {
    $envFile = Join-Path $DemoRepo '.env'
    if (-not (Test-Path -LiteralPath $envFile)) { throw ".env not found in $DemoRepo (run scripts/Initialize-LocalEnvironment.ps1)." }
    $line = Get-Content -LiteralPath $envFile | Where-Object { $_ -match '^\s*MSSQL_SA_PASSWORD=' } | Select-Object -First 1
    $env:SQLCMDPASSWORD = ($line -replace '^\s*MSSQL_SA_PASSWORD=', '').Trim()
    try {
        docker exec -e SQLCMDPASSWORD $DemoSql /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -d $DemoDatabase -W -s '|' -Q "SET NOCOUNT ON; $Query" 2>&1 | ConvertTo-DemoText
    }
    finally { Remove-Item Env:\SQLCMDPASSWORD -ErrorAction SilentlyContinue }
}

function Show-Table([string] $Query) {
    $lines = @(Invoke-Sql $Query | Where-Object { $_ -ne '' })
    if ($lines.Count -lt 2 -or $lines[1] -notmatch '^-') { return $lines }
    @($lines[0]) + @($lines | Select-Object -Skip 2) | ConvertFrom-Csv -Delimiter '|' | Format-Table -AutoSize
}

function Show-Rows([int] $Top = 5) {
    Show-Table 'SELECT COUNT(*) AS TotalRows, COUNT(DISTINCT MessageId) AS DistinctMessageIds FROM dbo.Messages'
    Show-Table "SELECT TOP ($Top) Id, MessageId, REPLACE(LEFT(Content, 30), '|', '/') AS Content, Sender, CorrelationId, KafkaPartition AS [Partition], KafkaOffset AS [Offset] FROM dbo.Messages ORDER BY Id DESC"
}

function Show-Lag { Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $DemoGroup }

function Show-Members { Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $DemoGroup --members --verbose }

function Show-Topic { Invoke-Kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $DemoTopic }

function Send-Poison([string] $Value = 'this is not json') {
    "poison-test|$Value" | docker exec -i $DemoKafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $DemoTopic --property parse.key=true --property 'key.separator=|' 2>&1 | ConvertTo-DemoText
}

# --timeout-ms ends the read with a TimeoutException that Kafka logs as an error; that is expected, so it is hidden.
function Show-DeadLetters {
    Invoke-Kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $DemoDeadLetterTopic --from-beginning --property print.headers=true --timeout-ms 5000 |
        Where-Object { $_ -notmatch 'terminating consumer process|^org\.apache\.kafka\.common\.errors\.TimeoutException' }
}

# The Kafka tool prints the reset table without line breaks, so the rows are rebuilt from its fields.
function Reset-Offsets {
    $output = @(Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group $DemoGroup --topic $DemoTopic --reset-offsets --to-earliest --execute)
    $fields = @(-split ($output -join ' '))
    if ($fields.Count -lt 8 -or $fields[0] -ne 'GROUP' -or $fields.Count % 4 -ne 0) { return $output }
    $rows = for ($i = 4; $i -lt $fields.Count; $i += 4) {
        [pscustomobject]@{ Group = $fields[$i]; Topic = $fields[$i + 1]; Partition = [int] $fields[$i + 2]; NewOffset = [long] $fields[$i + 3] }
    }
    $rows | Sort-Object Partition | Format-Table -AutoSize
}

function Get-DemoContainerProblem {
    foreach ($container in $DemoKafka, $DemoSql) {
        $state = "$(docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' $container 2>$null)".Trim()
        if ($state -ne 'running healthy') { "$container ($(if ($state) { $state } else { 'not found' }))" }
    }
}

function Reset-Demo {
    $problems = @(Get-DemoContainerProblem)
    if ($problems) { "Not reset: Kafka and SQL Server must be running and healthy (docker compose --profile ui up -d). Not ready: $($problems -join ', ')"; return }

    $running = @()
    try { Invoke-WebRequest -UseBasicParsing "$DemoApi/health" -TimeoutSec 3 | Out-Null; $running += 'the publisher' }
    catch [System.Net.WebException] { if ($_.Exception.Response) { $running += 'the publisher' } }
    $members = @(Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $DemoGroup --members)
    if ($members -match "^$([regex]::Escape($DemoGroup))\s") { $running += 'the consumer' }
    if ($running) { "Not reset: stop $($running -join ' and ') first (Ctrl+C). A consumer that was killed stays in the group for up to 45 s."; return }

    foreach ($topic in $DemoTopic, $DemoDeadLetterTopic) {
        Invoke-Kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic $topic
    }
    if (@(Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list) -contains $DemoGroup) {
        Invoke-Kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group $DemoGroup
    }
    Invoke-Sql 'TRUNCATE TABLE dbo.Messages'
    Start-Sleep -Seconds 3
    $left = @(Invoke-Kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list --exclude-internal | Where-Object { $_ })
    "Topics left: $(if ($left) { $left -join ', ' } else { 'none' })"
    Show-Rows
}

Write-Host 'Demo helpers loaded: Send-Message, Show-Health, Show-Rows, Show-Lag, Show-Members, Show-Topic, Send-Poison, Show-DeadLetters, Reset-Offsets, Reset-Demo' -ForegroundColor Green
