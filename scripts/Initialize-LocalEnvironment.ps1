<#
.SYNOPSIS
    Prepares the local environment without writing secrets to tracked files.

.DESCRIPTION
    1. Creates .env (git-ignored) with random passwords, unless it already exists.
    2. Stores the consumer's connection string (least-privilege 'messaging_app' login) in .NET user secrets.
    Afterwards run: docker compose up -d

.PARAMETER Force
    Regenerate .env even if it exists. Run "docker compose down -v" first: the SQL Server volume keeps the old sa password.

.EXAMPLE
    ./scripts/Initialize-LocalEnvironment.ps1
#>
[CmdletBinding()]
param(
    [switch] $Force
)

$ErrorActionPreference = 'Stop'
$repoRoot = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $repoRoot '.env'

function New-StrongPassword {
    param([int] $Length = 24)

    # Characters that are safe in .env files, shells, SQL literals and connection strings.
    $sets = @('ABCDEFGHJKLMNPQRSTUVWXYZ', 'abcdefghijkmnopqrstuvwxyz', '23456789', '-_.@+')
    $all = -join $sets
    $bytes = New-Object byte[] $Length
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }

    $chars = New-Object char[] $Length
    for ($i = 0; $i -lt $Length; $i++) { $chars[$i] = $all[$bytes[$i] % $all.Length] }
    # Guarantee one character of each category (SQL Server password policy).
    for ($i = 0; $i -lt $sets.Count; $i++) { $chars[$i] = $sets[$i][$bytes[$i] % $sets[$i].Length] }
    return -join $chars
}

if ((Test-Path -LiteralPath $envFile) -and -not $Force) {
    Write-Host ".env already exists; keeping it (use -Force to regenerate)."
}
else {
    $lines = @(
        "MSSQL_SA_PASSWORD=$(New-StrongPassword)",
        "MESSAGING_APP_DB_PASSWORD=$(New-StrongPassword)",
        'KAFKA_HOST_PORT=29092',
        'MSSQL_HOST_PORT=14333',
        'KAFKA_UI_PORT=8088',
        'KAFKA_IMAGE_TAG=3.9.0'
    )
    # UTF-8 without BOM: docker compose would otherwise read the BOM as part of the first variable name.
    [System.IO.File]::WriteAllText($envFile, (($lines -join "`n") + "`n"), (New-Object System.Text.UTF8Encoding($false)))
    Write-Host "Created .env with random passwords."
}

$settings = @{}
foreach ($line in Get-Content -LiteralPath $envFile) {
    if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') { $settings[$Matches[1]] = $Matches[2].Trim() }
}

$sqlPort = if ($settings['MSSQL_HOST_PORT']) { $settings['MSSQL_HOST_PORT'] } else { '14333' }
$appPassword = $settings['MESSAGING_APP_DB_PASSWORD']
if ([string]::IsNullOrWhiteSpace($appPassword) -or $appPassword.StartsWith('<')) {
    throw "MESSAGING_APP_DB_PASSWORD is not set in .env."
}

$connectionString = "Server=localhost,$sqlPort;Database=MessagesDb;User Id=messaging_app;Password=$appPassword;Encrypt=True;TrustServerCertificate=True;Connect Timeout=5"
$workerProject = Join-Path $repoRoot 'src/Messaging.Consumer.Worker'
dotnet user-secrets set 'ConnectionStrings:MessagesDb' $connectionString --project $workerProject | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'dotnet user-secrets failed.' }

Write-Host "Stored ConnectionStrings:MessagesDb in the user secrets of Messaging.Consumer.Worker."
Write-Host "Next: docker compose up -d"
