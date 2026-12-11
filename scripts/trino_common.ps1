# Shared helpers for the Trino scripts (dot-source it).
# SQL is passed through a file in trino/queries (mounted at /queries in the container): Windows
# PowerShell 5.1 strips double quotes from native-command arguments, and Iceberg metadata tables
# need them ("orders$snapshots").
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
$QDIR = Join-Path (Split-Path $PSScriptRoot -Parent) "trino\queries"

function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }

function Invoke-TrinoFile([string]$Name, [string]$Format = "ALIGNED") {
    docker exec trino trino --output-format $Format --file "/queries/$Name" 2>&1 | ForEach-Object { "$_" }
}

function Invoke-Trino([string]$Sql, [string]$Format = "ALIGNED") {
    $tmp = Join-Path $QDIR "_adhoc.sql"
    [IO.File]::WriteAllText($tmp, $Sql.Trim().TrimEnd(';') + "`n;`n", (New-Object System.Text.UTF8Encoding $false))
    Invoke-TrinoFile "_adhoc.sql" $Format
}

# one value / one row, tab separated, no header
function Get-TrinoValue([string]$Sql) { (Invoke-Trino $Sql "TSV" | Select-Object -First 1) }
