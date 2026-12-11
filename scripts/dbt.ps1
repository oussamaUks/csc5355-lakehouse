# Runs a dbt command in the dbt container (project = ./dbt, target = Trino, schema lake.gold).
# Usage:  .\scripts\dbt.ps1 debug          (checks the connection to Trino)
#         .\scripts\dbt.ps1 build          (runs every model + every test, in dependency order)
#         .\scripts\dbt.ps1 run --select agg_monthly_sales
#         .\scripts\dbt.ps1 docs generate
param([Parameter(ValueFromRemainingArguments = $true)]$DbtArgs)
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)   dbt $DbtArgs" -ForegroundColor Cyan
$t0 = Get-Date
$cmd = @("compose", "--profile", "tools", "run", "--rm", "dbt")
if ($DbtArgs) { $cmd += $DbtArgs }
& docker @cmd 2>&1 | ForEach-Object { "$_" }
$code = $LASTEXITCODE
$secs = [math]::Round(((Get-Date) - $t0).TotalSeconds, 1)
if ($code -eq 0) { Write-Host "`ndbt $DbtArgs finished OK in $secs s" -ForegroundColor Green }
else             { Write-Host "`ndbt $DbtArgs FAILED (exit code $code) after $secs s" -ForegroundColor Red }
