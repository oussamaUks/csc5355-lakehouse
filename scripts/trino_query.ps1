# Runs SQL on Trino.
# Usage:  .\scripts\trino_query.ps1 -All                              (every analytics query of trino/queries)
#         .\scripts\trino_query.ps1 -File 01_monthly_revenue_growth.sql
#         .\scripts\trino_query.ps1 -Sql "SELECT count(*) FROM lake.gold.fct_orders"
param([string]$Sql, [string]$File, [switch]$All)
. "$PSScriptRoot\trino_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
if ($All) {
    foreach ($f in Get-ChildItem $QDIR -Filter "0*.sql" | Sort-Object Name) {
        $title = (Get-Content $f.FullName -TotalCount 1) -replace "^--\s*", ""
        Step "$($f.BaseName): $title"
        $t0 = Get-Date
        Invoke-TrinoFile $f.Name
        Write-Host ("  ({0:N1} s)" -f ((Get-Date) - $t0).TotalSeconds) -ForegroundColor DarkGray
    }
} elseif ($File) { Invoke-TrinoFile $File }
elseif ($Sql)    { Invoke-Trino $Sql }
else { Write-Host "Give -All, -File <name> or -Sql <query>" -ForegroundColor Yellow }
