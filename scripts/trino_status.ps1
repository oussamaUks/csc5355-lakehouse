# Trino cluster + what it sees in the lakehouse (catalog lake = Iceberg REST catalog).
# Usage:  .\scripts\trino_status.ps1
. "$PSScriptRoot\trino_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
Write-Host "Trino UI: http://localhost:8088 (any user name)" -ForegroundColor DarkGray
Step "Trino nodes"
Invoke-Trino "SELECT node_id, node_version, coordinator, state FROM system.runtime.nodes"
Step "Schemas of catalog lake (= Iceberg namespaces)"
Invoke-Trino "SHOW SCHEMAS FROM lake"
Step "Tables and row counts"
$rows = @()
foreach ($s in "bronze", "silver", "gold") {
    foreach ($t in (Invoke-Trino "SHOW TABLES FROM lake.$s" "TSV")) {
        if (-not $t -or $t -match "^Query|ERROR") { continue }
        $n = Get-TrinoValue "SELECT count(*) FROM lake.$s.$t"
        $rows += [pscustomobject]@{ schema = $s; table = $t; rows = ([long]$n).ToString("N0") }
    }
}
$rows | Format-Table -AutoSize
