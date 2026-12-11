# END-TO-END correctness check PostgreSQL -> Kafka -> Iceberg bronze -> Spark -> Iceberg silver:
#   for every table, Silver must contain EXACTLY the rows that exist now in PostgreSQL
#   (same row count and same checksum), after inserts, updates and deletes.
# -Pause stops the generator, waits until the sink has consumed and committed everything,
# runs the Silver MERGE, compares, then restarts the generator.
# Usage:  .\scripts\silver_verify.ps1 -Pause
param([switch]$Pause, [switch]$SkipMerge)
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$wasRunning = Test-Running "data-generator"
$CHECKS = [ordered]@{
    customers   = "sum(customer_id)"
    products    = "sum(stock)"
    orders      = "sum(total_amount)"
    order_items = "sum(quantity)"
    payments    = "sum(amount)"
}

if ($Pause) {
    Step "1. Pausing the workload generator"
    if ($wasRunning) { docker compose --profile workload stop generator 2>&1 | Out-Null; "generator stopped" } else { "generator was not running" }
    Step "2. Waiting until the sink has consumed every event (lag = 0)"
    for ($i = 1; $i -le 60; $i++) { $lag = Get-SinkLag; "  lag = $lag"; if ($lag -eq 0) { break }; Start-Sleep -Seconds 10 }
    Step "3. Waiting 75 s for the next Iceberg commit (commit interval = 60 s)"
    Start-Sleep -Seconds 75
}
if (-not $SkipMerge) {
    Step "4. Bronze -> Silver MERGE (Spark)"
    & "$PSScriptRoot\spark_submit.ps1" silver_merge.py | Select-String -Pattern "^(table|customers|products|orders|order_items|payments) " | ForEach-Object { "  $_" }
}

Step "5. PostgreSQL (source of truth) vs Iceberg silver"
$pg = Get-PgPrimary
$silver = @{}
& "$PSScriptRoot\spark_submit.ps1" silver_check.py | Where-Object { "$_" -like "CHECK|*" } | ForEach-Object {
    $p = "$_".Split("|"); $silver[$p[1]] = @{ rows = [long]$p[2]; sum = $p[3] }
}
$inv = [Globalization.CultureInfo]::InvariantCulture
"{0,-12} {1,12} {2,12} {3,20} {4,20}  {5}" -f "table", "PG rows", "silver rows", "PG checksum", "silver checksum", "result"
$allOk = $true
foreach ($t in $CHECKS.Keys) {
    $r = (docker exec $pg psql -U postgres -d atlasshop -At -F "|" -c "SELECT count(*), coalesce($($CHECKS[$t]),0) FROM shop.$t") -split "\|"
    $pgRows = [long]$r[0]; $pgSum = [decimal]::Parse($r[1], $inv)
    $s = $silver[$t]
    if (-not $s) { $res = "MISSING"; $allOk = $false; $sRows = 0; $sSum = 0 }
    else {
        $sRows = $s.rows; $sSum = [decimal]::Parse($s.sum, $inv)
        if ($sRows -eq $pgRows -and $sSum -eq $pgSum) { $res = "IDENTICAL" } else { $res = "DIFFERENT"; $allOk = $false }
    }
    "{0,-12} {1,12:N0} {2,12:N0} {3,20} {4,20}  {5}" -f $t, $pgRows, $sRows, $pgSum.ToString($inv), $sSum.ToString($inv), $res
}
if ($allOk) { Write-Host "`nSILVER = POSTGRESQL: inserts, updates and deletes all applied exactly." -ForegroundColor Green }
else        { Write-Host "`nSilver differs from PostgreSQL (run with -Pause so no change is in flight)." -ForegroundColor Yellow }
if ($Pause -and $wasRunning) { Step "Restarting the generator"; docker compose --profile workload up -d generator 2>&1 | Out-Null; "generator running again" }
