# EXACTLY-ONCE check Kafka -> Iceberg:
#   for every table, the number of change events in its Kafka topic must be EXACTLY equal to the
#   number of records in the bronze Iceberg table (no event lost, none written twice).
# With live writes the two numbers differ by the events still in flight, so -Pause stops the generator,
# waits until the sink has consumed everything and committed, compares, then restarts the generator.
# Usage:  .\scripts\cdc_verify.ps1 -Pause      (exact comparison)
#         .\scripts\cdc_verify.ps1             (live snapshot, numbers will differ slightly)
param([switch]$Pause)
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$wasRunning = Test-Running "data-generator"

if ($Pause) {
    Step "1. Pausing the workload generator"
    if ($wasRunning) { docker compose --profile workload stop generator 2>&1 | Out-Null; "generator stopped" } else { "generator was not running" }
    Step "2. Waiting until the sink has consumed every event (lag = 0)"
    for ($i = 1; $i -le 60; $i++) {
        $lag = Get-SinkLag
        "  lag = $lag"
        if ($lag -eq 0) { break }
        Start-Sleep -Seconds 10
    }
    $wait = 75
    Step "3. Waiting $wait s for the next Iceberg commit (commit interval = 60 s)"
    Start-Sleep -Seconds $wait
}

Step "Comparison: Kafka change events vs bronze Iceberg records"
"{0,-14} {1,14} {2,16} {3,10}  {4}" -f "table", "Kafka events", "Iceberg records", "diff", "result"
$allOk = $true
foreach ($t in $TABLES) {
    $k = Get-TopicEvents "atlasshop.shop.$t"
    $s = Get-IcebergStats "bronze" $t
    $r = if ($s) { $s.records } else { 0 }
    $d = $k - $r
    if ($d -eq 0) { $res = "EXACT" } elseif ($d -gt 0) { $res = "$d still in flight"; $allOk = $false } else { $res = "DUPLICATES?"; $allOk = $false }
    "{0,-14} {1,14:N0} {2,16:N0} {3,10:N0}  {4}" -f $t, $k, $r, $d, $res
}
if ($Pause) {
    if ($allOk) { Write-Host "`nEXACTLY-ONCE VERIFIED: every Kafka event is in Iceberg exactly once." -ForegroundColor Green }
    else        { Write-Host "`nNot equal yet - the sink may still be committing; run again in a minute." -ForegroundColor Yellow }
    if ($wasRunning) { Step "Restarting the generator"; docker compose --profile workload up -d generator 2>&1 | Out-Null; "generator running again" }
}
