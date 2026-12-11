# Kafka Connect worker failover:
#  1. show which worker runs each task
#  2. crash connect2  -> after the rebalance delay (30 s) its tasks are re-assigned to connect1
#  3. data keeps flowing into Iceberg while connect2 is down
#  4. restart connect2 -> tasks are spread over both workers again
# Afterwards run  .\scripts\cdc_verify.ps1 -Pause  to prove that nothing was lost or duplicated in Iceberg.
# Usage:  .\scripts\connect_failover.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
function Tasks { & "$PSScriptRoot\connect_status.ps1" -Short }

Step "1. Tasks before the failure"
Tasks
$before = Get-IcebergStats "bronze" "orders"
"bronze.orders records: {0:N0}" -f $before.records

Step "2. Crashing worker connect2 (docker kill)"
docker kill connect2 | Out-Null
Write-Host "Waiting 45 s (heartbeat timeout + scheduled.rebalance.max.delay.ms = 30 s)..."
Start-Sleep -Seconds 45
Tasks

Step "3. Data still flowing while connect2 is down (waiting for the first commit after the rebalance)"
# after a rebalance the sink restarts its commit cycle: the next commit comes ~1 commit interval (60 s) later
$during = $before
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 6
    $during = Get-IcebergStats "bronze" "orders"
    if ($during.records -gt $before.records) { break }
}
"bronze.orders records: {0:N0} -> {1:N0}  (+{2:N0})  first commit after the failure at {3}" -f $before.records, $during.records, ($during.records - $before.records), $during.committed

Step "4. Restarting connect2 (tasks are re-balanced over both workers)"
docker start connect2 | Out-Null
Write-Host "Waiting 60 s for connect2 to rejoin the Connect cluster..."
Start-Sleep -Seconds 60
Tasks
Write-Host "`nNext: .\scripts\cdc_verify.ps1 -Pause   (no event lost or duplicated in Iceberg)" -ForegroundColor Green
