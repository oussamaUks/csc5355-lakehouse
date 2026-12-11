# Shows the role of each PostgreSQL node and the replication state.
# Usage:  .\scripts\pg_status.ps1
$ErrorActionPreference = "Continue"   # a stopped node must not abort the report

function Test-Running($name) {
    $state = docker inspect -f "{{.State.Running}}" $name 2>&1
    return ($LASTEXITCODE -eq 0 -and "$state".Trim() -eq "true")
}

Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$primary = $null
foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
    if (-not (Test-Running $n)) {
        "{0,-12} {1,-22}" -f $n, "DOWN (container stopped)"
        continue
    }
    $inRecovery = docker exec $n psql -U postgres -d atlasshop -At -c "SELECT pg_is_in_recovery()"
    $orders     = docker exec $n psql -U postgres -d atlasshop -At -c "SELECT count(*) FROM shop.orders"
    if ($inRecovery -eq "f") { $role = "PRIMARY (read-write)"; if (-not $primary) { $primary = $n } }
    else                     { $role = "REPLICA (read-only)" }
    "{0,-12} {1,-22} orders={2}" -f $n, $role, $orders
}

if ($primary) {
    Write-Host "`nReplication seen from current primary ($primary):" -ForegroundColor Cyan
    docker exec $primary psql -U postgres -c "SELECT application_name, client_addr, state, sync_state, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)) AS replay_lag FROM pg_stat_replication;"
    docker exec $primary psql -U postgres -c "SELECT slot_name, slot_type, active FROM pg_replication_slots;"
} else {
    Write-Host "`nNo primary is running!" -ForegroundColor Red
}
