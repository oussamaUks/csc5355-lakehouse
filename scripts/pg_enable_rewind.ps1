# One-time setup on an EXISTING cluster: persist wal_log_hints + wal_keep_size on all 3 nodes
# (needed by pg_rewind), then restart the nodes. Data is kept.
# Usage:  .\scripts\pg_enable_rewind.ps1
$ErrorActionPreference = "Continue"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
    Write-Host "`n$n :" -ForegroundColor Yellow
    docker exec $n psql -U postgres -c "ALTER SYSTEM SET wal_log_hints = on;" -c "ALTER SYSTEM SET wal_keep_size = '1GB';" -c "ALTER SYSTEM SET wal_level = 'logical';"
}
Write-Host "`nRestarting the 3 nodes (wal_log_hints needs a restart)..." -ForegroundColor Yellow
docker restart pg-primary | Out-Null
Start-Sleep -Seconds 5
docker restart pg-replica1 pg-replica2 | Out-Null
Start-Sleep -Seconds 10
foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
    $h = docker exec $n psql -U postgres -At -c "SHOW wal_log_hints"
    $k = docker exec $n psql -U postgres -At -c "SHOW wal_keep_size"
    "{0,-12} wal_log_hints={1}  wal_keep_size={2}" -f $n, $h, $k
}
