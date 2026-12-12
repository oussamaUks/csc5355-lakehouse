# One-time: creates the read-only PostgreSQL role "monitor" (member of pg_monitor) on the CURRENT
# primary; it replicates to the standbys. Fresh clusters get it from postgres/init/09_monitoring_role.sql.
# Usage:  .\scripts\monitoring_init_db.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$pg = Get-PgPrimary
Step "Creating role 'monitor' (pg_monitor) on the primary $pg"
$sql = Join-Path (Split-Path $PSScriptRoot -Parent) "postgres\init\09_monitoring_role.sql"
Get-Content $sql -Raw | docker exec -i $pg psql -U postgres -v ON_ERROR_STOP=1 2>&1 | ForEach-Object { "$_" }
docker exec $pg psql -U postgres -At -c "SELECT 'role ' || r.rolname || ' member of ' || string_agg(m.rolname, ',') FROM pg_roles r JOIN pg_auth_members a ON a.member = r.oid JOIN pg_roles m ON m.oid = a.roleid WHERE r.rolname = 'monitor' GROUP BY r.rolname"
