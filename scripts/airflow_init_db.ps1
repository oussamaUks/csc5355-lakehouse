# One-time: creates the Airflow metadata role + database on the CURRENT PostgreSQL primary
# (idempotent - safe to run again). Fresh clusters get it from postgres/init/08_airflow_db.sql.
# Usage:  .\scripts\airflow_init_db.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$pg = Get-PgPrimary
Step "Creating role/database 'airflow' on the primary $pg"
$sql = Join-Path (Split-Path $PSScriptRoot -Parent) "postgres\init\08_airflow_db.sql"
Get-Content $sql -Raw | docker exec -i $pg psql -U postgres -v ON_ERROR_STOP=1 2>&1 | ForEach-Object { "$_" }
docker exec $pg psql -U postgres -At -c "SELECT 'database ' || datname || ' owned by ' || pg_get_userbyid(datdba) FROM pg_database WHERE datname = 'airflow'"
Step "Replicated to the standbys (physical replication copies new databases too)"
foreach ($r in "pg-primary", "pg-replica1", "pg-replica2") {
    if ($r -ne $pg -and (Test-Running $r)) {
        $n = docker exec $r psql -U postgres -At -c "SELECT count(*) FROM pg_database WHERE datname = 'airflow'"
        "{0,-12} airflow database present: {1}" -f $r, ($(if ("$n".Trim() -eq "1") { "yes" } else { "NO" }))
    }
}
