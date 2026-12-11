# Failover demo: the primary "crashes", replica1 is promoted, replica2 follows it.
# Usage:  .\scripts\pg_failover.ps1
# Reset afterwards with:  docker compose --profile workload down -v
$ErrorActionPreference = "Stop"
function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }

Step "1. State before failover"
.\scripts\pg_status.ps1

Step "2. Simulating a crash of the primary (docker kill pg-primary)"
docker kill pg-primary | Out-Null

Step "3. Promoting pg-replica1 to primary"
docker exec pg-replica1 psql -U postgres -At -c "SELECT pg_promote(wait => true);"

Step "4. Creating a replication slot for replica2 on the new primary"
docker exec pg-replica1 psql -U postgres -At -c "SELECT pg_create_physical_replication_slot('replica2_slot') WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='replica2_slot');" | Out-Null

Step "5. Re-pointing pg-replica2 to follow pg-replica1"
docker exec pg-replica2 psql -U postgres -c "ALTER SYSTEM SET primary_conninfo = 'host=pg-replica1 port=5432 user=replicator password=replicator_pw dbname=atlasshop application_name=replica2_slot';"
docker exec pg-replica2 psql -U postgres -c "SELECT pg_reload_conf();" | Out-Null
Start-Sleep -Seconds 5

Step "6. Writing on the new primary"
docker exec pg-replica1 psql -U postgres -d atlasshop -c "INSERT INTO shop.customers (first_name,last_name,email,city,region) VALUES ('Failover','Test','failover.$(Get-Random)@test.ma','Ifrane','Fes-Meknes') RETURNING customer_id, created_at;"

Step "7. State after failover (generator reconnects by itself within a few seconds)"
.\scripts\pg_status.ps1

Write-Host "`nIMPORTANT: do NOT simply restart pg-primary - it would be a second primary (split brain)." -ForegroundColor Red
Write-Host "Re-join it as a replica with:  .\scripts\pg_rejoin.ps1" -ForegroundColor Green
