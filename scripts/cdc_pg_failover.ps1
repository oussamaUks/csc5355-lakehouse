# CDC through a PostgreSQL failover (works with ANY current primary).
#  1. find the primary P, a replica S that holds a SYNCED copy of debezium_slot (PG17 failover slot), the other replica O
#  2. synchronized_standby_slots on P: Debezium only receives changes the replicas already have
#     (otherwise Kafka could contain "phantom" changes that the new primary never received)
#  3. record the CDC event counts, then CRASH P while the generator and Debezium are running
#  4. promote S, re-point O to S
#  5. re-point Debezium to S: it resumes from its synced slot (no new snapshot), a marker INSERT reaches Kafka
# Afterwards:  .\scripts\pg_rejoin.ps1 -Node <old primary>   and   .\scripts\cdc_verify.ps1 -Pause
# Usage:  .\scripts\cdc_pg_failover.ps1
. "$PSScriptRoot\cdc_common.ps1"
$NODES = @("pg-primary", "pg-replica1", "pg-replica2")
function SlotFor($n) { switch ($n) { "pg-replica1" { "replica1_slot" } "pg-replica2" { "replica2_slot" } default { ($n -replace "-", "_") + "_slot" } } }
function Psql($node, $sql) { docker exec $node psql -U postgres -At -c $sql 2>$null }
function TotalEvents { ($TABLES | ForEach-Object { Get-TopicEvents "atlasshop.shop.$_" } | Measure-Object -Sum).Sum }
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Current roles and the synced Debezium slot"
$P = Get-PgPrimary
if (-not $P) { Write-Host "No primary found." -ForegroundColor Red; exit 1 }
$S = $null; $O = $null
foreach ($n in $NODES) {
    if ($n -eq $P -or -not (Test-Running $n)) { continue }
    $synced = Psql $n "SELECT synced FROM pg_replication_slots WHERE slot_name = 'debezium_slot'"
    "{0,-12} replica   debezium_slot copy synced = {1}" -f $n, $(if ($synced) { $synced } else { "none" })
    if (-not $S -and $synced -eq "t") { $S = $n } elseif (-not $O) { $O = $n }
}
if (-not $S) { Write-Host "No replica has a synced debezium_slot - is pg-source running with slot.failover=true?" -ForegroundColor Red; exit 1 }
"primary P = $P   ->   will promote S = $S   (other replica O = $O)"

Step "2. synchronized_standby_slots on $P (no phantom changes in Kafka)"
$phys = Psql $P "SELECT string_agg(slot_name, ',') FROM pg_replication_slots WHERE slot_type = 'physical' AND active"
Psql $P "ALTER SYSTEM SET synchronized_standby_slots = '$phys'" | Out-Null
Psql $P "SELECT pg_reload_conf()" | Out-Null
"synchronized_standby_slots = " + (Psql $P "SHOW synchronized_standby_slots")

Step "3. CDC running normally - recording the event counts"
& "$PSScriptRoot\connect_status.ps1" -Short
$before = TotalEvents
Start-Sleep -Seconds 10
$before2 = TotalEvents
"CDC events in Kafka: {0:N0} -> {1:N0} in 10 s (Debezium streaming)" -f $before, $before2

Step "4. CRASHING the primary $P (docker kill) while CDC is streaming"
$tKill = Get-Date
docker kill $P | Out-Null
"killed at $($tKill.ToString('HH:mm:ss'))"

Step "5. Promoting $S"
Psql $S "SELECT pg_promote(wait => true)"
"promoted at $((Get-Date).ToString('HH:mm:ss'))  (failover slot debezium_slot is now usable on $S)"
Psql $S "SELECT slot_name, slot_type, failover, synced FROM pg_replication_slots ORDER BY slot_type DESC, slot_name"

if ($O) {
    Step "6. Re-pointing $O to follow $S"
    $so = SlotFor $O
    Psql $S "SELECT pg_create_physical_replication_slot('$so') WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '$so')" | Out-Null
    Psql $O "ALTER SYSTEM SET primary_conninfo = 'host=$S port=5432 user=replicator password=$($envVars.REPLICATION_PASSWORD) dbname=$($envVars.POSTGRES_DB) application_name=$so'" | Out-Null
    Psql $O "ALTER SYSTEM SET primary_slot_name = '$so'" | Out-Null
    Psql $O "SELECT pg_reload_conf()" | Out-Null
    Start-Sleep -Seconds 8
    $st = Psql $O "SELECT status FROM pg_stat_wal_receiver"
    "$O wal receiver: $st"
    if ($st -ne "streaming") { Write-Host "  $O is not streaming yet - if it stays like this, run: .\scripts\pg_rejoin.ps1 -Node $O" -ForegroundColor Yellow }
}

Step "7. Re-pointing Debezium (pg-source) to the new primary $S"
$src = (Get-Content kafka-connect\connectors\pg-source.json -Raw) -replace "__PG_PRIMARY__", $S
Invoke-RestMethod -Method Put -Uri "$CONNECT/connectors/$SOURCE/config" -ContentType "application/json" -Body $src | Out-Null
Start-Sleep -Seconds 5
try { Invoke-RestMethod -Method Post -ContentType "application/json" -Uri "$CONNECT/connectors/$SOURCE/restart?includeTasks=true&onlyFailed=false" | Out-Null } catch {}
for ($i = 0; $i -lt 30; $i++) {
    Start-Sleep -Seconds 3
    $st = Invoke-RestMethod "$CONNECT/connectors/$SOURCE/status"
    if ($st.tasks[0].state -eq "RUNNING") { break }
}
"pg-source task: $($st.tasks[0].state) on $($st.tasks[0].worker_id)   database.hostname = $S"
# the catalog's first call after a Postgres failover can fail once (stale pooled connection): restart failed sink tasks
try { Invoke-RestMethod -Method Post -ContentType "application/json" -Uri "$CONNECT/connectors/$SINK/restart?includeTasks=true&onlyFailed=true" | Out-Null } catch {}

Step "8. Debezium resumed from its slot - no new snapshot"
Start-Sleep -Seconds 20
$after = TotalEvents
"CDC events: before crash {0:N0}  ->  now {1:N0}   (+{2:N0})" -f $before2, $after, ($after - $before2)
if (($after - $before2) -lt 100000) { Write-Host "OK: no re-snapshot (a new snapshot would add ~1.7M events) - streaming continued from the synced slot" -ForegroundColor Green }
else { Write-Host "Event count jumped - Debezium may have taken a new snapshot" -ForegroundColor Yellow }
Psql $S "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS not_yet_consumed FROM pg_replication_slots WHERE slot_type = 'logical'"

Step "9. Marker INSERT on the new primary must reach Kafka"
& "$PSScriptRoot\cdc_trace.ps1"

Step "10. Protecting the new primary too (synchronized_standby_slots on $S)"
$phys = Psql $S "SELECT string_agg(slot_name, ',') FROM pg_replication_slots WHERE slot_type = 'physical' AND active"
if ($phys) { Psql $S "ALTER SYSTEM SET synchronized_standby_slots = '$phys'" | Out-Null; Psql $S "SELECT pg_reload_conf()" | Out-Null }
"synchronized_standby_slots on $S = " + (Psql $S "SHOW synchronized_standby_slots")

Write-Host "`nNext:" -ForegroundColor Green
Write-Host "  .\scripts\pg_rejoin.ps1 -Node $P      (old primary comes back as a replica)" -ForegroundColor Green
Write-Host "  .\scripts\cdc_verify.ps1 -Pause      (exactly-once Kafka -> Iceberg after the failover)" -ForegroundColor Green
