# Status of the CDC pipeline: Connect workers, connectors + tasks (which worker runs them),
# Debezium replication slot (incl. PG17 failover-slot sync to the replicas), CDC topics,
# sink lag and the bronze Iceberg tables.
# Usage:  .\scripts\connect_status.ps1 [-Short]
param([switch]$Short)
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Write-Host "`nKafka Connect workers:" -ForegroundColor Cyan
foreach ($w in @(@{n = "connect1"; p = 18083 }, @{n = "connect2"; p = 18084 })) {
    if (Test-Running $w.n) {
        try { $i = Invoke-RestMethod "http://localhost:$($w.p)/" -TimeoutSec 5; "{0,-9} UP   Kafka Connect {1}" -f $w.n, $i.version }
        catch { "{0,-9} STARTING" -f $w.n }
    } else { "{0,-9} DOWN" -f $w.n }
}

Write-Host "`nConnectors and tasks:" -ForegroundColor Cyan
try {
    $all = Invoke-RestMethod "$CONNECT/connectors?expand=status" -TimeoutSec 10
    foreach ($name in $all.PSObject.Properties.Name) {
        $st = $all.$name.status
        "{0,-20} {1,-8} on {2}" -f $name, $st.connector.state, $st.connector.worker_id
        foreach ($t in $st.tasks) {
            "    task {0}: {1,-8} on {2}" -f $t.id, $t.state, $t.worker_id
            if ($t.state -eq "FAILED") { Write-Host ("      " + ($t.trace -split "`n")[0]) -ForegroundColor Red }
        }
    }
} catch { Write-Host "Connect REST API not reachable on $CONNECT" -ForegroundColor Red }
if ($Short) { exit 0 }

Write-Host "`nDebezium logical replication slot:" -ForegroundColor Cyan
$primary = Get-PgPrimary
if ($primary) {
    "primary: $primary"
    docker exec $primary psql -U postgres -c "SELECT slot_name, plugin, active, failover, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS not_yet_consumed FROM pg_replication_slots WHERE slot_type = 'logical';"
    foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
        if ($n -ne $primary -and (Test-Running $n)) {
            $s = docker exec $n psql -U postgres -At -c "SELECT slot_name || ' synced=' || synced FROM pg_replication_slots WHERE slot_type = 'logical';" 2>$null
            if ($s) { "  copy on {0,-12}: {1}  (PG17 failover slot sync)" -f $n, ($s -join ", ") }
            else    { "  copy on {0,-12}: none yet" -f $n }
        }
    }
}

Write-Host "`nCDC topics (change events per table):" -ForegroundColor Cyan
foreach ($t in $TABLES) { "{0,-28} {1,10:N0} events" -f "atlasshop.shop.$t", (Get-TopicEvents "atlasshop.shop.$t") }
$lag = Get-SinkLag
if ($null -ne $lag) { "Iceberg sink consumer lag: {0:N0} events" -f $lag } else { "Iceberg sink consumer lag: n/a (sink not consuming yet)" }

Write-Host "`nBronze Iceberg tables (current snapshot):" -ForegroundColor Cyan
"{0,-20} {1,12} {2,7} {3,10} {4,6}  {5}" -f "table", "records", "files", "size MB", "snaps", "last commit"
foreach ($t in $TABLES) {
    $s = Get-IcebergStats "bronze" $t
    if ($s) { "{0,-20} {1,12:N0} {2,7} {3,10:N1} {4,6}  {5}" -f "bronze.$t", $s.records, $s.files, ($s.size / 1MB), $s.snapshots, $s.committed }
    else    { "{0,-20} (not created yet)" -f "bronze.$t" }
}
