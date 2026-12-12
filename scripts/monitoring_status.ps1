# Observability status: Prometheus scrape targets, key pipeline metrics, firing/pending alerts.
# Usage:  .\scripts\monitoring_status.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
Write-Host "Grafana http://localhost:3000 (admin)   Prometheus http://localhost:9090   exporter http://localhost:9500/metrics" -ForegroundColor DarkGray
$P = "http://localhost:9090/api/v1"

Step "Containers"
foreach ($c in "prometheus", "grafana", "lakehouse-exporter", "kafka-exporter") {
    $s = docker ps -a --filter "name=^$c$" --format "{{.Status}}"
    "{0,-19} {1}" -f $c, $(if ($s) { $s } else { "not created" })
}

Step "Prometheus scrape targets"
try {
    $t = Invoke-RestMethod "$P/targets?state=active" -TimeoutSec 10
    foreach ($x in $t.data.activeTargets) {
        $err = if ($x.lastError) { "  ($($x.lastError))" } else { "" }
        "{0,-16} {1,-24} {2,-5}{3}" -f $x.labels.job, $x.labels.instance, $x.health.ToUpper(), $err
    }
} catch { Write-Host "Prometheus not reachable on :9090" -ForegroundColor Red; exit 1 }

function Q($expr) {
    $r = Invoke-RestMethod "$P/query?query=$([uri]::EscapeDataString($expr))" -TimeoutSec 10
    return $r.data.result
}
Step "Key metrics (instant values)"
$checks = [ordered]@{
    "Kafka brokers"                 = "kafka_brokers"
    "Connectors RUNNING"            = "sum(lakehouse_connector_up)"
    "PostgreSQL nodes up"           = "sum(lakehouse_pg_up)"
    "PostgreSQL primaries"          = "sum(lakehouse_pg_is_primary)"
    "Max standby lag (bytes)"       = 'max(lakehouse_pg_replication_lag_bytes{client!="Debezium Streaming"})'
    "Debezium slot lag (bytes)"     = 'max(lakehouse_pg_slot_lag_bytes{type="logical"})'
    "Iceberg sink lag (events)"     = 'sum(kafka_consumergroup_lag{consumergroup="connect-iceberg-bronze-sink"})'
    "CDC events/s"                  = 'sum(rate(kafka_topic_partition_current_offset{topic=~"atlasshop.shop.*"}[2m]))'
    "MinIO drives online"           = "minio_cluster_drive_online_total"
    "Spark workers"                 = "lakehouse_spark_workers_alive"
    "Silver age (s)"                = "max(lakehouse_silver_freshness_seconds)"
    "Gold age (s)"                  = "lakehouse_gold_freshness_seconds"
    "Exporter sources up"           = "sum(lakehouse_source_up)"
}
foreach ($k in $checks.Keys) {
    $r = Q $checks[$k]
    $v = if ($r) { [math]::Round([double]$r[0].value[1], 1) } else { "n/a" }
    "{0,-28} {1}" -f $k, $v
}
foreach ($r in (Q "lakehouse_airflow_last_run_success")) {
    "{0,-28} {1}" -f "Airflow $($r.metric.dag_id)", $(if ($r.value[1] -eq "1") { "SUCCESS" } else { "FAILED" })
}

Step "Alerts (pending / firing)"
$a = (Invoke-RestMethod "$P/alerts" -TimeoutSec 10).data.alerts
if (-not $a) { Write-Host "no alert pending or firing" -ForegroundColor Green }
foreach ($x in $a) {
    $color = if ($x.state -eq "firing") { "Red" } else { "Yellow" }
    Write-Host ("{0,-8} {1,-28} {2}" -f $x.state.ToUpper(), $x.labels.alertname, $x.annotations.summary) -ForegroundColor $color
}
