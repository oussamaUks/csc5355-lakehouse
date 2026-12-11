# Registers (or updates) the two connectors on the Kafka Connect cluster:
#   pg-source            Debezium PostgreSQL source  -> topics atlasshop.shop.<table>
#   iceberg-bronze-sink  Apache Iceberg sink         -> tables bronze.<table> (Parquet on MinIO)
# Safe to re-run (PUT /connectors/<name>/config creates or updates).
# Usage:  .\scripts\connect_register.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Waiting for the Kafka Connect REST API ($CONNECT)"
for ($i = 1; $i -le 40; $i++) {
    try { $info = Invoke-RestMethod "$CONNECT/" -TimeoutSec 5; "Kafka Connect $($info.version) is up"; break }
    catch { if ($i -eq 40) { Write-Host "Connect not reachable - check: docker logs connect1" -ForegroundColor Red; exit 1 }; Start-Sleep -Seconds 5 }
}

Step "2. Checking the installed plugins"
$plugins = Invoke-RestMethod "$CONNECT/connector-plugins"
$plugins | Where-Object { $_.class -match "PostgresConnector|IcebergSinkConnector" } | Format-Table class, type, version -AutoSize | Out-String | Write-Host
if (-not ($plugins | Where-Object { $_.class -eq "io.debezium.connector.postgresql.PostgresConnector" }) -or
    -not ($plugins | Where-Object { $_.class -eq "org.apache.iceberg.connect.IcebergSinkConnector" })) {
    Write-Host "A plugin is missing - rebuild the image: docker compose build connect1 connect2" -ForegroundColor Red; exit 1
}

Step "3. Creating the Iceberg control topic (1 partition, RF=3)"
$k = Get-KafkaExec
docker exec $k /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOT --create --if-not-exists `
    --topic iceberg-control --partitions 1 --replication-factor 3 --config min.insync.replicas=2 2>&1 | Out-Host

Step "4. Finding the current PostgreSQL primary"
$primary = Get-PgPrimary
if (-not $primary) { Write-Host "No PostgreSQL primary found!" -ForegroundColor Red; exit 1 }
"Debezium will read the change log of: $primary"

Step "5. Registering $SOURCE (Debezium PostgreSQL source)"
$src = (Get-Content kafka-connect\connectors\pg-source.json -Raw) -replace "__PG_PRIMARY__", $primary
$r = Invoke-RestMethod -Method Put -Uri "$CONNECT/connectors/$SOURCE/config" -ContentType "application/json" -Body $src
"registered: $($r.name)  ($($r.config.'connector.class'))"

Step "6. Registering $SINK (Apache Iceberg sink -> bronze.*)"
$snk = (Get-Content kafka-connect\connectors\iceberg-bronze-sink.json -Raw) `
    -replace "__MINIO_USER__", $envVars.MINIO_SINK_USER -replace "__MINIO_PASSWORD__", $envVars.MINIO_SINK_PASSWORD
$r = Invoke-RestMethod -Method Put -Uri "$CONNECT/connectors/$SINK/config" -ContentType "application/json" -Body $snk
"registered: $($r.name)  ($($r.config.'connector.class'))"

Step "7. Status after 20 s"
Start-Sleep -Seconds 20
& "$PSScriptRoot\connect_status.ps1" -Short
Write-Host "`nThe initial snapshot of all existing rows is now running (several minutes for ~1.7M rows)." -ForegroundColor Green
Write-Host "Follow it with:  .\scripts\connect_status.ps1   and in Kafka UI: http://localhost:8085" -ForegroundColor Green
