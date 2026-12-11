# End-to-end latency of one change: INSERT in PostgreSQL -> event in Kafka -> committed in Iceberg.
#  1. a Kafka consumer is started on atlasshop.shop.customers (background job)
#  2. one marker customer is inserted on the current primary (time T0)
#  3. T1 = when the marker event is seen in Kafka          -> CDC latency (Debezium)
#  4. T2 = next Iceberg commit of bronze.customers after T0 -> lakehouse latency (bounded by the commit interval)
# Usage:  .\scripts\cdc_trace.ps1
. "$PSScriptRoot\cdc_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$primary = Get-PgPrimary
$k = Get-KafkaExec
$marker = "trace." + [guid]::NewGuid().ToString("N").Substring(0, 12) + "@cdc-test.ma"

Step "1. Starting a Kafka consumer on atlasshop.shop.customers"
$job = Start-Job -ScriptBlock {
    param($k, $boot)
    docker exec $k /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $boot `
        --topic atlasshop.shop.customers --timeout-ms 90000 2>$null
} -ArgumentList $k, $BOOT
Start-Sleep -Seconds 8
$before = Get-IcebergStats "bronze" "customers"
"bronze.customers last commit before the test: $($before.committed)"

Step "2. INSERT on $primary"
$t0 = Get-Date
docker exec $primary psql -U postgres -d atlasshop -c "INSERT INTO shop.customers (first_name, last_name, email, city, region) VALUES ('Trace', 'Event', '$marker', 'Ifrane', 'Fes-Meknes') RETURNING customer_id, created_at;"
"T0 = $($t0.ToString('HH:mm:ss.fff'))   marker = $marker"

Step "3. Waiting for the event in Kafka"
$t1 = $null
for ($i = 0; $i -lt 300 -and -not $t1; $i++) {
    if ((Receive-Job $job -Keep) -match [regex]::Escape($marker)) { $t1 = Get-Date } else { Start-Sleep -Milliseconds 200 }
}
Stop-Job $job; Remove-Job $job -Force
if ($t1) { "T1 = $($t1.ToString('HH:mm:ss.fff'))   PostgreSQL -> Kafka: {0:N2} s" -f ($t1 - $t0).TotalSeconds }
else     { Write-Host "event not seen in Kafka within 60 s - is pg-source RUNNING?" -ForegroundColor Red }

Step "4. Waiting for the next Iceberg commit of bronze.customers"
$t2 = $null
for ($i = 0; $i -lt 50 -and -not $t2; $i++) {
    $s = Get-IcebergStats "bronze" "customers"
    if ($s -and $s.committed -gt $t0) { $t2 = $s.committed } else { Start-Sleep -Seconds 3 }
}
if ($t2) {
    "T2 = $($t2.ToString('HH:mm:ss.fff'))   PostgreSQL -> Iceberg: {0:N1} s   (commit interval 60 s)" -f ($t2 - $t0).TotalSeconds
    $cdcLat = if ($t1) { "{0:N2}" -f ($t1 - $t0).TotalSeconds } else { "n/a" }
    Write-Host ("`nSummary: CDC latency {0} s, end-to-end lakehouse latency {1:N1} s" -f $cdcLat, ($t2 - $t0).TotalSeconds) -ForegroundColor Green
} else { Write-Host "no Iceberg commit within 150 s - check the sink status" -ForegroundColor Red }
