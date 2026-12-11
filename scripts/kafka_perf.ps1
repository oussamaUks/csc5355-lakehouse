# Kafka throughput benchmark (results go into the report).
# Compares acks=1 vs acks=all on a 6-partition, RF=3 topic, then measures consumer throughput.
# Usage:  .\scripts\kafka_perf.ps1 [-Records 200000]
param([int]$Records = 200000)
$ErrorActionPreference = "Continue"
$BOOT  = "kafka1:19092,kafka2:19092,kafka3:19092"
$TOPIC = "perf-test"
$BIN   = "/opt/kafka/bin"
New-Item -ItemType Directory -Force docs\logs | Out-Null
$log = "docs\logs\kafka_perf_$(Get-Date -Format yyyyMMdd_HHmm).txt"
function Log($t) { $t | Tee-Object -FilePath $log -Append }

Log "Host: $env:COMPUTERNAME   Date: $(Get-Date)   Records: $Records x 1 KB"
docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --delete --topic $TOPIC 2>$null | Out-Null
Start-Sleep -Seconds 3
docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --create --topic $TOPIC --partitions 6 --replication-factor 3 --config min.insync.replicas=2 | Out-Null

foreach ($acks in "1", "all") {
    Log "`n--- Producer, acks=$acks, lz4 compression, linger.ms=10 ---"
    $out = docker exec kafka1 $BIN/kafka-producer-perf-test.sh --topic $TOPIC --num-records $Records --record-size 1024 --throughput -1 `
        --producer-props bootstrap.servers=$BOOT acks=$acks compression.type=lz4 linger.ms=10 batch.size=65536 2>$null
    Log ($out | Select-Object -Last 1)
}

Log "`n--- Consumer (reads all $(2*$Records) records) ---"
$out = docker exec kafka1 $BIN/kafka-consumer-perf-test.sh --bootstrap-server $BOOT --topic $TOPIC --messages (2*$Records) --timeout 60000 2>$null
Log ($out -join "`n")

docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --delete --topic $TOPIC 2>$null | Out-Null
Write-Host "`nSaved to $log  (perf-test topic deleted to free disk space)" -ForegroundColor Green
