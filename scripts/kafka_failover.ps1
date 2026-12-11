# Kafka broker failover demo.
#  1. topic with 6 partitions, RF=3, min.insync.replicas=2
#  2. produce 1000 messages with acks=all
#  3. crash kafka2  -> leaders move, ISR shrinks to 2
#  4. produce 1000 more messages -> still accepted (2 in-sync replicas >= min ISR)
#  5. count = 2000 -> no message lost
#  6. restart kafka2 -> it catches up, ISR back to 3
#  -MinIsrDemo: also stop kafka3 -> only 1 in-sync replica -> acks=all writes are REJECTED
# Usage:  .\scripts\kafka_failover.ps1 [-MinIsrDemo]
param([switch]$MinIsrDemo)
$ErrorActionPreference = "Continue"
$BOOT  = "kafka1:19092,kafka2:19092,kafka3:19092"
$TOPIC = "failover-test"
$BIN   = "/opt/kafka/bin"
function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }
function Describe { docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --describe --topic $TOPIC 2>$null }
function Produce($from, $to) {
    docker exec kafka1 bash -c "seq $from $to | $BIN/kafka-console-producer.sh --bootstrap-server $BOOT --topic $TOPIC --producer-property acks=all --producer-property delivery.timeout.ms=20000 --producer-property request.timeout.ms=5000 --producer-property linger.ms=0" 2>&1 |
        Select-String -Pattern "ERROR|Exception" | Select-Object -First 3
}
function Count {
    $offsets = docker exec kafka1 $BIN/kafka-get-offsets.sh --bootstrap-server $BOOT --topic $TOPIC 2>$null
    ($offsets | Where-Object { $_ -match ":\d+$" } | ForEach-Object { [long]($_ -split ":")[-1] } | Measure-Object -Sum).Sum
}

Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "1. Creating topic $TOPIC (6 partitions, RF=3, min.insync.replicas=2)"
docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --delete --topic $TOPIC 2>$null | Out-Null
Start-Sleep -Seconds 3
docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --create --topic $TOPIC --partitions 6 --replication-factor 3 --config min.insync.replicas=2
Start-Sleep -Seconds 2
Describe

Step "2. Producing messages 1..1000 with acks=all"
Produce 1 1000
Write-Host "Messages in topic: $(Count)"

Step "3. Crashing broker kafka2 (docker kill)"
docker kill kafka2 | Out-Null
Start-Sleep -Seconds 12
Write-Host "Leaders moved away from broker 2, ISR shrank to 2 replicas:"
Describe

Step "4. Producing messages 1001..2000 while kafka2 is down"
Produce 1001 2000
Write-Host "Messages in topic: $(Count)   (expected 2000 -> no loss, writes still accepted)" -ForegroundColor Green

if ($MinIsrDemo) {
    Step "4b. Stopping kafka3 too -> only 1 in-sync replica (< min.insync.replicas=2)"
    docker stop kafka3 | Out-Null
    Start-Sleep -Seconds 12
    Write-Host "Trying to produce 2001..2010 with acks=all (expected: NOT_ENOUGH_REPLICAS, rejected):"
    Produce 2001 2010
    Write-Host "Messages in topic: $(Count)   (still 2000 -> Kafka chose consistency over availability)" -ForegroundColor Green
    docker start kafka3 | Out-Null
}

Step "5. Restarting kafka2 (it rejoins and catches up from the leaders)"
docker start kafka2 | Out-Null
Write-Host "Waiting 40 s for kafka2 to rejoin the ISR..."
Start-Sleep -Seconds 40
Describe
Write-Host "`nUnder-replicated partitions (empty = fully recovered):"
docker exec kafka1 $BIN/kafka-topics.sh --bootstrap-server $BOOT --describe --under-replicated-partitions 2>$null
Write-Host "Final message count: $(Count)" -ForegroundColor Green
