# Kafka cluster status: brokers, KRaft quorum, topics, under-replicated partitions.
# Usage:  .\scripts\kafka_status.ps1 [-Topic <name>]
param([string]$Topic = "")
$ErrorActionPreference = "Continue"
$BOOT = "kafka1:19092,kafka2:19092,kafka3:19092"

function Test-Running($name) {
    $s = docker inspect -f "{{.State.Running}}" $name 2>&1
    return ($LASTEXITCODE -eq 0 -and "$s".Trim() -eq "true")
}

Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$exec = $null
foreach ($b in "kafka1", "kafka2", "kafka3") {
    if (Test-Running $b) { "{0,-8} UP" -f $b; if (-not $exec) { $exec = $b } }
    else                 { "{0,-8} DOWN" -f $b }
}
if (-not $exec) { Write-Host "No broker is running!" -ForegroundColor Red; exit 1 }

Write-Host "`nKRaft controller quorum (metadata Raft group):" -ForegroundColor Cyan
docker exec $exec /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $BOOT describe --status 2>$null |
    Select-String "LeaderId|LeaderEpoch|HighWatermark|CurrentVoters"
docker exec $exec /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $BOOT describe --replication 2>$null

Write-Host "`nTopics:" -ForegroundColor Cyan
docker exec $exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOT --list 2>$null

Write-Host "`nUnder-replicated partitions (empty = healthy):" -ForegroundColor Cyan
docker exec $exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOT --describe --under-replicated-partitions 2>$null

if ($Topic) {
    Write-Host "`nTopic $Topic (partition -> leader, replicas, in-sync replicas):" -ForegroundColor Cyan
    docker exec $exec /opt/kafka/bin/kafka-topics.sh --bootstrap-server $BOOT --describe --topic $Topic 2>$null
}
