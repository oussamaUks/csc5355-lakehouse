# Shared helpers for the Phase 4 (CDC) scripts - dot-sourced.
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new()
$envVars = @{}
Get-Content .env | Where-Object { $_ -match "^\s*([A-Z_]+)=([^#\s]*)" } | ForEach-Object { $envVars[$Matches[1]] = $Matches[2] }
$BOOT    = "kafka1:19092,kafka2:19092,kafka3:19092"
$CONNECT = "http://localhost:18083"
$CATALOG = "http://localhost:8181/v1"
$TABLES  = @("customers", "products", "orders", "order_items", "payments")
$SINK    = "iceberg-bronze-sink"
$SOURCE  = "pg-source"

function Step($t) { Write-Host "`n=== $t  [$(Get-Date -Format HH:mm:ss)]" -ForegroundColor Yellow }
function Test-Running($name) {
    $s = docker inspect -f "{{.State.Running}}" $name 2>&1
    return ($LASTEXITCODE -eq 0 -and "$s".Trim() -eq "true")
}
function Get-KafkaExec { foreach ($b in "kafka1", "kafka2", "kafka3") { if (Test-Running $b) { return $b } }; return $null }
function Get-PgPrimary {
    foreach ($n in "pg-primary", "pg-replica1", "pg-replica2") {
        if ((Test-Running $n) -and ((docker exec $n psql -U postgres -At -c "SELECT pg_is_in_recovery()" 2>$null) -eq "f")) { return $n }
    }
    return $null
}
# number of change events written to a CDC topic = sum of the end offsets of its partitions
function Get-TopicEvents($topic) {
    $k = Get-KafkaExec
    $lines = docker exec $k /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server $BOOT --topic $topic 2>$null
    [long](($lines | Where-Object { $_ -match ":\d+$" } | ForEach-Object { [long]($_ -split ":")[-1] } | Measure-Object -Sum).Sum)
}
# total-records / files / size of the current snapshot of an Iceberg table (from the REST catalog)
function Get-IcebergStats($ns, $table) {
    try {
        $t = Invoke-RestMethod "$CATALOG/namespaces/$ns/tables/$table" -TimeoutSec 10
        $m = $t.metadata
        $snap = $m.snapshots | Where-Object { $_.'snapshot-id' -eq $m.'current-snapshot-id' }
        if (-not $snap) { return [pscustomobject]@{ records = 0; files = 0; size = 0; snapshots = 0; committed = $null } }
        return [pscustomobject]@{
            records   = [long]$snap.summary.'total-records'
            files     = [long]$snap.summary.'total-data-files'
            size      = [long]$snap.summary.'total-files-size'
            snapshots = @($m.snapshots).Count
            committed = [DateTimeOffset]::FromUnixTimeMilliseconds([long]$snap.'timestamp-ms').LocalDateTime
        }
    } catch { return $null }
}
# total lag of the sink's consumer group on the CDC topics
function Get-SinkLag {
    $k = Get-KafkaExec
    $rows = docker exec $k /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server $BOOT --describe --group "connect-$SINK" 2>$null
    $lag = 0; $seen = $false
    foreach ($r in $rows) {
        $c = ($r -split "\s+") | Where-Object { $_ -ne "" }
        if ($c.Count -ge 6 -and $c[1] -like "atlasshop.shop.*" -and $c[5] -match "^\d+$") { $lag += [long]$c[5]; $seen = $true }
    }
    if ($seen) { return $lag } else { return $null }
}
