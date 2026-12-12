# Phase 9 - END-TO-END TEST of the whole platform, on the live system (the generator keeps running).
#
#   PostgreSQL --Debezium--> Kafka --Iceberg sink--> Bronze --Spark (Airflow)--> Silver --dbt (Airflow)--> Gold
#
# Round 1 (INSERT): one test customer, two orders (A paid with 2 items + 1 payment, B pending with 1 item),
#                   written in ONE transaction on the current primary.
# Round 2 (UPDATE + DELETE): order A -> 'delivered', customer renamed, order B DELETED (cascade -> its items).
#
# Each round measures when the change becomes visible in every layer, and checks the VALUES there:
#   Kafka (Debezium event) -> Bronze (change log) -> Silver (current state) -> Gold (facts + dimension).
# At the end: Gold time travel (the version before round 2 still shows A 'paid' and B), then clean-up.
#
# The test orders are dated 8 days ago: the generator only updates/cancels/deletes orders of the last
# 7 days, so it can never touch them and every expected value is deterministic.
#
# Usage:  .\scripts\e2e_test.ps1                  (triggers the Silver DAG as soon as Bronze has the data)
#         .\scripts\e2e_test.ps1 -WaitForSchedule (no manual trigger: waits for the 15-min schedule)
#         .\scripts\e2e_test.ps1 -KeepData        (do not delete the test rows at the end)
# Result: console summary + Markdown report in docs/e2e/  ; exit code 0 = all checks passed.
param([switch]$WaitForSchedule, [switch]$KeepData, [int]$LayerTimeoutMin = 20)
. "$PSScriptRoot\cdc_common.ps1"
. "$PSScriptRoot\trino_common.ps1"
$ROOT = Split-Path $PSScriptRoot -Parent
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan
$runStart = Get-Date
$stamp = $runStart.ToString("yyyyMMdd_HHmmss")
$marker = "e2e." + [guid]::NewGuid().ToString("N").Substring(0, 10) + "@e2e-test.ma"

# ------------------------------------------------------------------ helpers
$checks = New-Object System.Collections.ArrayList
$timings = New-Object System.Collections.ArrayList
function Check([string]$round, [string]$layer, [string]$what, [string]$expected, [string]$actual) {
    $ok = ("$expected".Trim() -eq "$actual".Trim())
    [void]$checks.Add([pscustomobject]@{ Round = $round; Layer = $layer; Check = $what; Expected = $expected; Actual = $actual; Ok = $ok })
    $tag = if ($ok) { "PASS" } else { "FAIL" }
    $col = if ($ok) { "Green" } else { "Red" }
    Write-Host ("  [{0}] {1,-7} {2,-44} expected={3}  actual={4}" -f $tag, $layer, $what, $expected, $actual) -ForegroundColor $col
}
function Timing([string]$round, [string]$hop, $t0, $t) {
    $s = if ($t) { [math]::Round(($t - $t0).TotalSeconds, 1) } else { $null }
    [void]$timings.Add([pscustomobject]@{ Round = $round; Hop = $hop; Seconds = $s })
    if ($null -ne $s) { Write-Host ("  {0,-34} +{1,7:N1} s   ({2:HH:mm:ss})" -f $hop, $s, $t) -ForegroundColor Cyan }
    else { Write-Host ("  {0,-34} TIMEOUT" -f $hop) -ForegroundColor Red }
}
function Invoke-Pg([string]$db, [string]$sql) {
    # SQL through stdin: PowerShell 5.1 mangles quotes in native-command arguments
    $sql | docker exec -i $script:primary psql -U postgres -d $db -v ON_ERROR_STOP=1 -q -At 2>&1 | ForEach-Object { "$_" }
}
# polls $Probe (scriptblock returning a string) until it equals $Want; returns the time it matched or $null
function Wait-Until([string]$label, [scriptblock]$Probe, [string]$Want, [int]$TimeoutSec, [int]$EverySec = 5) {
    $t = Get-Date; $last = ""
    while (((Get-Date) - $t).TotalSeconds -lt $TimeoutSec) {
        $v = "$(& $Probe)".Trim()
        if ($v -ne $last) { Write-Host ("    [{0:HH:mm:ss}] {1}: {2}" -f (Get-Date), $label, $v); $last = $v }
        if ($v -eq $Want) { return (Get-Date) }
        Start-Sleep -Seconds $EverySec
    }
    return $null
}
function Start-KafkaWatch {
    $k = Get-KafkaExec
    $j = Start-Job -ScriptBlock {
        param($k, $boot)
        docker exec $k /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server $boot `
            --topic atlasshop.shop.customers --timeout-ms 180000 2>$null
    } -ArgumentList $k, $BOOT
    Start-Sleep -Seconds 8          # let the consumer join before the write
    return $j
}
function Wait-KafkaMarker($job, [string]$needle, [int]$TimeoutSec = 90) {
    $t = Get-Date; $hit = $null
    while (-not $hit -and ((Get-Date) - $t).TotalSeconds -lt $TimeoutSec) {
        if ((Receive-Job $job -Keep) -match $needle) { $hit = Get-Date } else { Start-Sleep -Milliseconds 200 }
    }
    Stop-Job $job; Remove-Job $job -Force
    return $hit
}
function Get-LastRun([string]$dag, [switch]$Finished) {
    # latest run of a DAG, read from the Airflow metadata DB (it lives in the same PostgreSQL cluster)
    $where = if ($Finished) { "AND end_date IS NOT NULL ORDER BY end_date DESC" } else { "ORDER BY start_date DESC NULLS LAST" }
    Invoke-Pg "airflow" @"
SELECT run_id || '|' || run_type || '|' || state || '|' ||
       coalesce(to_char(start_date AT TIME ZONE 'UTC', 'HH24:MI:SS'), '-') || '|' ||
       coalesce(round(extract(epoch FROM end_date - start_date))::text, '-')
FROM dag_run WHERE dag_id = '$dag' $where LIMIT 1;
"@ | Select-Object -First 1
}
function Show-Run([string]$round, [string]$dag) {
    # the run that produced the data may still be finishing its last task (Gold: publish_kpis)
    for ($i = 0; $i -lt 24; $i++) {
        $cur = "$(Get-LastRun $dag)" -split "\|"
        if ($cur.Count -lt 3 -or $cur[2] -notin "running", "queued") { break }
        Start-Sleep -Seconds 5
    }
    $r = "$(Get-LastRun $dag -Finished)" -split "\|"
    if ($r.Count -ge 5) {
        Write-Host ("  Airflow {0}: run {1} ({2}) state={3} started {4} UTC, {5} s" -f $dag, $r[0], $r[1], $r[2], $r[3], $r[4])
        Check $round "Airflow" "$dag run state" "success" $r[2]
        [void]$timings.Add([pscustomobject]@{ Round = $round; Hop = "$dag duration ($($r[1]))"; Seconds = $r[4] })
    }
}
function Trigger-Silver([string]$round) {
    if ($WaitForSchedule) { "  -WaitForSchedule: waiting for the next */15 run of lakehouse_bronze_to_silver"; return }
    $rid = "e2e__{0}_{1}" -f $stamp, $round
    docker exec airflow airflow dags trigger lakehouse_bronze_to_silver -r $rid 2>&1 |
        Select-String -Pattern "e2e__|rror" | ForEach-Object { "  $_" }
    "  triggered lakehouse_bronze_to_silver  run_id=$rid  (Gold follows by itself: Silver asset -> silver_to_gold)"
}

# ------------------------------------------------------------------ 0. preflight
Step "0. Preflight - is the platform up?"
$need = "pg-primary", "pg-replica1", "pg-replica2", "kafka1", "kafka2", "kafka3", "minio1", "minio2", "minio3",
        "minio-lb", "iceberg-rest", "connect1", "connect2", "spark-master", "spark-worker1", "spark-worker2",
        "trino", "dbt-worker", "docker-proxy", "airflow"
$down = @($need | Where-Object { -not (Test-Running $_) })
# after a failover the primary may be a former replica: one node DOWN is tolerated, the primary is found below
if ($down.Count -gt 1 -or ($down.Count -eq 1 -and $down[0] -notlike "pg-*")) {
    Write-Host "containers not running: $($down -join ', ')" -ForegroundColor Red; exit 1
}
"containers: $($need.Count - $down.Count)/$($need.Count) running"
$script:primary = Get-PgPrimary
if (-not $primary) { Write-Host "no PostgreSQL primary found" -ForegroundColor Red; exit 1 }
"PostgreSQL primary: $primary"
foreach ($c in $SOURCE, $SINK) {
    $st = $null
    foreach ($port in 18083, 18084) {
        try { $st = Invoke-RestMethod "http://localhost:$port/connectors/$c/status" -TimeoutSec 5; break } catch {}
    }
    $tasks = if ($st) { @($st.tasks | Where-Object { $_.state -eq "RUNNING" }).Count } else { 0 }
    "connector {0,-20} {1}  tasks RUNNING {2}/{3}" -f $c, $st.connector.state, $tasks, @($st.tasks).Count
    if (-not $st -or $st.connector.state -ne "RUNNING") { Write-Host "connector $c is not RUNNING" -ForegroundColor Red; exit 1 }
}
try { $h = Invoke-RestMethod "http://localhost:8080/api/v2/monitor/health" -TimeoutSec 10; "airflow scheduler: $($h.scheduler.status)" }
catch { Write-Host "Airflow API not reachable" -ForegroundColor Red; exit 1 }
foreach ($d in "lakehouse_bronze_to_silver", "lakehouse_silver_to_gold") { docker exec airflow airflow dags unpause $d 2>$null | Out-Null }
"DAGs unpaused; generator: $(if (Test-Running 'data-generator') { 'RUNNING (test under live load)' } else { 'stopped' })"

# ================================================================== ROUND 1 - INSERT
Step "1. ROUND 1 - INSERT customer + 2 orders + 3 items + 1 payment (one transaction on $primary)"
$kjob = Start-KafkaWatch
$ins = @"
WITH p  AS (SELECT product_id, price FROM shop.products ORDER BY product_id LIMIT 2),
     c  AS (INSERT INTO shop.customers (first_name, last_name, email, city, region, segment)
            VALUES ('E2E', 'Test', '$marker', 'Ifrane', 'Fes-Meknes', 'regular') RETURNING customer_id),
     oa AS (INSERT INTO shop.orders (customer_id, order_ts, status, channel, total_amount)
            SELECT customer_id, date_trunc('second', now()) - interval '8 days', 'paid', 'web',
                   (SELECT sum(2 * price) FROM p) FROM c
            RETURNING order_id, order_ts, total_amount),
     ob AS (INSERT INTO shop.orders (customer_id, order_ts, status, channel, total_amount)
            SELECT customer_id, date_trunc('second', now()) - interval '8 days', 'pending', 'mobile',
                   (SELECT min(price) FROM p) FROM c
            RETURNING order_id, order_ts),
     ia AS (INSERT INTO shop.order_items (order_id, order_ts, product_id, quantity, unit_price)
            SELECT oa.order_id, oa.order_ts, p.product_id, 2, p.price FROM oa CROSS JOIN p RETURNING order_item_id),
     ib AS (INSERT INTO shop.order_items (order_id, order_ts, product_id, quantity, unit_price)
            SELECT ob.order_id, ob.order_ts, p.product_id, 1, p.price FROM ob CROSS JOIN p
            ORDER BY p.price, p.product_id LIMIT 1 RETURNING order_item_id),
     pa AS (INSERT INTO shop.payments (order_id, order_ts, method, amount, status)
            SELECT order_id, order_ts, 'card', total_amount, 'captured' FROM oa RETURNING payment_id)
SELECT (SELECT customer_id FROM c) || '|' || (SELECT order_id FROM oa) || '|' || (SELECT order_id FROM ob) || '|' ||
       (SELECT payment_id FROM pa) || '|' || (SELECT total_amount FROM oa) || '|' || (SELECT count(*) FROM ia) || '|' ||
       (SELECT count(*) FROM ib) || '|' ||
       (SELECT string_agg(order_item_id::text, ',' ORDER BY order_item_id) FROM ia) || '|' ||
       (SELECT order_item_id FROM ib);
"@
$out = Invoke-Pg "atlasshop" $ins
$t0 = Get-Date                                    # psql returned = transaction committed
$ids = "$($out | Where-Object { $_ -match '^\d+\|' } | Select-Object -First 1)" -split "\|"
if ($ids.Count -lt 9) { Write-Host "INSERT failed:`n$out" -ForegroundColor Red; Stop-Job $kjob; exit 1 }
$C = $ids[0]; $A = $ids[1]; $B = $ids[2]; $P = $ids[3]; $ITEMB = $ids[8]; $ITEMS = "$($ids[7]),$ITEMB"
# order_items events are counted by their primary key: with REPLICA IDENTITY DEFAULT a DELETE event carries
# only the key (order_item_id, order_ts), its order_id is not the real one (D75) $INV = [Globalization.CultureInfo]::InvariantCulture
$TOTAL = [decimal]::Parse($ids[4], $INV).ToString("F2", $INV)     # same format as Trino format('%.2f')
"committed at $($t0.ToString('HH:mm:ss.fff'))"
"customer_id=$C  ($marker)   order A=$A (paid, 2 items x2, total $TOTAL)   order B=$B (pending, 1 item)   payment=$P   items=$ITEMS"

Step "1a. Kafka - Debezium event of the new customer"
$tk = Wait-KafkaMarker $kjob ([regex]::Escape($marker))
Timing "R1" "PostgreSQL -> Kafka" $t0 $tk

Step "1b. Bronze - the 7 change events committed by the Iceberg sink (commit every 60 s)"
$bronze1 = {
    Get-TrinoValue @"
SELECT cast((SELECT count(*) FROM lake.bronze.customers   WHERE customer_id = $C) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.bronze.orders      WHERE order_id IN ($A, $B)) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.bronze.order_items WHERE order_item_id IN ($ITEMS)) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.bronze.payments    WHERE order_id = $A) AS varchar)
"@
}
$tb = Wait-Until "bronze events customers/orders/items/payments" $bronze1 "1 2 3 1" 240
Timing "R1" "PostgreSQL -> Bronze" $t0 $tb
Check "R1" "Bronze" "change events (cust/orders/items/payments)" "1 2 3 1" (& $bronze1)

Step "1c. Silver - Spark MERGE through Airflow"
Trigger-Silver "r1"
$silver1 = {
    Get-TrinoValue @"
SELECT cast((SELECT count(*) FROM lake.silver.customers   WHERE customer_id = $C) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.silver.orders      WHERE order_id IN ($A, $B)) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.silver.order_items WHERE order_id IN ($A, $B)) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.silver.payments    WHERE order_id = $A) AS varchar)
"@
}
$ts = Wait-Until "silver rows customers/orders/items/payments" $silver1 "1 2 3 1" ($LayerTimeoutMin * 60) 10
Timing "R1" "PostgreSQL -> Silver" $t0 $ts
Check "R1" "Silver" "rows (cust/orders/items/payments)" "1 2 3 1" (& $silver1)
Check "R1" "Silver" "order A status | total" "paid|$TOTAL" (Get-TrinoValue "SELECT status || '|' || format('%.2f', total_amount) FROM lake.silver.orders WHERE order_id = $A")
Check "R1" "Silver" "customer email" $marker (Get-TrinoValue "SELECT email FROM lake.silver.customers WHERE customer_id = $C")
Show-Run "R1" "lakehouse_bronze_to_silver"

Step "1d. Gold - dbt through Airflow (asset-triggered by the Silver update)"
$gold1 = { Get-TrinoValue "SELECT count(*) FROM lake.gold.fct_orders WHERE order_id IN ($A, $B)" }
$tg = Wait-Until "gold fct_orders rows" $gold1 "2" ($LayerTimeoutMin * 60) 10
Timing "R1" "PostgreSQL -> Gold (end to end)" $t0 $tg
Check "R1" "Gold" "fct_orders A status|items|units|total" "paid|2|4|$TOTAL" (Get-TrinoValue "SELECT status || '|' || cast(items AS varchar) || '|' || cast(units AS varchar) || '|' || format('%.2f', total_amount) FROM lake.gold.fct_orders WHERE order_id = $A")
Check "R1" "Gold" "fct_orders A payment method|status|revenue" "card|captured|true" (Get-TrinoValue "SELECT payment_method || '|' || payment_status || '|' || cast(is_revenue AS varchar) FROM lake.gold.fct_orders WHERE order_id = $A")
Check "R1" "Gold" "fct_orders B status|items|payment" "pending|1|none" (Get-TrinoValue "SELECT status || '|' || cast(items AS varchar) || '|' || coalesce(payment_method, 'none') FROM lake.gold.fct_orders WHERE order_id = $B")
Check "R1" "Gold" "dim_customers orders|revenue_orders|LTV" "2|1|$TOTAL" (Get-TrinoValue "SELECT cast(orders AS varchar) || '|' || cast(revenue_orders AS varchar) || '|' || format('%.2f', lifetime_value) FROM lake.gold.dim_customers WHERE customer_id = $C")
Show-Run "R1" "lakehouse_silver_to_gold"
# Gold version that contains round 1 (used for time travel at the end)
$goldSnap1 = Get-TrinoValue @"
SELECT cast(snapshot_id AS varchar) FROM lake.gold."fct_orders`$snapshots" ORDER BY committed_at DESC LIMIT 1
"@
"Gold fct_orders snapshot after round 1: $goldSnap1"

# ================================================================== ROUND 2 - UPDATE + DELETE
Step "2. ROUND 2 - UPDATE order A -> delivered, rename the customer, DELETE order B (cascade)"
$kjob = Start-KafkaWatch
$upd = @"
BEGIN;
UPDATE shop.orders    SET status = 'delivered'   WHERE order_id = $A;
UPDATE shop.customers SET last_name = 'Verified' WHERE customer_id = $C;
DELETE FROM shop.orders WHERE order_id = $B;
COMMIT;
SELECT 'ok';
"@
$out = Invoke-Pg "atlasshop" $upd
$t0 = Get-Date
if (-not ($out -contains "ok")) { Write-Host "round 2 failed:`n$out" -ForegroundColor Red; Stop-Job $kjob; exit 1 }
"committed at $($t0.ToString('HH:mm:ss.fff'))  (DELETE of B cascades to its order_items row)"

Step "2a. Kafka - Debezium update event of the customer"
$tk = Wait-KafkaMarker $kjob ([regex]::Escape($marker))      # the update event carries the full new row
Timing "R2" "PostgreSQL -> Kafka" $t0 $tk

Step "2b. Bronze - new events appended (the log keeps every version)"
$bronze2 = {
    Get-TrinoValue @"
SELECT cast((SELECT count(*) FROM lake.bronze.customers   WHERE customer_id = $C) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.bronze.orders      WHERE order_id IN ($A, $B)) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.bronze.order_items WHERE order_item_id IN ($ITEMS)) AS varchar)
"@
}
$tb = Wait-Until "bronze events customers/orders/items" $bronze2 "2 4 4" 240
Timing "R2" "PostgreSQL -> Bronze" $t0 $tb
Check "R2" "Bronze" "change events (cust/orders/items)" "2 4 4" (& $bronze2)
$hist = @"
SELECT cast(order_id AS varchar) || ': ' || array_join(array_agg(_cdc.op || '(' || coalesce(status, '-') || ')' ORDER BY _cdc."offset"), ' -> ')
FROM lake.bronze.orders WHERE order_id IN ($A, $B) GROUP BY order_id ORDER BY order_id
"@
$histRows = @(Invoke-Trino $hist "TSV")
"  Bronze history of the two orders (op(status) in Kafka-offset order):"
$histRows | ForEach-Object { "    $_" }
$histB = "$($histRows | Where-Object { "$_" -like "${B}:*" } | Select-Object -First 1)"
Check "R2" "Bronze" "order B history ends with a delete" "D" ((($histB -split " -> ")[-1]).Trim().Substring(0, 1).ToUpper())

$itemDel = Get-TrinoValue @"
SELECT array_join(array_agg(_cdc.op || '(order_id=' || coalesce(cast(order_id AS varchar), 'null') || ')' ORDER BY _cdc."offset"), ' -> ')
FROM lake.bronze.order_items WHERE order_item_id = $ITEMB
"@
"  Bronze history of B's item $ITEMB (a DELETE event carries only the primary key): $itemDel"
Check "R2" "Bronze" "item of B: insert then delete" "I D" ((($itemDel -split " -> ") | ForEach-Object { "$_".Trim().Substring(0, 1).ToUpper() }) -join " ")

Step "2c. Silver - update applied, delete applied"
Trigger-Silver "r2"
$silver2 = {
    Get-TrinoValue @"
SELECT coalesce((SELECT status FROM lake.silver.orders WHERE order_id = $A), 'missing') || ' ' ||
       cast((SELECT count(*) FROM lake.silver.orders      WHERE order_id = $B) AS varchar) || ' ' ||
       cast((SELECT count(*) FROM lake.silver.order_items WHERE order_id = $B) AS varchar) || ' ' ||
       coalesce((SELECT last_name FROM lake.silver.customers WHERE customer_id = $C), 'missing')
"@
}
$ts = Wait-Until "silver A status / B rows / B items / last_name" $silver2 "delivered 0 0 Verified" ($LayerTimeoutMin * 60) 10
Timing "R2" "PostgreSQL -> Silver" $t0 $ts
Check "R2" "Silver" "A status, B rows, B items, last_name" "delivered 0 0 Verified" (& $silver2)
Check "R2" "Silver" "order A items and payment untouched" "2 1" (Get-TrinoValue "SELECT cast((SELECT count(*) FROM lake.silver.order_items WHERE order_id = $A) AS varchar) || ' ' || cast((SELECT count(*) FROM lake.silver.payments WHERE order_id = $A) AS varchar)")
Show-Run "R2" "lakehouse_bronze_to_silver"

Step "2d. Gold - facts and dimension rebuilt"
$gold2 = { Get-TrinoValue "SELECT coalesce((SELECT status FROM lake.gold.fct_orders WHERE order_id = $A), 'missing') || ' ' || cast((SELECT count(*) FROM lake.gold.fct_orders WHERE order_id = $B) AS varchar)" }
$tg = Wait-Until "gold A status / B rows" $gold2 "delivered 0" ($LayerTimeoutMin * 60) 10
Timing "R2" "PostgreSQL -> Gold (end to end)" $t0 $tg
Check "R2" "Gold" "fct_orders A status, B rows" "delivered 0" (& $gold2)
Check "R2" "Gold" "dim_customers name|orders|revenue_orders|LTV" "E2E Verified|1|1|$TOTAL" (Get-TrinoValue "SELECT customer_name || '|' || cast(orders AS varchar) || '|' || cast(revenue_orders AS varchar) || '|' || format('%.2f', lifetime_value) FROM lake.gold.dim_customers WHERE customer_id = $C")
Show-Run "R2" "lakehouse_silver_to_gold"

# ================================================================== time travel + clean-up
Step "3. Gold time travel - the version written after round 1"
if ($goldSnap1 -match "^\d+$") {
    Check "R2" "Gold" "FOR VERSION AS OF round-1 snapshot: A | B rows" "paid|1" (Get-TrinoValue "SELECT (SELECT status FROM lake.gold.fct_orders FOR VERSION AS OF $goldSnap1 WHERE order_id = $A) || '|' || cast((SELECT count(*) FROM lake.gold.fct_orders FOR VERSION AS OF $goldSnap1 WHERE order_id = $B) AS varchar)")
} else { Write-Host "  round-1 snapshot id not captured: $goldSnap1" -ForegroundColor Yellow }

if (-not $KeepData) {
    Step "4. Clean-up - delete the test rows in PostgreSQL (the deletes flow to the lake on the next scheduled runs)"
    Invoke-Pg "atlasshop" "DELETE FROM shop.orders WHERE order_id = $A; SELECT 'order A deleted';" | ForEach-Object { "  $_" }
    $r = Invoke-Pg "atlasshop" "DELETE FROM shop.customers WHERE customer_id = $C; SELECT 'customer deleted';"
    if ("$r" -match "customer deleted") { "  customer deleted" } else { "  customer kept (referenced by another order): $r" }
}

# ================================================================== summary + report
$pass = @($checks | Where-Object { $_.Ok }).Count; $fail = $checks.Count - $pass
Step "SUMMARY"
"Latency (seconds after the PostgreSQL COMMIT):"
$timings | Format-Table -AutoSize | Out-String -Width 200 | ForEach-Object { $_.TrimEnd() }
$msg = "{0}/{1} checks passed" -f $pass, $checks.Count
if ($fail -eq 0) { Write-Host "`nEND-TO-END TEST PASSED: $msg - INSERT, UPDATE and DELETE reached Gold with the right values." -ForegroundColor Green }
else { Write-Host "`nEND-TO-END TEST FAILED: $msg" -ForegroundColor Red; $checks | Where-Object { -not $_.Ok } | Format-Table -AutoSize | Out-String -Width 200 }

$dir = Join-Path $ROOT "docs\e2e"; New-Item -ItemType Directory -Force -Path $dir | Out-Null
$md = New-Object System.Text.StringBuilder
[void]$md.AppendLine("# End-to-end test run $stamp")
[void]$md.AppendLine("")
[void]$md.AppendLine("Host ``$env:COMPUTERNAME``, started $($runStart.ToString('yyyy-MM-dd HH:mm:ss')), duration $([math]::Round(((Get-Date) - $runStart).TotalMinutes, 1)) min, primary ``$primary``, generator running: $(Test-Running 'data-generator'), Silver trigger: $(if ($WaitForSchedule) { 'schedule' } else { 'manual' }).")
[void]$md.AppendLine("Test rows: customer $C (``$marker``), order A $A, order B $B.")
[void]$md.AppendLine("")
[void]$md.AppendLine("**Result: $(if ($fail -eq 0) { 'PASSED' } else { 'FAILED' }) - $msg**")
[void]$md.AppendLine("")
[void]$md.AppendLine("## Latency (seconds after the PostgreSQL commit)")
[void]$md.AppendLine("")
[void]$md.AppendLine("| Round | Hop | Seconds |"); [void]$md.AppendLine("|---|---|---:|")
foreach ($t in $timings) { [void]$md.AppendLine("| $($t.Round) | $($t.Hop) | $(if ($null -ne $t.Seconds) { $t.Seconds } else { 'timeout' }) |") }
[void]$md.AppendLine("")
[void]$md.AppendLine("## Checks")
[void]$md.AppendLine("")
[void]$md.AppendLine("| Round | Layer | Check | Expected | Actual | |"); [void]$md.AppendLine("|---|---|---|---|---|---|")
foreach ($c in $checks) {
    $e = "$($c.Expected)" -replace '\|', '\|'; $v = "$($c.Actual)" -replace '\|', '\|'      # keep the table intact
    [void]$md.AppendLine("| $($c.Round) | $($c.Layer) | $($c.Check) | $e | $v | $(if ($c.Ok) { 'PASS' } else { 'FAIL' }) |")
}
[void]$md.AppendLine("")
[void]$md.AppendLine("## Bronze history of the test orders")
[void]$md.AppendLine("")
foreach ($h in $histRows) { [void]$md.AppendLine("- ``$h``") }
$file = Join-Path $dir "e2e_$stamp.md"
[IO.File]::WriteAllText($file, $md.ToString(), (New-Object System.Text.UTF8Encoding $false))
"`nReport written: docs\e2e\e2e_$stamp.md"
if ($fail -eq 0) { exit 0 } else { exit 1 }
