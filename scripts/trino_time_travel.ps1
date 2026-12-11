# Iceberg time travel with Trino: every commit is a snapshot, any past snapshot can be queried.
#   Part A - Silver: the table as it was at its first snapshot vs now (FOR VERSION / FOR TIMESTAMP AS OF)
#   Part B - Gold: one snapshot per dbt run (CREATE OR REPLACE) -> the KPI as each run computed it
# Usage:  .\scripts\trino_time_travel.ps1
. "$PSScriptRoot\trino_common.ps1"
Write-Host "Host: $env:COMPUTERNAME   Date: $(Get-Date)" -ForegroundColor Cyan

Step "A1. Snapshot history of lake.silver.orders (one per Spark MERGE / compaction)"
Invoke-Trino @'
SELECT snapshot_id, committed_at, operation,
       element_at(summary, 'added-records')   AS added_records,
       element_at(summary, 'deleted-records') AS deleted_records,
       element_at(summary, 'total-records')   AS total_records
FROM lake.silver."orders$snapshots"
ORDER BY committed_at
'@

$first = Get-TrinoValue @'
SELECT snapshot_id, format_datetime(committed_at AT TIME ZONE 'UTC', 'yyyy-MM-dd HH:mm:ss')
FROM lake.silver."orders$snapshots" ORDER BY committed_at LIMIT 1
'@
$snap, $ts = "$first".Split("`t")
$tsPlus = ([datetime]::ParseExact($ts, "yyyy-MM-dd HH:mm:ss", [Globalization.CultureInfo]::InvariantCulture)).AddSeconds(1).ToString("yyyy-MM-dd HH:mm:ss")
"oldest snapshot still kept: $snap  committed at $ts UTC"

Step "A2. FOR VERSION AS OF: the table at that snapshot vs now"
Invoke-Trino @"
SELECT 'now' AS version, count(*) AS orders, sum(total_amount) AS amount,
       count_if(status = 'pending') AS pending, count_if(status = 'delivered') AS delivered
FROM lake.silver.orders
UNION ALL
SELECT 'snapshot $snap', count(*), sum(total_amount), count_if(status = 'pending'), count_if(status = 'delivered')
FROM lake.silver.orders FOR VERSION AS OF $snap
"@

Step "A3. Orders whose status changed since then (same table, two points in time)"
Invoke-Trino @"
SELECT now.order_id, past.status AS status_then, now.status AS status_now, now.order_ts
FROM lake.silver.orders now
JOIN lake.silver.orders FOR VERSION AS OF $snap past
  ON past.order_id = now.order_id AND past.order_ts = now.order_ts
WHERE past.status <> now.status
ORDER BY now.order_ts DESC
LIMIT 8
"@

Step "A4. FOR TIMESTAMP AS OF '$tsPlus UTC' (same snapshot, chosen by time)"
Invoke-Trino "SELECT count(*) AS orders_at_that_time FROM lake.silver.orders FOR TIMESTAMP AS OF TIMESTAMP '$tsPlus UTC'"

Step "B1. Gold: one snapshot per dbt run of agg_monthly_sales"
Invoke-Trino @'
SELECT snapshot_id, committed_at, operation, element_at(summary, 'total-records') AS months
FROM lake.gold."agg_monthly_sales$snapshots"
ORDER BY committed_at
'@

Step "B2. Revenue of the latest month as computed by each dbt run"
$snaps = Invoke-Trino @'
SELECT snapshot_id, format_datetime(committed_at AT TIME ZONE 'UTC', 'HH:mm:ss')
FROM lake.gold."agg_monthly_sales$snapshots" ORDER BY committed_at
'@ "TSV"
"{0,-22} {1,-10} {2,-12} {3,16} {4,10}" -f "snapshot", "run (UTC)", "month", "revenue", "orders"
foreach ($line in $snaps) {
    if ("$line" -notmatch "^\d+\t") { continue }
    $id, $at = "$line".Split("`t")
    $r = Get-TrinoValue "SELECT order_month, revenue, revenue_orders FROM lake.gold.agg_monthly_sales FOR VERSION AS OF $id ORDER BY order_month DESC LIMIT 1"
    $m, $rev, $n = "$r".Split("`t")
    "{0,-22} {1,-10} {2,-12} {3,16} {4,10}" -f $id, $at, $m, $rev, $n
}
Write-Host "`nEach dbt run replaced the table atomically, yet every earlier version is still queryable." -ForegroundColor Green
