"""Phase 5 - row counts and checksums of the Silver tables (compared with PostgreSQL by
scripts/silver_verify.ps1). Prints one machine-readable line per table: CHECK|table|rows|checksum"""
from lake_common import CATALOG, spark_session

# checksum column per table - the same expression is computed on PostgreSQL
CHECKS = {
    "customers": "sum(customer_id)",
    "products": "sum(stock)",
    "orders": "sum(total_amount)",
    "order_items": "sum(quantity)",
    "payments": "sum(amount)",
}
spark = spark_session("silver-check")
for t, expr in CHECKS.items():
    r = spark.sql(f"SELECT count(*) AS n, CAST(coalesce({expr}, 0) AS STRING) AS s FROM {CATALOG}.silver.{t}").first()
    print(f"CHECK|{t}|{r['n']}|{r['s']}", flush=True)
spark.stop()
