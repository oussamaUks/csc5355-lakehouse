"""Shared table definitions and helpers for the Spark jobs (shipped with --py-files)."""
import datetime as dt
import time

from pyspark.sql import SparkSession

# Primary keys come from the PostgreSQL schema. The partitioned OLTP tables have a composite
# key (id, order_ts) because Postgres requires the partition key inside every unique key.
# "partition" = Iceberg partition transform of the Silver table (hidden partitioning).
TABLES = {
    "customers":   {"keys": ["customer_id"],             "partition": None},
    "products":    {"keys": ["product_id"],              "partition": None},
    "orders":      {"keys": ["order_id", "order_ts"],    "partition": "months(order_ts)"},
    "order_items": {"keys": ["order_item_id", "order_ts"], "partition": "months(order_ts)"},
    "payments":    {"keys": ["payment_id"],              "partition": "months(order_ts)"},
}

CATALOG = "lake"


def spark_session(app_name):
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def banner(text):
    print(f"\n=== {text}  [{dt.datetime.now():%H:%M:%S}]", flush=True)


def table_exists(spark, ident):
    try:
        spark.table(ident).schema
        return True
    except Exception:
        return False


def file_stats(spark, ident):
    """files / size / avg file size of the current snapshot, from the Iceberg 'files' metadata table."""
    r = spark.sql(f"""
        SELECT count_if(content = 0) AS files,
               coalesce(sum(CASE WHEN content = 0 THEN file_size_in_bytes END), 0) AS bytes,
               coalesce(sum(CASE WHEN content = 0 THEN record_count END), 0) AS records,
               count_if(content > 0) AS delete_files
        FROM {ident}.files""").first()
    snaps = spark.sql(f"SELECT count(*) AS n FROM {ident}.snapshots").first()["n"]
    avg = (r["bytes"] / r["files"]) if r["files"] else 0
    rows = spark.table(ident).count()   # live rows (data-file counts include rows hidden by delete files)
    return {"files": r["files"], "delete_files": r["delete_files"], "bytes": r["bytes"],
            "avg_kb": avg / 1024, "records": rows, "snapshots": snaps}


class Timer:
    def __enter__(self):
        self.t0 = time.time()
        return self

    def __exit__(self, *a):
        self.s = time.time() - self.t0
