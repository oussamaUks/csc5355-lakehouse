"""Phase 5 - Bronze (append-only CDC change log) -> Silver (current state of every table).

For each table:
  1. read only the NEW bronze snapshots since the last run (Iceberg incremental read between
     snapshot ids; the checkpoint lives in the Iceberg table silver.etl_checkpoints).
     First run, or checkpoint snapshot expired -> read the whole bronze table.
  2. clean: flatten _cdc, cast Debezium ISO-8601 timestamp strings to TIMESTAMP.
  3. deduplicate: keep the LAST event per primary key. Order = Kafka offset (_cdc.offset):
     Debezium keys every event by the primary key, so all events of one row go to the same
     partition and their offsets follow the commit order of PostgreSQL.
     This also removes duplicates of an at-least-once source (D37).
  4. MERGE INTO silver: delete rows whose last event is a delete, update rows only if the event is
     NEWER than the stored one, insert new keys. Conditions on the offset make the MERGE
     idempotent: re-running the same batch after a crash changes nothing (D40).
  5. append a row to silver.etl_checkpoints (bronze snapshot processed, counts, duration).
Run:  .\\scripts\\spark_submit.ps1 silver_merge.py            (incremental)
      .\\scripts\\spark_submit.ps1 silver_merge.py --full     (re-read all of bronze, same result)
"""
import datetime as dt
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType

from lake_common import CATALOG, TABLES, Timer, banner, file_stats, spark_session, table_exists

FULL = "--full" in sys.argv
CKPT = f"{CATALOG}.silver.etl_checkpoints"
META = ["_op", "_cdc_offset", "_cdc_ts"]

spark = spark_session("silver-merge")
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CKPT} (
        table_name STRING, bronze_snapshot_id BIGINT, mode STRING,
        events_read BIGINT, keys_changed BIGINT, deletes BIGINT,
        silver_rows BIGINT, duration_s DOUBLE, run_ts TIMESTAMP)
    USING iceberg""")


def last_checkpoint(table):
    r = spark.sql(f"""SELECT bronze_snapshot_id FROM {CKPT} WHERE table_name = '{table}'
                      ORDER BY run_ts DESC LIMIT 1""").collect()
    return r[0][0] if r else None


def current_snapshot(ident):
    r = spark.sql(f"SELECT snapshot_id FROM {ident}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    return r[0][0] if r else None


def clean(df):
    """flatten the CDC metadata and fix types coming from Debezium JSON."""
    out = df.select(
        *[F.col(c) for c in df.columns if c != "_cdc"],
        F.upper(F.substring(F.col("_cdc.op"), 1, 1)).alias("_op"),   # I / U / D
        F.col("_cdc.offset").cast("bigint").alias("_cdc_offset"),
        F.col("_cdc.ts").cast("timestamp").alias("_cdc_ts"),
    )
    for f in out.schema.fields:
        if f.name.endswith(("_at", "_ts")) and f.name not in META:
            if isinstance(f.dataType, StringType):      # io.debezium.time.ZonedTimestamp (ISO-8601)
                out = out.withColumn(f.name, F.to_timestamp(F.col(f.name)))
            elif isinstance(f.dataType, LongType):      # MicroTimestamp (micros since epoch)
                out = out.withColumn(f.name, F.timestamp_micros(F.col(f.name)))
    return out


def read_bronze(ident, start, end):
    """returns (events DataFrame cached, count, mode).
    start given -> incremental read of the appends in (start, end] (only the new files are scanned);
    start None, or the range cannot be read (checkpoint snapshot expired) -> whole table at snapshot end."""
    if start is not None:
        try:
            df = clean(spark.read.format("iceberg").option("start-snapshot-id", start)
                       .option("end-snapshot-id", end).load(ident)).cache()
            return df, df.count(), "INCREMENTAL"
        except Exception as e:
            print(f"  incremental read impossible ({str(e).splitlines()[0][:120]}) -> FULL read")
    df = clean(spark.read.format("iceberg").option("snapshot-id", end).load(ident)).cache()
    return df, df.count(), "FULL"


def latest_per_key(df, keys):
    w = Window.partitionBy(*keys).orderBy(F.col("_cdc_offset").desc_nulls_last(), F.col("_cdc_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


summary = []
for table, cfg in TABLES.items():
    keys = cfg["keys"]
    bronze, silver = f"{CATALOG}.bronze.{table}", f"{CATALOG}.silver.{table}"
    banner(f"{table}: bronze -> silver")
    with Timer() as tm:
        end = current_snapshot(bronze)
        start = None if (FULL or not table_exists(spark, silver)) else last_checkpoint(table)
        if end is None or (start is not None and start == end):
            print("  no new bronze snapshot since the last run - nothing to do")
            summary.append((table, "SKIP", 0, 0, 0, None, 0.0))
            continue
        events, n_events, mode = read_bronze(bronze, start, end)
        batch = latest_per_key(events, keys).cache()
        n_keys = batch.count()
        n_del = batch.filter("_op = 'D'").count()
        cols = [c for c in batch.columns if c not in ("_op",)]

        if not table_exists(spark, silver):
            # first run: create the Silver table (Iceberg v2, partitioned, merge-on-read)
            w = (batch.filter("_op <> 'D'").drop("_op")
                 .withColumn("_silver_updated_at", F.current_timestamp())
                 .writeTo(silver).using("iceberg")
                 .tableProperty("format-version", "2")
                 .tableProperty("write.format.default", "parquet")
                 .tableProperty("write.parquet.compression-codec", "zstd")
                 .tableProperty("write.target-file-size-bytes", str(128 * 1024 * 1024))
                 .tableProperty("write.distribution-mode", "hash")
                 .tableProperty("write.update.mode", "merge-on-read")
                 .tableProperty("write.delete.mode", "merge-on-read")
                 .tableProperty("write.merge.mode", "merge-on-read"))
            if cfg["partition"]:
                col = cfg["partition"][len("months("):-1]
                w = w.partitionedBy(F.months(F.col(col)))
            w.create()
            print(f"  created {silver}" + (f" PARTITIONED BY {cfg['partition']}" if cfg["partition"] else ""))
        else:
            batch.createOrReplaceTempView("batch")
            on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            upd = ", ".join(f"t.{c} = s.{c}" for c in cols) + ", t._silver_updated_at = current_timestamp()"
            ins_cols = ", ".join(cols + ["_silver_updated_at"])
            ins_vals = ", ".join([f"s.{c}" for c in cols] + ["current_timestamp()"])
            spark.sql(f"""
                MERGE INTO {silver} t
                USING batch s
                ON {on}
                WHEN MATCHED AND s._op = 'D' AND s._cdc_offset >= t._cdc_offset THEN DELETE
                WHEN MATCHED AND s._op <> 'D' AND s._cdc_offset > t._cdc_offset THEN UPDATE SET {upd}
                WHEN NOT MATCHED AND s._op <> 'D' THEN INSERT ({ins_cols}) VALUES ({ins_vals})
            """)
        rows = spark.table(silver).count()
        events.unpersist(); batch.unpersist()
    spark.createDataFrame(
        [(table, end, mode, n_events, n_keys, n_del, rows, round(tm.s, 1), dt.datetime.utcnow())],
        spark.table(CKPT).schema).writeTo(CKPT).append()
    print(f"  mode={mode}  bronze events read={n_events:,}  keys changed={n_keys:,}  "
          f"deletes={n_del:,}  silver rows={rows:,}  ({tm.s:.1f} s)")
    summary.append((table, mode, n_events, n_keys, n_del, rows, round(tm.s, 1)))

banner("Summary")
print(f"{'table':<13} {'mode':<12} {'events read':>12} {'keys changed':>13} {'deletes':>8} {'silver rows':>12} {'secs':>6}")
for t, m, e, k, d, r, s in summary:
    print(f"{t:<13} {m:<12} {e:>12,} {k:>13,} {d:>8,} {(r if r is not None else 0):>12,} {s:>6}")
for t in TABLES:
    s = file_stats(spark, f"{CATALOG}.silver.{t}")
    print(f"silver.{t:<12} data files={s['files']:<4} delete files={s['delete_files']:<4} "
          f"avg file={s['avg_kb']:.0f} KB  snapshots={s['snapshots']}")
spark.stop()
