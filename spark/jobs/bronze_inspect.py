"""Phase 5 - look at the Bronze layer from Spark before transforming it.

For every bronze table: the schema written by the Kafka Connect Iceberg sink (payload columns +
the _cdc struct added by DebeziumTransform), the change events per operation, and the file
statistics (the small-files problem the maintenance job fixes).
Run:  .\\scripts\\spark_submit.ps1 bronze_inspect.py
"""
from pyspark.sql import functions as F

from lake_common import CATALOG, TABLES, banner, file_stats, spark_session

spark = spark_session("bronze-inspect")

banner("Namespaces in the Iceberg REST catalog")
spark.sql(f"SHOW NAMESPACES IN {CATALOG}").show(truncate=False)

first = True
for t in TABLES:
    ident = f"{CATALOG}.bronze.{t}"
    banner(f"bronze.{t}")
    df = spark.table(ident)
    if first:                      # full schema once: payload columns + _cdc metadata struct
        df.printSchema()
        first = False
    else:
        print("columns:", ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in df.schema.fields
                                    if f.name != "_cdc"))
    print("change events per operation (_cdc.op):")
    (df.groupBy(F.col("_cdc.op").alias("op")).count().orderBy("op")).show()
    s = file_stats(spark, ident)
    print(f"records={s['records']:,}  data files={s['files']}  avg file={s['avg_kb']:.0f} KB  "
          f"snapshots={s['snapshots']}  (target file size 128 MB -> small-files problem)")

banner("One update event of bronze.orders (all versions of a row are kept: append-only change log)")
o = spark.table(f"{CATALOG}.bronze.orders")
k = o.filter(F.col("_cdc.op") == "U").select("order_id").limit(1).collect()
if k:
    (o.filter(F.col("order_id") == k[0]["order_id"])
      .select("order_id", "status", "total_amount", "_cdc.op", "_cdc.offset", "_cdc.ts")
      .orderBy("offset").show(truncate=False))
spark.stop()
