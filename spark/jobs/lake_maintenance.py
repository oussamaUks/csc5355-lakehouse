"""Phase 5 - table maintenance: fixes the small-files problem and bounds the metadata.

The Kafka sink commits every 60 s, so each bronze table gets a few new small Parquet files and one
snapshot per minute; MERGE in merge-on-read mode adds small delete files to Silver. This job:
  1. rewrite_data_files   - compaction: bin-pack small files into large ones (and, in Silver, apply
                            the delete files so readers no longer merge them at query time)
  2. rewrite_manifests    - fewer, larger manifest files -> faster query planning
  3. expire_snapshots     - drop old snapshots (keeps the last N and everything younger than the
                            retention window) and delete the files only they referenced
It is safe while the sink keeps writing: Iceberg commits are optimistic; a compaction only replaces
files and does not conflict with concurrent appends.
Gold: snapshot expiry only (each dbt run writes fresh, well-sized files with CREATE OR REPLACE).
Run:  .\\scripts\\spark_submit.ps1 lake_maintenance.py                 (bronze + silver)
      .\\scripts\\spark_submit.ps1 lake_maintenance.py --layer silver   (bronze | silver | gold)
"""
import datetime as dt
import sys

from lake_common import CATALOG, TABLES, Timer, banner, file_stats, spark_session

RETAIN_LAST = 20          # snapshots always kept (time travel + Silver incremental checkpoints)
RETENTION_MINUTES = 60    # and every snapshot younger than this

layers = ["bronze", "silver"]
if "--layer" in sys.argv:
    layers = [sys.argv[sys.argv.index("--layer") + 1]]

spark = spark_session("lake-maintenance")          # session time zone = UTC
cutoff = (dt.datetime.utcnow() - dt.timedelta(minutes=RETENTION_MINUTES)).strftime("%Y-%m-%d %H:%M:%S")
rows = []


def compact(layer, t):
    # bronze: partial progress (a big rewrite commits in pieces while the sink keeps appending)
    # silver: one atomic commit (13 monthly groups committed in parallel would conflict and retry)
    pp = "true" if layer == "bronze" else "false"
    opts = f"map('min-input-files', '2', 'partial-progress.enabled', '{pp}'"
    if layer == "silver":
        # Silver is small: rewrite ALL its files (also partitions holding a single file), so every
        # merge-on-read delete is applied and no data file references a delete file any more
        opts += ", 'rewrite-all', 'true', 'remove-dangling-deletes', 'true'"
    opts += ")"
    r = spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => '{layer}.{t}', "
                  f"strategy => 'binpack', options => {opts})").first()
    print(f"  rewrite_data_files: {r['rewritten_data_files_count']} files -> "
          f"{r['added_data_files_count']} files ({r['rewritten_bytes_count'] / 1024 / 1024:.1f} MB)")
    if layer == "silver":   # drop the position-delete files that now point to rewritten files
        d = spark.sql(f"CALL {CATALOG}.system.rewrite_position_delete_files("
                      f"table => '{layer}.{t}', options => map('rewrite-all', 'true'))").first()
        print(f"  rewrite_position_delete_files: {d['rewritten_delete_files_count']} -> "
              f"{d['added_delete_files_count']} delete files")
    m = spark.sql(f"CALL {CATALOG}.system.rewrite_manifests('{layer}.{t}')").first()
    print(f"  rewrite_manifests:  {m['rewritten_manifests_count']} -> {m['added_manifests_count']} manifests")


def tables_of(layer):
    if layer == "gold":                              # Gold tables are defined by dbt, not in TABLES
        return [r[1] for r in spark.sql(f"SHOW TABLES IN {CATALOG}.gold").collect()]
    return list(TABLES)


for layer in layers:
    for t in tables_of(layer):
        ident = f"{CATALOG}.{layer}.{t}"
        name = f"{layer}.{t}"
        banner(f"maintenance of {name}")
        before = file_stats(spark, ident)
        with Timer() as tm:
            # one metadata.json is written per commit (every 60 s in Bronze) and Iceberg keeps them all
            # by default -> let each new commit delete the oldest ones, keeping the last 20
            spark.sql(f"""ALTER TABLE {ident} SET TBLPROPERTIES (
                    'write.metadata.delete-after-commit.enabled' = 'true',
                    'write.metadata.previous-versions-max' = '{RETAIN_LAST}')""")
            if layer != "gold":
                compact(layer, t)
            e = spark.sql(f"""CALL {CATALOG}.system.expire_snapshots(
                    table => '{layer}.{t}',
                    older_than => TIMESTAMP '{cutoff}',
                    retain_last => {RETAIN_LAST})""").first()
            print(f"  expire_snapshots:   deleted {e['deleted_data_files_count']} data files, "
                  f"{e['deleted_manifest_files_count']} manifests, {e['deleted_manifest_lists_count']} manifest lists")
        after = file_stats(spark, ident)
        rows.append((name, before, after, tm.s))

banner("Before / after")
print(f"{'table':<20} {'files':>13} {'avg file KB':>17} {'delete files':>13} {'snapshots':>11} {'records':>12} {'secs':>6}")
for name, b, a, s in rows:
    # silver/gold must keep exactly the same rows; bronze may grow (the sink keeps appending meanwhile)
    same = a["records"] >= b["records"] if name.startswith("bronze") else a["records"] == b["records"]
    ok = "" if same else "  RECORD COUNT CHANGED?"
    print(f"{name:<20} {b['files']:>5} -> {a['files']:<5} {b['avg_kb']:>7.0f} -> {a['avg_kb']:<7.0f} "
          f"{b['delete_files']:>4} -> {a['delete_files']:<4} {b['snapshots']:>3} -> {a['snapshots']:<4} "
          f"{a['records']:>12,} {s:>6.1f}{ok}")
spark.stop()
