"""Generates grafana/dashboards/lakehouse.json (run: python build_dashboard.py). Kept as code so the
dashboard is reviewable and reproducible; Grafana loads the JSON through file provisioning."""
import json

DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], 0


def add(kind, title, x, y, w, h, targets, unit=None, desc="", **extra):
    global pid
    pid += 1
    p = {"id": pid, "type": kind, "title": title, "description": desc, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": lf,
                      **({"instant": True, "range": False} if kind in ("stat", "table") else {})}
                     for i, (e, lf) in enumerate(targets)],
         "fieldConfig": {"defaults": {}, "overrides": []}, "options": {}}
    d = p["fieldConfig"]["defaults"]
    if unit:
        d["unit"] = unit
    if kind == "timeseries":
        d["custom"] = {"lineWidth": 2, "fillOpacity": 12, "showPoints": "never", "spanNulls": True}
        p["options"] = {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}
    if kind == "stat":
        p["options"] = {"colorMode": "background", "graphMode": "none", "textMode": "value_and_name",
                        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}}
    for k, v in extra.items():
        if k == "thresholds":
            d["thresholds"] = {"mode": "absolute", "steps": v}
            d["color"] = {"mode": "thresholds"}
        elif k == "mappings":
            d["mappings"] = v
        elif k == "options":
            p["options"].update(v)
        else:
            d[k] = v
    panels.append(p)


def row(title, y):
    global pid
    pid += 1
    panels.append({"id": pid, "type": "row", "title": title, "collapsed": False,
                   "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []})


RED, GREEN, ORANGE = "red", "green", "orange"
ok_if_at_least = lambda n: [{"color": RED, "value": None}, {"color": GREEN, "value": n}]

# ---------------------------------------------------------------- health strip
row("Platform health", 0)
add("stat", "Kafka brokers", 0, 1, 4, 4, [("kafka_brokers", "brokers")], thresholds=ok_if_at_least(3),
    desc="Brokers in the KRaft cluster (3 expected; RF=3, min ISR=2).")
add("stat", "Connectors RUNNING", 4, 1, 4, 4, [("sum(lakehouse_connector_up)", "of 2")], thresholds=ok_if_at_least(2),
    desc="pg-source (Debezium) + iceberg-bronze-sink.")
add("stat", "PostgreSQL nodes up", 8, 1, 4, 4, [("sum(lakehouse_pg_up)", "of 3")], thresholds=ok_if_at_least(3))
add("stat", "MinIO drives online", 12, 1, 4, 4, [("minio_cluster_drive_online_total", "of 6")],
    thresholds=[{"color": RED, "value": None}, {"color": ORANGE, "value": 3}, {"color": GREEN, "value": 6}],
    desc="EC:3 keeps reads and writes working with up to 3 drives lost.")
add("stat", "Spark workers", 16, 1, 4, 4, [("lakehouse_spark_workers_alive", "of 2")], thresholds=ok_if_at_least(2))
add("stat", "Firing alerts", 20, 1, 4, 4, [('count(ALERTS{alertstate="firing"}) or vector(0)', "alerts")],
    thresholds=[{"color": GREEN, "value": None}, {"color": RED, "value": 1}])

# ---------------------------------------------------------------- CDC
row("Change data capture  (PostgreSQL -> Debezium -> Kafka -> Iceberg Bronze)", 5)
add("timeseries", "CDC events/s per table (Kafka topic throughput)", 0, 6, 12, 8,
    [('sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"atlasshop.shop.*"}[2m]))', "{{topic}}")],
    unit="ops")
add("timeseries", "Iceberg sink lag (events not yet in Bronze)", 12, 6, 12, 8,
    [('sum by (topic) (kafka_consumergroup_lag{consumergroup="connect-iceberg-bronze-sink"})', "{{topic}}")],
    unit="short", desc="Sawtooth expected: the sink commits to Iceberg every 60 s (exactly-once).")
add("timeseries", "PostgreSQL replication lag (standbys)", 0, 14, 12, 8,
    [('lakehouse_pg_replication_lag_bytes{client!="Debezium Streaming"}', "{{client}}")], unit="bytes")
add("timeseries", "Debezium slot: WAL retained for CDC", 12, 14, 12, 8,
    [('lakehouse_pg_slot_lag_bytes{type="logical"}', "{{slot}}")], unit="bytes",
    desc="Grows if Debezium stops reading; alert at 256 MiB.")
add("state-timeline", "PostgreSQL role per node (failover timeline)", 0, 22, 24, 5,
    [("lakehouse_pg_is_primary * 2 + lakehouse_pg_up - 1", "{{node}}")],
    mappings=[{"type": "value", "options": {
        "-1": {"text": "DOWN", "color": "red"}, "0": {"text": "replica", "color": "blue"},
        "2": {"text": "PRIMARY", "color": "green"}}}])

# ---------------------------------------------------------------- lakehouse
row("Lakehouse  (Iceberg on MinIO, Silver/Gold freshness, Airflow)", 27)
add("timeseries", "Data freshness (age of the last Silver MERGE / Gold build)", 0, 28, 12, 8,
    [("max(lakehouse_silver_freshness_seconds)", "Silver"), ("lakehouse_gold_freshness_seconds", "Gold")],
    unit="s", desc="Airflow refreshes Silver every 15 min and Gold on every Silver update; alerts at 30/40 min.")
add("timeseries", "Bronze data files per table (small files -> nightly compaction)", 12, 28, 12, 8,
    [('lakehouse_iceberg_data_files{layer="bronze"}', "{{table}}")], unit="short")
add("stat", "Last Airflow run per DAG", 0, 36, 12, 4,
    [("lakehouse_airflow_last_run_success", "{{dag_id}}")],
    mappings=[{"type": "value", "options": {"0": {"text": "FAILED", "color": "red"},
                                            "1": {"text": "SUCCESS", "color": "green"}}}],
    options={"textMode": "value_and_name"})
add("timeseries", "Airflow run duration per DAG", 12, 36, 12, 8,
    [("lakehouse_airflow_last_run_duration_seconds", "{{dag_id}}")], unit="s")
add("timeseries", "MinIO: warehouse bucket size (Bronze + Silver + Gold)", 0, 40, 12, 8,
    [('minio_bucket_usage_total_bytes{bucket="warehouse"}', "warehouse total")], unit="bytes")
add("timeseries", "PostgreSQL source rows (planner estimate, all partitions)", 12, 44, 12, 8,
    [("lakehouse_pg_table_rows_estimate", "{{table}}")], unit="short",
    desc="pg_class.reltuples summed over the monthly partitions (updated by autovacuum/ANALYZE).")
add("table", "Active alerts", 0, 48, 12, 6,
    [('ALERTS{alertstate=~"firing|pending"}', "")],
    options={"showHeader": True})

dash = {"uid": "atlasshop-lakehouse", "title": "AtlasShop CDC Lakehouse", "tags": ["csc5355", "lakehouse"],
        "timezone": "browser", "schemaVersion": 39, "version": 1, "refresh": "15s",
        "time": {"from": "now-1h", "to": "now"}, "panels": panels, "editable": True,
        "description": "PostgreSQL HA + CDC + Kafka + Iceberg on MinIO + Spark/dbt/Trino + Airflow"}
with open("dashboards/lakehouse.json", "w") as f:
    json.dump(dash, f, indent=2)
print(f"{len(panels)} panels written")
