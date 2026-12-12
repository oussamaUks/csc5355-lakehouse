"""lakehouse-exporter - Prometheus metrics for the AtlasShop CDC lakehouse (Phase 8).

A background loop refreshes every source on its own period and keeps the last good text;
the HTTP handler only serves that cache, so a slow source never blocks a Prometheus scrape.
Every source also reports lakehouse_source_up{source} so a broken probe is itself visible.
"""
import json
from contextlib import closing
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg2

PG_NODES = ["pg-primary", "pg-replica1", "pg-replica2"]
PG_USER, PG_PASSWORD = os.environ.get("MONITOR_USER", "monitor"), os.environ["MONITOR_PASSWORD"]
AIRFLOW_DB_PASSWORD = os.environ["AIRFLOW_DB_PASSWORD"]
CONNECT = ["http://connect1:8083", "http://connect2:8083"]
CONNECTORS = ["pg-source", "iceberg-bronze-sink"]
TRINO = "http://trino:8080"
TABLES = ["customers", "products", "orders", "order_items", "payments"]
DAGS = ["lakehouse_bronze_to_silver", "lakehouse_silver_to_gold", "lakehouse_maintenance"]

cache = {}                    # source -> list of metric lines
lock = threading.Lock()


def line(name, value, **labels):
    lbl = ",".join(f'{k}="{v}"' for k, v in labels.items())
    return f"{name}{{{lbl}}} {value}" if lbl else f"{name} {value}"


def http_json(url, method="GET", data=None, headers=None, timeout=10):
    req = urllib.request.Request(url, method=method, data=data, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
        return json.loads(body) if body else {}


# ---------------------------------------------------------------- sources
def collect_postgres():
    out, primary = [], None
    for node in PG_NODES:
        try:
            with closing(psycopg2.connect(host=node, dbname="atlasshop", user=PG_USER, password=PG_PASSWORD,
                                          connect_timeout=3)) as c, c.cursor() as cur:
                cur.execute("SELECT NOT pg_is_in_recovery()")
                is_primary = cur.fetchone()[0]
            out += [line("lakehouse_pg_up", 1, node=node), line("lakehouse_pg_is_primary", int(is_primary), node=node)]
            if is_primary:
                primary = node
        except Exception:
            out += [line("lakehouse_pg_up", 0, node=node), line("lakehouse_pg_is_primary", 0, node=node)]
    if primary:
        with closing(psycopg2.connect(host=primary, dbname="atlasshop", user=PG_USER, password=PG_PASSWORD,
                                      connect_timeout=3)) as c, c.cursor() as cur:
            cur.execute("""SELECT application_name, state,
                                  pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)
                           FROM pg_stat_replication""")
            for app, state, lag in cur.fetchall():
                out.append(line("lakehouse_pg_replication_lag_bytes", int(lag or 0), client=app, state=state))
            cur.execute("""SELECT slot_name, slot_type, active::int,
                                  pg_wal_lsn_diff(pg_current_wal_lsn(),
                                                  coalesce(confirmed_flush_lsn, restart_lsn))
                           FROM pg_replication_slots""")
            for slot, typ, active, lag in cur.fetchall():
                out.append(line("lakehouse_pg_slot_active", active, slot=slot, type=typ))
                out.append(line("lakehouse_pg_slot_lag_bytes", int(lag or 0), slot=slot, type=typ))
            # row estimate from the catalog (reltuples, kept up to date by autovacuum/ANALYZE), summed over
            # the monthly partitions. Not pg_stat_user_tables.n_live_tup: those counters are reset by a
            # crash recovery (seen after the power-off), and the monitor role cannot count(*) table data.
            cur.execute("""SELECT p.relname, sum(greatest(c.reltuples, 0))::bigint
                           FROM pg_class p
                           LEFT JOIN pg_inherits i ON i.inhparent = p.oid
                           JOIN pg_class c ON c.oid = coalesce(i.inhrelid, p.oid)
                           WHERE p.relnamespace = 'shop'::regnamespace AND p.relname = ANY(%s)
                           GROUP BY p.relname""", (TABLES,))
            for t, n in cur.fetchall():
                out.append(line("lakehouse_pg_table_rows_estimate", n, table=t))
            cur.execute("SELECT pg_database_size('atlasshop')")
            out.append(line("lakehouse_pg_database_bytes", cur.fetchone()[0]))
    return out


def collect_connect():
    out = []
    for name in CONNECTORS:
        st = None
        for base in CONNECT:
            try:
                st = http_json(f"{base}/connectors/{name}/status", timeout=5)
                break
            except Exception:
                continue
        if st is None:
            out += [line("lakehouse_connector_up", 0, connector=name)]
            continue
        tasks = st.get("tasks", [])
        running = sum(t["state"] == "RUNNING" for t in tasks)
        out += [line("lakehouse_connector_up", int(st["connector"]["state"] == "RUNNING"), connector=name),
                line("lakehouse_connector_tasks_running", running, connector=name),
                line("lakehouse_connector_tasks_total", len(tasks), connector=name)]
    return out


def collect_spark():
    m = http_json("http://spark-master:8080/json/", timeout=5)
    return [line("lakehouse_spark_master_alive", int(m.get("status") == "ALIVE")),
            line("lakehouse_spark_workers_alive", m.get("aliveworkers", 0)),
            line("lakehouse_spark_cores_total", m.get("cores", 0)),
            line("lakehouse_spark_apps_running", len(m.get("activeapps", [])))]


def trino(sql):
    """minimal Trino REST client: POST the statement, follow nextUri until the result is complete"""
    hdr = {"X-Trino-User": "lakehouse-exporter", "X-Trino-Catalog": "lake"}
    r = http_json(f"{TRINO}/v1/statement", "POST", sql.encode(), hdr, timeout=30)
    rows = []
    while True:
        rows += r.get("data", [])
        if "error" in r:
            raise RuntimeError(r["error"].get("message"))
        if not r.get("nextUri"):
            return rows
        time.sleep(0.05)
        r = http_json(r["nextUri"], headers=hdr, timeout=30)


def collect_iceberg():
    out = []
    parts = [f"SELECT '{l}', '{t}', (SELECT count(*) FROM lake.{l}.\"{t}$files\" WHERE content = 0), "
             f"(SELECT count(*) FROM lake.{l}.\"{t}$snapshots\")"
             for l in ("bronze", "silver") for t in TABLES]
    for layer, table, files, snaps in trino(" UNION ALL ".join(parts)):
        out += [line("lakehouse_iceberg_data_files", files, layer=layer, table=table),
                line("lakehouse_iceberg_snapshots", snaps, layer=layer, table=table)]
    for table, age in trino("SELECT table_name, to_unixtime(current_timestamp) - "
                            "to_unixtime(CAST(max(run_ts) AS timestamp(6) with time zone)) "
                            "FROM lake.silver.etl_checkpoints GROUP BY table_name"):
        out.append(line("lakehouse_silver_freshness_seconds", round(age), table=table))
    for (age,) in trino("SELECT to_unixtime(current_timestamp) - "
                        "to_unixtime(CAST(max(committed_at) AS timestamp(6) with time zone)) "
                        "FROM lake.gold.\"agg_monthly_sales$snapshots\""):
        out.append(line("lakehouse_gold_freshness_seconds", round(age)))
    return out


def collect_airflow():
    out = []
    with closing(psycopg2.connect(host=",".join(PG_NODES), dbname="airflow", user="airflow",
                                  password=AIRFLOW_DB_PASSWORD, target_session_attrs="any",
                                  connect_timeout=3)) as c, c.cursor() as cur:
        for dag in DAGS:
            cur.execute("""SELECT state, extract(epoch FROM end_date - start_date),
                                  extract(epoch FROM now() - end_date)
                           FROM dag_run WHERE dag_id = %s AND end_date IS NOT NULL
                           ORDER BY end_date DESC LIMIT 1""", (dag,))
            r = cur.fetchone()
            if r:
                out += [line("lakehouse_airflow_last_run_success", int(r[0] == "success"), dag_id=dag),
                        line("lakehouse_airflow_last_run_duration_seconds", round(r[1] or 0, 1), dag_id=dag),
                        line("lakehouse_airflow_last_run_age_seconds", round(r[2] or 0), dag_id=dag)]
            cur.execute("SELECT state, count(*) FROM dag_run WHERE dag_id = %s GROUP BY state", (dag,))
            for state, n in cur.fetchall():
                out.append(line("lakehouse_airflow_dag_runs", n, dag_id=dag, state=state))
        cur.execute("""SELECT dag_id, count(*) FROM task_instance
                       WHERE state = 'failed' GROUP BY dag_id""")
        for dag, n in cur.fetchall():
            out.append(line("lakehouse_airflow_failed_tasks", n, dag_id=dag))
    return out


SOURCES = {  # name -> (function, refresh period in seconds)
    "postgres": (collect_postgres, 15), "connect": (collect_connect, 15), "spark": (collect_spark, 15),
    "airflow": (collect_airflow, 30), "iceberg": (collect_iceberg, 120),
}


def loop(name, fn, period):
    while True:
        t0 = time.time()
        try:
            lines = fn() + [line("lakehouse_source_up", 1, source=name)]
        except Exception as e:
            print(f"[{name}] {type(e).__name__}: {e}", flush=True)
            with lock:     # keep the last good values (stale but visible), mark the source down
                lines = [l for l in cache.get(name, []) if not l.startswith("lakehouse_source_up")]
                lines += [line("lakehouse_source_up", 0, source=name)]
        lines.append(line("lakehouse_source_duration_seconds", round(time.time() - t0, 3), source=name))
        with lock:
            cache[name] = lines
        time.sleep(max(1.0, period - (time.time() - t0)))


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ("/metrics", "/"):
            self.send_error(404)
            return
        with lock:
            body = "\n".join(l for lines in cache.values() for l in lines) + "\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *a):   # no access log noise
        pass


if __name__ == "__main__":
    for n, (f, p) in SOURCES.items():
        threading.Thread(target=loop, args=(n, f, p), daemon=True).start()
    print("lakehouse-exporter listening on :9500/metrics", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 9500), Handler).serve_forever()
