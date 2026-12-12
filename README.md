# CSC5355 – CDC Lakehouse Data Platform (AtlasShop)

End-to-end data platform: **PostgreSQL (CDC) → Debezium → Kafka → Iceberg Kafka Sink → Apache Iceberg on MinIO (Parquet) → Bronze/Silver/Gold (Spark + dbt) → Trino**, orchestrated by **Airflow**.

> Status: **Phase 9** - all components built, orchestrated and monitored; one end-to-end test (`scripts/e2e_test.ps1`) proves INSERT, UPDATE and DELETE travel from PostgreSQL to Gold with the right values.

## Repository layout

```
.
├── docker-compose.yml        # all services, one network: lakehouse-net
├── .env / .env.example       # pinned versions + credentials
├── postgres/
│   ├── init/                 # schema, CDC publication & roles, seed data (auto-run on first start)
│   └── replica/              # (Phase 1) streaming-replica bootstrap
├── data-generator/           # Python workload generator (backfill + live stream)
├── kafka/  kafka-connect/    # (Phases 2, 4) brokers, Debezium + Iceberg sink connector configs
├── minio/  iceberg-catalog/  # (Phase 3) object storage + REST catalog
├── spark/jobs/               # (Phase 5) Bronze→Silver MERGE, maintenance
├── trino/  dbt/              # (Phase 6) query engine, saved queries, Gold models + tests
├── airflow/dags/             # (Phase 7) orchestration
├── monitoring/               # (Phase 8) Prometheus, alert rules, Grafana, custom exporter
├── scripts/                  # status, failover, verification and end-to-end test scripts (Phase 9: e2e_test.ps1)
└── docs/                     # team, requirements, design decisions, test matrix, e2e reports, architecture
```

## Prerequisites

| Item | Minimum |
|---|---|
| OS | Linux, macOS, or Windows 11 + WSL2 |
| Docker Engine / Desktop | 24+ with Compose v2 (`docker compose version`) |
| RAM allocated to Docker | **16 GB** recommended for the full stack (Phase 0 alone: 1 GB) |
| Disk | 20 GB free |
| Free ports | 5432-5434 (Postgres), 29092-29094 (Kafka), 8085 (Kafka UI), 9000-9001 (MinIO), 8181 (Iceberg catalog), 18083-18084 (Kafka Connect); later 9092-9094, 8083, 9000-9001, 8181, 8080, 8088, 8081 |

## Quick start (Phases 0–1) – Windows PowerShell

```powershell
# 0. (first time only) allow local scripts to run
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

# 1. Start primary + 2 replicas (init scripts create schema, partitions, roles, publication, slots)
docker compose up -d pg-primary pg-replica1 pg-replica2
docker compose ps                       # all three should become "healthy"

# 2. Load 12 months of historical data (one-off, ~10–15 min)
docker compose --profile workload run --rm generator backfill

# 3. Start the live workload (inserts / updates / deletes at GEN_RATE tx/s)
docker compose --profile workload up -d generator
docker logs -f data-generator           # Ctrl+C to detach

# 4. Check roles + replication
.\scripts\pg_status.ps1

# 5. Failover demo (kills the primary, promotes replica1)
.\scripts\pg_failover.ps1
```

> Init scripts only run on an **empty** volume. After changing anything in `postgres/init/`, reset with
> `docker compose --profile workload down -v`.

Stop the workload with `docker compose --profile workload stop generator`.
Reset everything (deletes the data): `docker compose --profile workload down -v`.

### Connect manually
```bash
docker exec -it pg-primary psql -U postgres -d atlasshop
atlasshop=# \dt+ shop.*
atlasshop=# SELECT * FROM pg_publication_tables;
```

## End-to-end test (Phase 9)

One script proves the whole chain on the **live** system (the generator keeps writing):

```powershell
.\scripts\e2e_test.ps1                  # ~5-8 min, triggers the Silver DAG as soon as Bronze has the data
.\scripts\e2e_test.ps1 -WaitForSchedule # no manual trigger: rides the normal */15 schedule
.\scripts\e2e_test.ps1 -KeepData        # keep the test rows (default: deleted at the end)
```

| Round | Change in PostgreSQL (one transaction) | Checked in |
|---|---|---|
| 1 | INSERT 1 customer, order A (`paid`, 2 items, 1 payment), order B (`pending`, 1 item) | Kafka event, Bronze change events, Silver rows and values, Gold `fct_orders` + `dim_customers` |
| 2 | UPDATE A -> `delivered`, rename the customer, DELETE B (cascade to its items) | Bronze keeps the history `I -> U` / `I -> D`, Silver applies the update and the delete, Gold rebuilt (B gone, LTV and name updated) |
| end | Gold **time travel** to the version written after round 1 | A is still `paid`, B still exists |

Each hop is timed from the COMMIT (PostgreSQL -> Kafka -> Bronze -> Silver -> Gold) and the Airflow runs that
carried the change are read from the Airflow DB. Output: PASS/FAIL per check, exit code 0/1, and a Markdown
report in `docs/e2e/e2e_<date>.md`. The full list of tests of the project (failovers, exactly-once, alerting...)
is in [`docs/03_test_matrix.md`](docs/03_test_matrix.md).

## Observability with Prometheus + Grafana (Phase 8)

```powershell
.\scripts\monitoring_init_db.ps1                  # once: read-only PostgreSQL role "monitor"
docker compose up -d --build lakehouse-exporter kafka-exporter prometheus grafana
.\scripts\monitoring_status.ps1                   # targets UP, key metrics, alerts
.\scripts\monitoring_alert_demo.ps1               # stop kafka2 -> KafkaBrokerDown fires -> restart -> resolves
```

| UI | URL |
|---|---|
| Grafana dashboard "AtlasShop CDC Lakehouse" | http://localhost:3000 (admin / `GRAFANA_ADMIN_PASSWORD`) |
| Prometheus alerts | http://localhost:9090/alerts |
| Raw pipeline metrics | http://localhost:9500/metrics |

Metrics: `lakehouse-exporter` (PostgreSQL role/replication/slot lag, connectors, Spark, Iceberg files and
snapshots, Silver/Gold freshness, Airflow runs), `kafka-exporter` (brokers, throughput, sink lag), MinIO native.
15 alert rules in `monitoring/prometheus/alerts.yml`; the dashboard is generated by `monitoring/grafana/build_dashboard.py`.

## Orchestration with Airflow (Phase 7)

```powershell
.\scripts\airflow_init_db.ps1                     # once: metadata database in the PostgreSQL cluster
docker compose build airflow                       # Airflow 3.4.1 + Docker SDK
docker compose up -d docker-proxy dbt-worker airflow
.\scripts\airflow_status.ps1                       # containers, admin password, DAGs, pool, last runs
.\scripts\airflow_run.ps1 lakehouse_bronze_to_silver   # run now and follow it (Gold follows automatically)
.\scripts\airflow_run.ps1 lakehouse_maintenance
```

| DAG | Schedule | Tasks |
|---|---|---|
| `lakehouse_bronze_to_silver` | every 15 min | `preflight` (connectors RUNNING, self-healing restart, Spark, catalog) -> `silver_merge` (pool `spark_cluster`, outlet: Silver asset) |
| `lakehouse_silver_to_gold` | **on the Silver asset** (data-aware) | `dbt_source_tests` (gate) -> `dbt_run` -> `dbt_test` -> `publish_kpis` (outlet: Gold asset) |
| `lakehouse_maintenance` | daily 03:17 UTC | `maintain_bronze` -> `maintain_silver` -> `maintain_gold` (compaction, manifests, snapshot expiry) |

Airflow runs each step inside the container that owns the runtime (`spark-master`, `dbt-worker`, `trino`)
through `docker-proxy`, which only allows container inspect + exec. UI: http://localhost:8080 (user `admin`).

## First start on a new machine

```powershell
copy .env.example .env      # .env is git-ignored; .env.example holds the dev defaults
docker compose up -d
```

## Gold layer with dbt + SQL with Trino (Phase 6)

```powershell
docker compose up -d trino                         # Trino 484, UI http://localhost:8088
docker compose --profile tools build dbt           # first time: dbt-trino image
.\scripts\trino_status.ps1                         # nodes, schemas, tables + row counts
.\scripts\dbt.ps1 debug                            # dbt -> Trino connection
.\scripts\dbt.ps1 build                            # Gold models + all data tests
.\scripts\trino_query.ps1 -All                     # analytics over time periods (trino/queries)
.\scripts\trino_time_travel.ps1                    # Iceberg time travel (Silver + Gold)
```

| Gold table | Grain | Content |
|---|---|---|
| `fct_orders` | order | status, channel, amount, items, payment; partitioned by `month(order_ts)` |
| `dim_customers` | customer | lifetime value, orders, value tier |
| `dim_products` | product | units sold, revenue, revenue rank |
| `agg_daily_sales` | day x channel | orders, revenue, AOV, cancellations |
| `agg_monthly_sales` | month | revenue, month-over-month growth, year-to-date |
| `agg_region_segment` | quarter x region x segment | revenue, customers |
| `agg_payment_methods` | payment method | amount share, refund rate |

Lineage graph (one self-contained file, no server): `.\scripts\dbt.ps1 docs generate --static`
then `start dbt\target\static_index.html` (`dbt docs serve` is single-threaded and hangs with Chrome through Docker on Windows).

## Silver layer with Spark (Phase 5)

```powershell
docker compose build spark-master                 # first time: Spark 3.5 + Iceberg runtime jars (2-5 min)
docker compose up -d spark-master spark-worker1 spark-worker2
.\scripts\spark_status.ps1                        # 2 workers ALIVE, 4 cores
.\scripts\spark_submit.ps1 bronze_inspect.py      # bronze schemas, events per operation, small files
.\scripts\spark_submit.ps1 silver_merge.py        # Bronze -> Silver MERGE (incremental after the first run)
.\scripts\silver_verify.ps1 -Pause                # Silver == PostgreSQL (rows + checksums)
.\scripts\spark_submit.ps1 lake_maintenance.py    # compaction + manifests + snapshot expiry
```

| Layer | Content | Written by |
|---|---|---|
| `bronze.*` | append-only change log: every insert/update/delete + `_cdc` (op, Kafka offset, ts) | Kafka Connect Iceberg sink |
| `silver.*` | current state of each table, deduplicated, typed timestamps, deletes applied; `orders`, `order_items`, `payments` partitioned by `months(order_ts)` | `spark/jobs/silver_merge.py` |
| `silver.etl_checkpoints` | one row per table per run: bronze snapshot processed, events read, rows, duration | `silver_merge.py` |

UIs: Spark master http://localhost:8090 · running job http://localhost:4040 · workers http://localhost:8091, :8092.

## CDC pipeline: Kafka Connect, Debezium, Iceberg sink (Phase 4)

```powershell
docker compose build connect1 connect2          # first time: downloads the plugins from Maven Central (3-8 min)
docker compose up -d connect1 connect2 kafka-ui
.\scripts\connect_register.ps1      # registers pg-source (Debezium) + iceberg-bronze-sink
.\scripts\connect_status.ps1        # workers, tasks, Debezium slot (+ synced copies), topics, lag, bronze tables
.\scripts\cdc_trace.ps1             # latency of one INSERT: Postgres -> Kafka -> Iceberg
.\scripts\cdc_verify.ps1 -Pause     # EXACTLY-ONCE check: Kafka events == Iceberg records, per table
.\scripts\connect_failover.ps1      # kill a Connect worker: tasks move, data keeps flowing
.\scripts\cdc_pg_failover.ps1      # kill the PostgreSQL primary WHILE CDC streams: Debezium resumes on the promoted
                                    # replica from the synced failover slot (no re-snapshot); then pg_rejoin.ps1 -Node <old>
.\scripts\minio_service_users.ps1  # least-privilege MinIO accounts (sink, catalog, Spark, Trino) - run once
```

```
PostgreSQL (WAL, publication dbz_publication, slot debezium_slot)
  -> Debezium source (1 task)        topics atlasshop.shop.{customers,products,orders,order_items,payments}
  -> Kafka (6 partitions, RF=3, key = primary key, JSON + schema, lz4)
  -> Iceberg sink (3 tasks, DebeziumTransform, commit every 60 s, exactly-once)
  -> bronze.<table> on MinIO (Parquet + ZSTD, format v2, append-only change log with _cdc.op/ts/offset)
```
Connect REST API: http://localhost:18083/connectors - Kafka UI -> *Kafka Connect* tab.

## Lakehouse storage: MinIO + Iceberg catalog (Phase 3)

```powershell
# existing Postgres cluster only (fresh clusters get it from postgres/init automatically):
docker exec -i pg-primary psql -U postgres -f /docker-entrypoint-initdb.d/06_iceberg_catalog.sql

docker compose up -d minio1 minio2 minio3 minio-lb iceberg-rest
.\scripts\iceberg_init.ps1      # bucket 'warehouse' + namespaces bronze/silver/gold + smoke-test table
.\scripts\minio_status.ps1      # nodes, 6 drives online, EC:3, buckets
.\scripts\minio_failover.ps1    # kill minio3: read + write still work, identical SHA-256, healing
```
MinIO Console: **http://localhost:9001** (user `minio_admin`, password `minio_admin_pw`) -
Iceberg catalog: **http://localhost:8181/v1/namespaces**

| Component | Design | Fault tolerance |
|---|---|---|
| MinIO | 3 nodes x 2 drives, 1 erasure set of 6 drives, EC:3 (image: Chainguard build, see note) | read with >= 3 drives, write with >= 4 -> survives 1 node down |
| minio-lb (nginx) | single endpoint, `least_conn`, retries next node | dead node skipped |
| iceberg-rest | REST catalog, JDBC backend `iceberg_catalog` DB in Postgres | catalog metadata replicated with Postgres, multi-host JDBC URL |
| Storage layout | bucket `warehouse`, namespaces `bronze`, `silver`, `gold`, Parquet + ZSTD | - |

> **MinIO image note:** MinIO Inc. deleted the official `minio/minio` and `minio/mc` images from Docker Hub in September 2026
> (`pull access denied`). This project uses Chainguard's maintained builds `cgr.dev/chainguard/minio` and
> `cgr.dev/chainguard/minio-client` (same MinIO server, security-patched). They contain no shell, so `mc` runs in its own
> short-lived container (see `scripts/minio_common.ps1`) and cluster health is checked by the nginx load balancer
> (`/minio/health/cluster`).

## Kafka cluster (Phase 2)

```powershell
docker compose up -d kafka1 kafka2 kafka3 kafka-ui
docker compose ps                         # wait until the 3 brokers are (healthy)
.\scripts\kafka_status.ps1                # brokers, Raft quorum, topics, under-replicated partitions
.\scripts\kafka_failover.ps1              # kill a broker, keep producing, no loss, recovery
.\scripts\kafka_failover.ps1 -MinIsrDemo  # + shows writes rejected when < min.insync.replicas
.\scripts\kafka_perf.ps1                  # throughput benchmark acks=1 vs acks=all -> docs\logs
```
Kafka UI: **http://localhost:8085**

| Setting | Value | Why |
|---|---|---|
| Mode | KRaft, 3 combined broker+controller nodes | no ZooKeeper; Raft quorum of 3 |
| Replication factor | 3 | each partition stored on all 3 brokers |
| min.insync.replicas | 2 | `acks=all` writes survive 1 broker failure |
| Unclean leader election | disabled | no acknowledged data is ever lost |
| Partitions per topic | 6 | consumer parallelism; CDC keyed by PK keeps per-row order |
| Retention | 48 h | bounded disk; Iceberg keeps the full history |

| Broker | Inside Docker | From Windows |
|---|---|---|
| kafka1 | kafka1:19092 | localhost:29092 |
| kafka2 | kafka2:19092 | localhost:29093 |
| kafka3 | kafka3:19092 | localhost:29094 |

## PostgreSQL replication & failover (Phase 1)

| Node | Port (host) | Role | How it is built |
|---|---|---|---|
| pg-primary | 5432 | read-write leader | official image + `postgres/init/*` |
| pg-replica1 | 5433 | hot standby | `postgres/replica/entrypoint.sh` → `pg_basebackup -R -S replica1_slot` |
| pg-replica2 | 5434 | hot standby | same, slot `replica2_slot` |

- Asynchronous physical streaming replication, one replication slot per replica.
- Clients (generator, later Debezium) use `host=pg-primary,pg-replica1,pg-replica2 target_session_attrs=read-write`, so they always reach the current leader.
- `pg_failover.ps1`: kill primary -> `pg_promote()` on replica1 -> replica2 re-pointed to replica1.
- `pg_rejoin.ps1`: the old primary is **rewound with `pg_rewind`** against the new primary (only changed blocks copied,
  un-replicated writes discarded) and restarted as a **standby** -> back to 1 primary + 2 replicas, no reset.
  Never just restart the old primary: it would be a second primary (split brain).
- One-time on an existing cluster: `.\scripts\pg_enable_rewind.ps1` (persists `wal_log_hints=on`, `wal_keep_size=1GB`).

## Source data model

`customers` 1—* `orders` 1—* `order_items` *—1 `products`; `orders` 1—0..1 `payments`.
`orders` and `order_items` are **RANGE partitioned by month on `order_ts`** (2025-01 … 2027-12 + default).
See `docs/01_project_definition.md` for the requirements.

## Generator options

| Env var / flag | Default | Meaning |
|---|---|---|
| `GEN_RATE` / `--rate` | 5 | live transactions per second |
| `GEN_BACKFILL_MONTHS` / `--months` | 12 | months of history to create |
| `GEN_ORDERS_PER_DAY` / `--orders-per-day` | 500 | average historical orders per day (weekends ×1.3, month-end ×1.25) |
| `GEN_CUSTOMERS` / `--customers` | 20000 | customers created by backfill |
| `--duration` | 0 | seconds to stream (0 = forever) |
| `--seed` | – | fixed random seed for reproducible test datasets |

Live action mix: new order 45%, advance order status 30%, new customer 8%, product price/stock update 7%,
customer update 5%, cancel 4%, hard delete 1%.

## Credentials (dev only)

| User | Password | Purpose |
|---|---|---|
| postgres | postgres_pw | admin |
| shop_app | shop_app_pw | generator (DML only) |
| debezium | debezium_pw | CDC (SELECT + REPLICATION) |
| replicator | replicator_pw | streaming replicas |
