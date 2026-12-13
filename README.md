<div align="center">

# AtlasShop CDC Lakehouse

**A change-data-capture data platform: PostgreSQL → Debezium → Kafka → Apache Iceberg on MinIO → Bronze / Silver / Gold**

CSC5355 · Data Intensive and Applications · Al Akhawayn University in Ifrane · Final project

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-336791?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.9_KRaft-231F20?logo=apachekafka&logoColor=white)
![Debezium](https://img.shields.io/badge/Debezium-3.0-91D443)
![Iceberg](https://img.shields.io/badge/Apache_Iceberg-1.10-4E8EE9)
![MinIO](https://img.shields.io/badge/MinIO-3_nodes_EC:3-C72E49?logo=minio&logoColor=white)
![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Trino](https://img.shields.io/badge/Trino-484-DD00A1?logo=trino&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.10-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white)
![Grafana](https://img.shields.io/badge/Prometheus_+_Grafana-observability-F46800?logo=grafana&logoColor=white)

**[📄 Report (PDF)](docs/report/CSC5355_AtlasShop_CDC_Lakehouse_Report.pdf)** ·
**[🎬 Demo video](https://www.youtube.com/watch?v=aPq7HAf1WR8)** ·
**[🧭 Runbook](docs/04_runbook.md)** ·
**[🧠 75 design decisions](docs/02_design_decisions.md)** ·
**[✅ Test matrix](docs/03_test_matrix.md)**

</div>

---

Every INSERT, UPDATE and DELETE made in a replicated PostgreSQL database is captured from the write-ahead log,
streamed through a three-broker Kafka cluster and committed **exactly once** into Apache Iceberg tables on a
three-node MinIO cluster. Spark turns this change log into a clean current-state **Silver** layer, dbt on Trino builds
an analytics-ready **Gold** star schema, Airflow runs everything, and Prometheus + Grafana watch it.
The whole platform (27 containers) starts from **one `docker compose` file**.

<div align="center">

| ⚡ End-to-end latency | ✅ Exactly-once | 🛡️ Single-node failures survived | 🧪 End-to-end test |
|:---:|:---:|:---:|:---:|
| **113 s** from COMMIT to Gold | **2,086,848** events verified | DB primary · Kafka broker · MinIO node · Connect worker | **20 / 20** checks passed |

</div>

## Contents

- [Architecture](#architecture)
- [How data flows](#how-data-flows)
- [Course concepts and where we implemented them](#course-concepts-and-where-we-implemented-them)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started)
- [Web interfaces](#web-interfaces)
- [Tour of the platform (with screenshots)](#tour-of-the-platform)
- [Testing and results](#testing-and-results)
- [Limitations](#limitations)
- [Documentation](#documentation)
- [Team](#team)

## Architecture

![Architecture of the AtlasShop CDC lakehouse](docs/architecture/architecture.png)

The red path is the change stream (from the PostgreSQL WAL to Bronze), the blue path is derived data
(Bronze → Silver → Gold). Everything runs on one Docker network, `lakehouse-net`.

| Layer | Technology | Replication / fault tolerance | Partitioning |
|---|---|---|---|
| Source OLTP | PostgreSQL 17, 1 primary + 2 hot standbys | async streaming, 1 slot per replica, PG17 failover slot for CDC, `pg_rewind` rejoin | monthly RANGE on `order_ts` |
| Change capture | Debezium 3.0 (`pgoutput`) on 2 Kafka Connect workers | tasks move to the surviving worker | – |
| Streaming | Kafka 3.9, 3 KRaft nodes | RF 3, `min.insync.replicas=2`, `acks=all`, no unclean election | 6 partitions per topic, key = primary key |
| Lake ingestion | Iceberg Kafka sink 1.10, 3 tasks | exactly-once: data files + offsets in one atomic commit every 60 s | – |
| Object storage | MinIO, 3 nodes × 2 drives + nginx load balancer | erasure coding EC:3 (survives 1 node down) | objects sharded over 6 drives |
| Table format | Apache Iceberg v2 (Parquet + ZSTD), REST catalog on PostgreSQL | catalog inherits PostgreSQL replication | hidden `months(order_ts)` |
| Processing | Spark 3.5 standalone (2 workers) | idempotent MERGE, Airflow retries | – |
| Analytics | Trino 484 + dbt 1.10 (7 models, 25 tests) | quality gate before every Gold build | Gold facts by month |
| Orchestration | Airflow 3.4 (3 DAGs, data-aware scheduling) | metadata DB in the replicated cluster | – |
| Observability | Prometheus 3, Grafana 13, custom exporter | 15 alert rules | – |

## How data flows

```mermaid
flowchart LR
    G([data generator<br/>5 tx/s]) --> P[(PostgreSQL 17<br/>primary + 2 replicas)]
    P -- WAL / pgoutput --> D[Debezium<br/>Kafka Connect x2]
    D --> K[[Kafka x3<br/>RF 3 · 6 partitions]]
    K --> S[Iceberg sink<br/>commit every 60 s]
    S --> B[(Bronze<br/>change log)]
    B -- Spark MERGE<br/>every 15 min --> SV[(Silver<br/>current state)]
    SV -- dbt on Trino<br/>asset-triggered --> GD[(Gold<br/>star schema)]
    GD --> T{{Trino SQL<br/>+ time travel}}
    subgraph lake [MinIO x3 · Iceberg tables]
      B
      SV
      GD
    end
```

| Layer | What it holds | Written by |
|---|---|---|
| **Bronze** `bronze.*` | append-only change log: every insert, update and delete, plus `_cdc` (op, Kafka offset, timestamp) | Iceberg Kafka sink |
| **Silver** `silver.*` | current state of each table, one row per key, deletes applied, typed timestamps | `spark/jobs/silver_merge.py` |
| **Gold** `gold.*` | `fct_orders`, `dim_customers`, `dim_products`, daily / monthly / region-segment / payment aggregates | dbt models in `dbt/models/marts` |

## Course concepts and where we implemented them

| Concept (textbook chapter) | Where to see it |
|---|---|
| Replication, leader failover (Ch. 5) | [`pg_failover.ps1`](scripts/pg_failover.ps1), [`pg_rejoin.ps1`](scripts/pg_rejoin.ps1), multi-host libpq in the generator |
| Partitioning (Ch. 6) | monthly partitions in [`postgres/init`](postgres/init), keyed Kafka topics, Iceberg `months(order_ts)` |
| Column-oriented storage, compaction (Ch. 3) | Parquet + ZSTD, [`lake_maintenance.py`](spark/jobs/lake_maintenance.py) |
| Encoding and evolution (Ch. 4) | JSON with schema in Kafka, sink schema evolution, Parquet in the lake |
| Atomic commit, exactly-once (Ch. 7, 11) | sink commit of files + offsets, [`cdc_verify.ps1`](scripts/cdc_verify.ps1) |
| Consensus (Ch. 9) | Kafka KRaft (Raft quorum of 3 controllers) |
| Erasure coding vs replication | MinIO EC:3, [`minio_failover.ps1`](scripts/minio_failover.ps1) |
| Change data capture, event sourcing (Ch. 11) | Debezium + Bronze change log |
| Batch processing, idempotence (Ch. 10, 12) | incremental idempotent [`silver_merge.py`](spark/jobs/silver_merge.py) |
| Data-aware orchestration | Airflow assets in [`airflow/dags`](airflow/dags) |

## Repository structure

```
csc5355-lakehouse/
├── docker-compose.yml          # all 27 services on one network (lakehouse-net)
├── .env.example                # pinned versions + dev credentials (copy to .env)
├── postgres/                   # schema, partitions, roles, CDC publication, replica bootstrap
├── data-generator/             # Python workload: 12-month backfill + live stream
├── kafka/                      # broker configuration
├── kafka-connect/              # Connect image (Debezium + Iceberg sink) and connector configs
├── minio/                      # nginx load balancer, least-privilege policy
├── iceberg-catalog/            # REST catalog configuration
├── spark/jobs/                 # silver_merge.py, lake_maintenance.py, bronze_inspect.py
├── trino/                      # catalog + saved analytics queries
├── dbt/                        # Gold models, macros, data tests
├── airflow/dags/               # bronze_to_silver, silver_to_gold, maintenance
├── monitoring/                 # Prometheus, 15 alert rules, Grafana dashboard, custom exporter
├── scripts/                    # status, failover, verification and end-to-end test scripts (PowerShell)
└── docs/
    ├── report/                 # final report (PDF)
    ├── architecture/           # architecture diagram (+ the Python source of the diagram)
    ├── images/                 # screenshots used in this README
    ├── e2e/                    # reports written by e2e_test.ps1
    ├── 01_project_definition.md
    ├── 02_design_decisions.md  # 75 decisions with alternatives and trade-offs
    ├── 03_test_matrix.md       # every test and its result
    └── 04_runbook.md           # every component, step by step
```

## Getting started

### Prerequisites

| Item | Requirement |
|---|---|
| OS | Windows 11 with WSL2 (scripts are PowerShell 5.1); Linux/macOS work for the compose stack |
| Docker Desktop | Compose v2, **26 GB of memory** for the full stack (`.wslconfig`: `memory=26GB`) |
| Disk | 30 GB free |
| Free ports | 5432-5434, 29092-29094, 8085, 9000-9001, 8181, 18083-18084, 8088, 8090-8092, 8080, 9090, 3000, 9500 |

### First start on a new machine

```powershell
git clone https://github.com/oussamaUks/csc5355-lakehouse.git
cd csc5355-lakehouse
copy .env.example .env                                   # dev defaults; .env is git-ignored
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned      # once, to allow the scripts

# 1. Source database + 12 months of history (~10-15 min)
docker compose up -d pg-primary pg-replica1 pg-replica2
docker compose --profile workload run --rm generator backfill

# 2. Kafka + object storage + catalog
docker compose up -d kafka1 kafka2 kafka3 kafka-ui minio1 minio2 minio3 minio-lb
.\scripts\minio_service_users.ps1                        # least-privilege MinIO accounts
docker compose up -d iceberg-rest
.\scripts\iceberg_init.ps1                               # bucket + bronze/silver/gold namespaces

# 3. CDC: Kafka Connect, Debezium source, Iceberg sink, then the live workload
docker compose build connect1 connect2
docker compose up -d connect1 connect2
.\scripts\connect_register.ps1
docker compose --profile workload up -d generator

# 4. Processing, analytics, orchestration, monitoring
docker compose build spark-master airflow
docker compose --profile tools build dbt
docker compose up -d spark-master spark-worker1 spark-worker2 trino docker-proxy dbt-worker airflow
docker compose up -d --build lakehouse-exporter kafka-exporter prometheus grafana

# 5. Check everything, then prove the whole chain
.\scripts\monitoring_status.ps1
.\scripts\airflow_status.ps1                             # also prints the Airflow admin password
.\scripts\e2e_test.ps1
```

After the first start, `docker compose --profile workload up -d` starts everything in the right order, and the
containers restart by themselves after a reboot. The [runbook](docs/04_runbook.md) details every component.

## Web interfaces

| Service | URL | Login |
|---|---|---|
| Grafana dashboard *AtlasShop CDC Lakehouse* | http://localhost:3000 | `admin` / `grafana_admin_pw` |
| Airflow | http://localhost:8080 | `admin` / printed by `airflow_status.ps1` |
| Kafka UI (brokers, topics, Connect) | http://localhost:8085 | – |
| MinIO Console | http://localhost:9001 | `minio_admin` / `minio_admin_pw` |
| Spark master | http://localhost:8090 | – |
| Trino | http://localhost:8088 | any user name |
| Prometheus alerts | http://localhost:9090/alerts | – |
| Iceberg REST catalog | http://localhost:8181/v1/namespaces | – |
| Kafka Connect REST | http://localhost:18083/connectors | – |

All credentials are development defaults from `.env.example`.

## Tour of the platform

### 1. PostgreSQL: replication, partitioning, failover

One primary and two hot standbys, streaming with 0 bytes of lag. `orders` and `order_items` are split into
monthly partitions. `pg_failover.ps1` kills the primary and promotes a replica; `pg_rejoin.ps1` uses `pg_rewind` to
bring the old primary back as a replica, with no reset.

<p align="center"><img src="docs/images/01_pg_status_replication.png" width="70%" alt="pg_status.ps1: one primary, two replicas, 0 bytes of lag"></p>

<details><summary>Rejoin of a failed primary with <code>pg_rewind</code></summary>
<p align="center"><img src="docs/images/02_pg_rejoin_pg_rewind.png" width="85%"></p>
</details>

### 2. Kafka: three brokers without ZooKeeper

Three KRaft nodes form a Raft quorum. Each CDC topic has 6 partitions with 3 replicas, and `acks=all` writes
need 2 in-sync copies: one broker can fail with no loss, and with two down, writes are refused rather than risked.

<p align="center"><img src="docs/images/03_kafka_ui_brokers.png" width="85%" alt="Kafka UI with three brokers"></p>

<details><summary>Broker failover test: writes continue, no message lost</summary>
<p align="center"><img src="docs/images/04_kafka_broker_failover.png" width="85%"></p>
</details>

### 3. MinIO and Iceberg: the lakehouse storage

Three MinIO nodes with six drives and erasure coding EC:3, behind an nginx load balancer. Each service has its
own MinIO account limited to the `warehouse` bucket. The Iceberg REST catalog keeps its state in PostgreSQL.

<p align="center"><img src="docs/images/05_minio_6_drives_ec3.png" width="75%" alt="MinIO status: 6 drives online"></p>

### 4. CDC: Debezium and the exactly-once Iceberg sink

Debezium publishes one topic per table; the Iceberg sink writes them into Bronze and commits data files and
Kafka offsets together every 60 seconds. An INSERT reaches Kafka in under a second, and the exactly-once check
compares every topic with its Bronze table.

<p align="center">
<img src="docs/images/06_kafka_ui_cdc_topics.png" width="49%" alt="CDC topics in Kafka UI">
<img src="docs/images/08_cdc_trace_exactly_once.png" width="40%" alt="CDC latency and exactly-once check">
</p>

The Debezium slot is a PostgreSQL 17 **failover slot**, synchronised to both replicas. When we crash the primary
during CDC, Debezium continues on the promoted replica **without a new snapshot**, and the exactly-once check still passes.

<details><summary>CDC across a database failover</summary>
<p align="center">
<img src="docs/images/07_connect_status_slots.png" width="49%">
<img src="docs/images/09_cdc_during_pg_failover.png" width="49%">
</p>
<p align="center"><img src="docs/images/10_exactly_once_after_failover.png" width="70%"></p>
</details>

### 5. Spark: Bronze to Silver

An incremental, idempotent `MERGE`: each run reads only the new Bronze snapshots, keeps the last event per key by
Kafka offset, and applies inserts, updates and deletes. Silver is then compared with PostgreSQL, row by row and by
checksum.

<p align="center"><img src="docs/images/12_silver_merge_incremental.png" width="65%" alt="Incremental Silver merge summary"></p>

<p align="center">
<img src="docs/images/13_silver_verify_identical.png" width="45%" alt="Silver identical to PostgreSQL">
<img src="docs/images/14_minio_silver_month_partitions.png" width="52%" alt="Silver orders stored by month in MinIO">
</p>

<details><summary>Spark master UI and nightly compaction</summary>
<p align="center"><img src="docs/images/11_spark_master_ui.png" width="85%"></p>
<p align="center"><img src="docs/images/21_maintenance_compaction.png" width="75%"></p>
</details>

### 6. dbt and Trino: Gold layer and analytics

Seven Gold models with 25 data tests, including a reconciliation of Gold revenue against Silver. Trino answers
analytical questions over different periods and can query any earlier version of a table (time travel).

<p align="center">
<img src="docs/images/15_dbt_build_pass.png" width="49%" alt="dbt build PASS=32">
<img src="docs/images/18_dbt_lineage.png" width="49%" alt="dbt lineage graph">
</p>

<details><summary>Analytics queries and Gold time travel</summary>
<p align="center"><img src="docs/images/16_trino_analytics_queries.png" width="85%"></p>
<p align="center"><img src="docs/images/17_gold_time_travel.png" width="85%"></p>
</details>

### 7. Airflow: orchestration with data-aware scheduling

| DAG | Schedule | What it does |
|---|---|---|
| `lakehouse_bronze_to_silver` | every 15 min | preflight (connectors, Spark, catalog; restarts a failed connector task) → Spark merge → updates the Silver asset |
| `lakehouse_silver_to_gold` | **when the Silver asset changes** | dbt source tests (quality gate) → `dbt run` → Gold tests → publish KPIs |
| `lakehouse_maintenance` | nightly 03:17 | compaction and snapshot expiry of Bronze, Silver and Gold |

<p align="center"><img src="docs/images/20_airflow_silver_asset.png" width="85%" alt="Airflow Silver asset linking the two pipelines"></p>

<details><summary>Scheduled Silver runs, each followed by an asset-triggered Gold run</summary>
<p align="center"><img src="docs/images/19_airflow_scheduled_then_asset_triggered.png" width="85%"></p>
</details>

### 8. Observability: Prometheus and Grafana

A custom exporter publishes pipeline metrics (replication and slot lag, connector state, Iceberg files, Silver and
Gold freshness, Airflow results). Fifteen alert rules watch both the infrastructure and the freshness of the data.

<p align="center"><img src="docs/images/22_grafana_dashboard.png" width="85%" alt="Grafana dashboard"></p>

<details><summary>Alert demo: a Kafka broker stopped, the alert fires, CDC keeps flowing</summary>
<p align="center"><img src="docs/images/23_alert_kafka_broker_down.png" width="85%"></p>
</details>

## Testing and results

### End-to-end test

`scripts/e2e_test.ps1` runs on the **live** system while the generator keeps writing. It inserts a customer and
two orders, then updates one order and deletes the other, and follows them through every layer, checking the
values and timing every hop.

<p align="center"><img src="docs/images/25_e2e_summary_20_of_20.png" width="80%" alt="End-to-end test summary: 20 of 20 checks passed"></p>

| Hop (after the PostgreSQL COMMIT) | Measured |
|---|---|
| → Kafka (Debezium) | 0.2 – 0.6 s |
| → Bronze (next 60 s sink commit) | 14.5 – 56.9 s |
| → Silver (Spark MERGE through Airflow) | 89.6 s |
| → **Gold** (asset-triggered dbt) | **112.7 s** |

### Fault injection

| Failure injected (with the workload running) | Result |
|---|---|
| PostgreSQL primary killed | replica promoted, writes continue, old primary rewound and rejoined |
| Primary killed **while CDC streams** | Debezium resumes from the failover slot, no re-snapshot, still exactly-once |
| Kafka broker killed | writes continue, 2,000 test messages, none lost |
| MinIO node killed | same SHA-256 on read, new writes accepted, healing after restart |
| Kafka Connect worker killed | tasks move to the other worker |
| Unplanned laptop power-off | everything restarted by itself; 2,086,848 events still exactly-once |

### Performance

| Benchmark | Result |
|---|---|
| Kafka producer, `acks=all`, RF 3, 1 KB records | 68,894 records/s (67 MB/s), p99 490 ms |
| Kafka producer `acks=1` / consumer | 78,003 records/s / 116,178 msg/s |
| Bronze compaction | ~190 files → 1 per table, same records |
| Alert detection (broker down) | about 80 s |

Every test, with the script that runs it, is listed in the [test matrix](docs/03_test_matrix.md).

## Limitations

- **One machine.** All "nodes" are containers on one laptop: replication protects against process failures, not machine loss.
- **Scripted failover.** PostgreSQL promotion is triggered by our scripts, not by Patroni; asynchronous replication can lose the last transactions.
- **Batch-bound freshness.** Bronze is near real time, but Silver runs every 15 min (worst case about 17 min to Gold).
- **Development security.** No TLS, Trino without authentication, dev credentials in `.env`.
- **Tests are scripts.** No pytest unit tests; correctness is tested by scripts, dbt tests and the end-to-end test.

## Documentation

| Document | Content |
|---|---|
| [Report (PDF)](docs/report/CSC5355_AtlasShop_CDC_Lakehouse_Report.pdf) | design, implementation, tests and limitations, with screenshots |
| [Demo video](https://www.youtube.com/watch?v=aPq7HAf1WR8) | the running platform, including the failure demos |
| [Runbook](docs/04_runbook.md) | commands to build, start, check and break each component |
| [Design decisions](docs/02_design_decisions.md) | 75 decisions with alternatives, reasons and textbook concepts |
| [Test matrix](docs/03_test_matrix.md) | every test and its result |
| [Project definition](docs/01_project_definition.md) | business case, functional and non-functional requirements |

## Team

| Member | GitHub |
|---|---|
| **Oussama Oukkassou** | [@oussamaUks](https://github.com/oussamaUks) |
| **Mohammed Amine Rourrou** | |

Course CSC5355, Al Akhawayn University in Ifrane, December 2026.
