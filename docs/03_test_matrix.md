# Test matrix

Every test of the platform: what it proves, how to run it, and the result observed on `DESKTOP-AQ6FJHF`
(Docker Desktop, 26 GB for the containers). All scripts run from the project root in Windows PowerShell 5.1.

## 1. Correctness of the data

| # | Test | Script | Proves | Result |
|---|---|---|---|---|
| C1 | CDC latency | `cdc_trace.ps1` | an INSERT reaches Kafka in about 1 s and an Iceberg commit within the 60 s commit interval | PASS |
| C2 | Exactly-once delivery | `cdc_verify.ps1 -Pause` | events in Kafka = rows in Bronze, per table, with the workload paused | **EXACT**, also after an unplanned power-off: 2,086,848 events (customers 72,260, products 8,595, orders 558,249, order_items 1,153,850, payments 293,894) |
| C3 | Silver = source | `silver_verify.ps1 -Pause` | Silver equals PostgreSQL in row counts **and** checksums of frequently-updated columns | IDENTICAL on the 5 tables |
| C4 | Gold quality | `dbt.ps1 build` / Airflow Gold DAG | unique, not_null, accepted_values, relationships, Gold revenue = Silver revenue, order total = sum of its lines | PASS=32, ERROR=0 |
| C5 | Time travel | `trino_time_travel.ps1` | `FOR VERSION / TIMESTAMP AS OF` on Silver and Gold; one Gold snapshot per dbt run | PASS |
| C6 | **End to end** | **`e2e_test.ps1`** | INSERT, UPDATE and DELETE travel PostgreSQL -> Kafka -> Bronze -> Silver -> Gold with the right values, under live load, through Airflow; Gold time travel shows the previous version | see `docs/e2e/` |

## 2. Fault tolerance (fault injection)

| # | Failure injected | Script | Expected behaviour | Result |
|---|---|---|---|---|
| F1 | PostgreSQL primary killed | `pg_failover.ps1` | replica1 promoted, writes accepted on the new primary, generator reconnects (multi-host libpq) | PASS |
| F2 | Old primary rejoins | `pg_rejoin.ps1` | `pg_rewind` (diverged WAL), old primary comes back as a replica: 1 primary + 2 replicas | PASS |
| F3 | Primary killed **while CDC streams** | `cdc_pg_failover.ps1` | Debezium resumes on the new primary from the PG17 **failover slot**, no re-snapshot, no loss (C2 EXACT afterwards) | PASS |
| F4 | Kafka broker killed | `kafka_failover.ps1` | ISR shrinks, writes still accepted (RF 3, min ISR 2), 2,000 messages without loss, broker rejoins | PASS |
| F5 | Below min ISR | `kafka_failover.ps1 -MinIsrDemo` | with 2 brokers down, `acks=all` writes are **rejected** (consistency over availability) | PASS |
| F6 | MinIO node killed | `minio_failover.ps1` | same SHA-256 on read, new write accepted (EC:3 on 6 drives), healing after restart | PASS |
| F7 | Kafka Connect worker killed | `connect_failover.ps1` | tasks rebalanced to the surviving worker, CDC continues | PASS |
| F8 | Unplanned power-off of the laptop | (real event) | every container restarts by itself, C2 still EXACT | PASS |
| F9 | Laptop sleep | `airflow_status.ps1`, `connect_status.ps1` | connectors RUNNING (preflight restarts a FAILED task once), DAGs succeed | PASS |
| F10 | Alerting | `monitoring_alert_demo.ps1` | broker stopped -> `KafkaBrokerDown` firing about 80 s later, Grafana red; after restart `KafkaUnderReplicatedPartitions` while catching up, then green; CDC never stops | PASS |

## 3. Security

| # | Test | Script | Result |
|---|---|---|---|
| S1 | Least-privilege object storage | `minio_service_users.ps1` | each service account is limited to the `warehouse` bucket: Access Denied elsewhere |
| S2 | Read-only monitoring | `monitoring_init_db.ps1` | role `monitor` in `pg_monitor`: reads statistics, cannot read table data |
| S3 | Docker API exposure | compose `docker-proxy` | Airflow can only inspect and exec, only in 3 allow-listed containers |

## 4. Performance

| # | Test | Script | Result |
|---|---|---|---|
| P1 | Kafka throughput | `kafka_perf.ps1` | producer and consumer records/s with `acks=all` on RF 3 |
| P2 | Partition pruning | `trino_query.ps1` (query 09) | a one-month query reads one partition of `fct_orders` |
| P3 | Compaction | `lake_maintenance.py` / maintenance DAG | Bronze ~1,100 files -> 1–4 per table, snapshots 426 -> 20, same record count |
