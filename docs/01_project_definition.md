# Project Definition (feeds report section 2)

## Business case – AtlasShop

AtlasShop is a (fictional) Moroccan multi-channel retailer selling electronics, home goods,
fashion, beauty, grocery and sports products through a website, a mobile app and physical stores
in 18 cities across 7 regions.

Its operational system is a **PostgreSQL OLTP database** that handles customers, the product
catalog, orders, order lines and payments. Management needs **near-real-time and historical
analytics** (revenue by day/week/month, by region and category, order funnel, cancellation
rate, customer lifetime value, product performance). Running these heavy analytical queries
directly on the OLTP database would slow down checkout and cannot answer questions about
*past states* (e.g. "what was the price of this product last month?").

**Solution:** capture every change in the OLTP database (Change Data Capture), stream it through
Kafka, and land it in an **Apache Iceberg lakehouse on MinIO**. The data is then refined through
a Bronze → Silver → Gold medallion architecture and queried with Trino/dbt. The OLTP system is
not loaded by analytics, every historical change is kept, and analytics are only minutes behind
production.

## Source data model (OLTP, 3NF)

| Table | Key | Volume | Change pattern |
|---|---|---|---|
| `customers` | `customer_id` | ~2k + growing | insert, update (city/segment) |
| `products` | `product_id` | 30 | update (price, stock) |
| `orders` | `(order_id, order_ts)` – RANGE partitioned by month | ~150/day backfill, ~2/s live | insert, status updates, cancel, delete |
| `order_items` | `(order_item_id, order_ts)` – RANGE partitioned by month | 1–4 per order | insert, cascade delete |
| `payments` | `payment_id` | ≤1 per order | insert, refund update, cascade delete |

Order lifecycle: `pending → paid → shipped → delivered`, or `→ cancelled` (with a payment refund).

## Functional requirements

| ID | Requirement |
|---|---|
| FR1 | Capture every INSERT, UPDATE and DELETE on the 5 source tables, including an initial snapshot of existing rows. |
| FR2 | Stream change events through a Kafka cluster, one topic per table, keyed by primary key. |
| FR3 | Write change events to Iceberg tables (Parquet files on MinIO) with the Iceberg Kafka sink connector. |
| FR4 | Keep a raw, append-only Bronze layer containing the full change history (op type, source timestamp, Kafka offset). |
| FR5 | Build a Silver layer holding the cleaned, deduplicated **current state** of each entity (deletes applied). |
| FR6 | Build Gold analytical tables: daily/weekly/monthly revenue, revenue by region and category, order funnel and cancellation rate, customer LTV/RFM, product performance. |
| FR7 | Orchestrate ingestion monitoring, transformations, tests and table maintenance with Airflow DAGs. |
| FR8 | Let analysts run ad-hoc SQL (Trino) including **time travel** on Iceberg snapshots. |
| FR9 | Implement transformations and data-quality tests as a dbt project. |

## Non-functional requirements

| ID | Category | Requirement / target |
|---|---|---|
| NFR1 | Freshness | Change visible in Bronze ≤ 2 min, in Gold ≤ 1 scheduled cycle (≤ 1 h). |
| NFR2 | Delivery guarantee | Exactly-once from Kafka into Iceberg: no duplicates and no losses in Silver, verified by reconciliation against Postgres. |
| NFR3 | Availability / fault tolerance | Survive the loss of 1 Kafka broker, 1 MinIO node, 1 Connect worker, 1 Trino worker, and a Postgres primary (via replica promotion). |
| NFR4 | Durability | Kafka RF = 3 with min.insync.replicas = 2; MinIO erasure coding; Postgres with 2 streaming replicas. |
| NFR5 | Scalability | Horizontal scaling by adding Kafka partitions/brokers, Connect tasks, Spark/Trino workers and MinIO nodes. |
| NFR6 | Storage efficiency | Columnar Parquet with ZSTD compression; target file size 128–256 MB after compaction; small-file count controlled. |
| NFR7 | Schema evolution | Adding a column in Postgres propagates to Iceberg without pipeline downtime. |
| NFR8 | Reproducibility | Whole platform starts from `docker compose up` with pinned image versions; README documents prerequisites and steps. |
| NFR9 | Security (basic) | Least-privilege DB roles (`debezium` read + replication, `shop_app` DML only); credentials in `.env`. |
| NFR10 | Observability | Connector status, consumer lag and DAG runs are visible; failures alert through Airflow. |

## Architecture requirements (from the brief)

PostgreSQL (primary + 2 replicas, CDC) → Kafka (3 brokers) → Iceberg Kafka sink connector →
MinIO (3 nodes, S3) holding Parquet files → Iceberg catalog → medallion Bronze/Silver/Gold →
processing engine (Spark) → dbt → Trino, all orchestrated by Airflow, on one Docker network.
