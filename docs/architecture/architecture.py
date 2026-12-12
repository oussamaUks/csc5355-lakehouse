"""Architecture diagram of the CSC5355 CDC lakehouse, drawn with the open-source `diagrams`
library (mingrammer/diagrams). The product icons come from that library's own icon set.
Render:  .\\scripts\\make_diagram.ps1   ->  docs/architecture/architecture.png and .pdf
"""
import importlib

from diagrams import Cluster, Diagram, Edge


def icon(label, *candidates):
    """first icon class that exists in the installed diagrams version, else a generic box"""
    for path in candidates + ("diagrams.generic.compute.Rack",):
        mod, cls = path.rsplit(".", 1)
        try:
            return getattr(importlib.import_module(mod), cls)(label)
        except (ImportError, AttributeError):
            continue


GRAPH = {"dpi": "220", "fontsize": "30", "fontname": "DejaVu Sans Bold", "pad": "0.6",
         "nodesep": "0.55", "ranksep": "1.1", "splines": "spline", "labelloc": "t"}
NODE = {"fontsize": "13", "fontname": "DejaVu Sans"}
CLUSTER = {"fontsize": "15", "fontname": "DejaVu Sans Bold", "margin": "18"}

repl = dict(color="#2e7d32", style="dashed")
cdc = dict(color="#c62828", penwidth="2.2")
data = dict(color="#1565c0", penwidth="2.0")
meta = dict(color="#6a1b9a", style="dotted")
orch = dict(color="#ef6c00", style="dashed")
mon = dict(color="#757575", style="dotted")

with Diagram("AtlasShop CDC Lakehouse  -  CSC5355", filename="architecture", outformat=["png", "pdf"],
             show=False, direction="LR", graph_attr=GRAPH, node_attr=NODE):

    gen = icon("data-generator\n(Python, ~5 tx/s)", "diagrams.programming.language.Python")
    analyst = icon("Analyst\n(SQL, BI)", "diagrams.onprem.client.User")

    with Cluster("1. OLTP source - PostgreSQL 17\nmonthly RANGE partitions", graph_attr=CLUSTER):
        pg1 = icon("pg-primary\nread-write", "diagrams.onprem.database.PostgreSQL")
        with Cluster("hot standbys", graph_attr=CLUSTER):
            pg2 = icon("pg-replica1", "diagrams.onprem.database.PostgreSQL")
            pg3 = icon("pg-replica2", "diagrams.onprem.database.PostgreSQL")

    with Cluster("2. Kafka Connect (2 workers)", graph_attr=CLUSTER):
        dbz = icon("Debezium source\npgoutput + PG17\nfailover slot", "diagrams.onprem.queue.Kafka")
        sink = icon("Iceberg sink\nexactly-once\ncommit 60 s", "diagrams.onprem.queue.Kafka")

    with Cluster("3. Kafka 3.9 (KRaft)\n3 brokers, RF=3, min ISR=2", graph_attr=CLUSTER):
        kafka = [icon(f"kafka{i}", "diagrams.onprem.queue.Kafka") for i in (1, 2, 3)]

    with Cluster("4. Lakehouse storage", graph_attr=CLUSTER):
        catalog = icon("Iceberg REST\ncatalog (JDBC)", "diagrams.onprem.database.PostgreSQL")
        lb = icon("minio-lb\nnginx", "diagrams.onprem.network.Nginx")
        with Cluster("MinIO - 3 nodes x 2 drives, erasure coding EC:3", graph_attr=CLUSTER):
            minio = [icon(f"minio{i}", "diagrams.onprem.storage.Minio", "diagrams.onprem.storage.MinIO",
                          "diagrams.saas.storage.Minio", "diagrams.generic.storage.Storage") for i in (1, 2, 3)]
        with Cluster("Apache Iceberg tables (Parquet + zstd)", graph_attr=CLUSTER):
            bronze = icon("BRONZE\nappend-only CDC log", "diagrams.generic.storage.Storage")
            silver = icon("SILVER\ncurrent state\npartitioned by month", "diagrams.generic.storage.Storage")
            gold = icon("GOLD\nfacts, dims, KPIs", "diagrams.generic.storage.Storage")

    with Cluster("5. Processing & serving", graph_attr=CLUSTER):
        spark = icon("Spark 3.5\nmaster + 2 workers\nMERGE, compaction", "diagrams.onprem.analytics.Spark")
        dbt = icon("dbt\n7 models, 25 tests", "diagrams.onprem.analytics.Dbt")
        trino = icon("Trino 484\nSQL, time travel", "diagrams.onprem.analytics.Trino", "diagrams.onprem.analytics.Presto")

    with Cluster("6. Orchestration", graph_attr=CLUSTER):
        airflow = icon("Airflow\nDAGs", "diagrams.onprem.workflow.Airflow")

    with Cluster("7. Observability", graph_attr=CLUSTER):
        prom = icon("Prometheus", "diagrams.onprem.monitoring.Prometheus")
        graf = icon("Grafana", "diagrams.onprem.monitoring.Grafana")

    # OLTP + replication
    gen >> Edge(label="INSERT / UPDATE / DELETE\nmulti-host, auto-reconnect") >> pg1
    pg1 >> Edge(label="streaming replication\nphysical slots, pg_rewind", **repl) >> [pg2, pg3]

    # CDC path
    pg1 >> Edge(label="logical decoding (WAL)", **cdc) >> dbz
    dbz >> Edge(label="atlasshop.shop.*\n6 partitions, lz4", **cdc) >> kafka[1]
    kafka[1] >> Edge(**cdc) >> sink
    sink >> Edge(label="append (Parquet)", **data) >> bronze

    # lakehouse layers
    bronze >> Edge(label="incremental read", **data) >> spark
    spark >> Edge(label="MERGE INTO", **data) >> silver
    silver >> Edge(label="SQL", **data) >> trino
    dbt >> Edge(label="models + tests", **data) >> trino
    trino >> Edge(label="CREATE OR REPLACE", **data) >> gold
    analyst >> Edge(label="analytics", **data) >> trino

    # metadata + object storage
    for n in (sink, spark, trino):
        n >> Edge(**meta) >> catalog
    gold >> Edge(label="S3 API", **meta) >> lb
    lb >> Edge(**meta) >> minio

    # orchestration + monitoring
    airflow >> Edge(label="schedules", **orch) >> [spark, dbt]
    prom >> Edge(label="scrape metrics", **mon) >> [pg1, kafka[0], lb, spark]
    graf >> Edge(**mon) >> prom
