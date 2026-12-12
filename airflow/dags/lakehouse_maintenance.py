"""
### Table maintenance (nightly, 03:17 UTC)

The Kafka sink commits every 60 s and the Silver MERGE runs every 15 min: without maintenance the
lakehouse accumulates small files, delete files and snapshots (seen after one day: ~12,900 objects
in Bronze). Each task runs `spark/jobs/lake_maintenance.py`:

* **bronze** - compaction (bin-pack), manifest rewrite, snapshot expiry
* **silver** - compaction that also applies merge-on-read delete files, manifests, expiry
* **gold**   - snapshot expiry only (each dbt run already writes fresh, well-sized files)

All three run in pool `spark_cluster`, so they never overlap with a Silver MERGE.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

import lakehouse_ops as ops

default_args = {
    "owner": "oukkassou",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "pool": "spark_cluster",
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    dag_id="lakehouse_maintenance",
    schedule="17 3 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "maintenance", "spark"],
    doc_md=__doc__,
)
def lakehouse_maintenance():

    @task
    def maintain_bronze():
        return ops.spark_job("lake_maintenance.py", "--layer", "bronze")

    @task
    def maintain_silver():
        return ops.spark_job("lake_maintenance.py", "--layer", "silver")

    @task
    def maintain_gold():
        return ops.spark_job("lake_maintenance.py", "--layer", "gold")

    maintain_bronze() >> maintain_silver() >> maintain_gold()


lakehouse_maintenance()
