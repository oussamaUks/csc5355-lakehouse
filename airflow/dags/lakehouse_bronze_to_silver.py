"""
### Bronze -> Silver (every 15 minutes)

1. **preflight** - the CDC pipeline is healthy: both Kafka Connect connectors and all their tasks
   are RUNNING (a FAILED task is restarted automatically once), the Spark master is ALIVE with
   workers, the Iceberg REST catalog answers.
2. **silver_merge** - Spark job `silver_merge.py`: incremental read of the new Bronze snapshots,
   deduplication by Kafka offset, idempotent `MERGE INTO` Silver. Runs in pool `spark_cluster`
   (one Spark job at a time). Its outlet is the **Silver asset**, which triggers
   `lakehouse_silver_to_gold` (data-aware scheduling).
"""
import time
from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, task

import lakehouse_ops as ops

SILVER = Asset("iceberg://lake/silver")

default_args = {
    "owner": "oukkassou",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="lakehouse_bronze_to_silver",
    schedule="*/15 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=30),
    tags=["lakehouse", "silver", "spark"],
    doc_md=__doc__,
)
def lakehouse_bronze_to_silver():

    @task(execution_timeout=timedelta(minutes=3))
    def preflight():
        report = []
        for name in ops.CONNECTORS:
            base, st = ops.connector_status(name)
            if not ops.is_running(st):
                # self-healing: restart only the failed parts, then check again
                ops.http_json(f"{base}/connectors/{name}/restart?includeTasks=true&onlyFailed=true", method="POST")
                time.sleep(20)
                base, st = ops.connector_status(name)
                if not ops.is_running(st):
                    raise RuntimeError(f"connector {name} is not RUNNING after a restart: {st}")
                report.append(f"{name}: restarted -> RUNNING")
            else:
                report.append(f"{name}: RUNNING ({len(st['tasks'])} tasks)")
        spark = ops.http_json("http://spark-master:8080/json/")
        if spark.get("status") != "ALIVE" or spark.get("aliveworkers", 0) < 1:
            raise RuntimeError(f"Spark master not ready: status={spark.get('status')} workers={spark.get('aliveworkers')}")
        report.append(f"spark: ALIVE, {spark['aliveworkers']} workers, {spark['cores']} cores")
        ops.http_json("http://iceberg-rest:8181/v1/config")
        report.append("iceberg catalog: OK")
        for line in report:
            print(line)
        return report

    @task(pool="spark_cluster", outlets=[SILVER], execution_timeout=timedelta(minutes=20))
    def silver_merge():
        return ops.spark_job("silver_merge.py")

    preflight() >> silver_merge()


lakehouse_bronze_to_silver()
