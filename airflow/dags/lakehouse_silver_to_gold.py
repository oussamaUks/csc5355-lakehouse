"""
### Silver -> Gold (data-aware: runs each time Silver is updated)

Scheduled on the **Silver asset**: no clock, it starts when `lakehouse_bronze_to_silver` has
committed a new Silver version.

1. **dbt_source_tests** - quality gate on the input: keys unique / not null, statuses allowed.
   If Silver is wrong, Gold is **not** rebuilt (the previous Gold version stays in place).
   `--indirect-selection cautious`: only tests whose parents are ALL sources; the reconciliation
   test (Gold vs Silver) also reads a Gold model and must run after `dbt_run`, not here.
2. **dbt_run** - rebuilds the 7 Gold models (`CREATE OR REPLACE TABLE`, atomic for readers).
3. **dbt_test** - tests on Gold: keys, relationships, reconciliation Gold revenue = Silver revenue.
4. **publish_kpis** - latest KPIs logged from Trino; outlet = **Gold asset**.
"""
from datetime import timedelta

import pendulum
from airflow.sdk import Asset, dag, task

import lakehouse_ops as ops

SILVER = Asset("iceberg://lake/silver")
GOLD = Asset("iceberg://lake/gold")

default_args = {
    "owner": "oukkassou",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="lakehouse_silver_to_gold",
    schedule=[SILVER],
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=20),
    tags=["lakehouse", "gold", "dbt", "trino"],
    doc_md=__doc__,
)
def lakehouse_silver_to_gold():

    @task(execution_timeout=timedelta(minutes=5))
    def dbt_source_tests():
        return ops.dbt("test", "--select", "source:*", "--indirect-selection", "cautious")

    @task(execution_timeout=timedelta(minutes=10))
    def dbt_run():
        return ops.dbt("run")

    @task(execution_timeout=timedelta(minutes=5))
    def dbt_test():
        # cautious: excludes only the pure source tests; the Gold-vs-Silver reconciliation stays in
        return ops.dbt("test", "--exclude", "source:*", "--indirect-selection", "cautious")

    @task(outlets=[GOLD], execution_timeout=timedelta(minutes=3))
    def publish_kpis():
        return ops.trino_sql(
            "SELECT order_month, revenue_orders, revenue, mom_growth_pct, revenue_ytd "
            "FROM lake.gold.agg_monthly_sales ORDER BY order_month DESC LIMIT 3"
        )

    dbt_source_tests() >> dbt_run() >> dbt_test() >> publish_kpis()


lakehouse_silver_to_gold()
