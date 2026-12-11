-- Reconciliation: total revenue in Gold (daily aggregate) must equal the revenue computed
-- directly from Silver orders. Returns a row (= test failure) only if they differ.
with gold as (
    select sum(revenue) as revenue from {{ ref('agg_daily_sales') }}
),
silver as (
    select sum(total_amount) as revenue from {{ source('silver', 'orders') }}
    where {{ is_revenue('status') }}
)
select gold.revenue as gold_revenue, silver.revenue as silver_revenue
from gold cross join silver
where abs(coalesce(gold.revenue, 0) - coalesce(silver.revenue, 0)) > 0.01
