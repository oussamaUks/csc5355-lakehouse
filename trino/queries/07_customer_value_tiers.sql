-- Customer value tiers (quartiles of lifetime value)
SELECT value_tier, count(*) AS customers, round(avg(lifetime_value), 2) AS avg_ltv,
       sum(lifetime_value) AS total_ltv, round(avg(orders), 1) AS avg_orders
FROM lake.gold.dim_customers
GROUP BY value_tier
ORDER BY avg_ltv DESC
;
