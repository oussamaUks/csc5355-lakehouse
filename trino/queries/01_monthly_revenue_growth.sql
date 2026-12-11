-- Monthly revenue, month-over-month growth and year-to-date (Gold, built by dbt)
SELECT order_month, revenue_orders, revenue, mom_growth_pct, revenue_ytd, cancel_rate_pct
FROM lake.gold.agg_monthly_sales
ORDER BY order_month
;
