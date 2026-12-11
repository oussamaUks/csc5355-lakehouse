-- Quarter over quarter: revenue and growth per quarter (window function over Gold fct_orders)
WITH q AS (
    SELECT date_trunc('quarter', order_date) AS quarter,
           count(*) AS revenue_orders, sum(total_amount) AS revenue
    FROM lake.gold.fct_orders
    WHERE is_revenue
    GROUP BY 1
)
SELECT quarter, revenue_orders, revenue,
       round(100.0 * (revenue - lag(revenue) OVER (ORDER BY quarter))
             / lag(revenue) OVER (ORDER BY quarter), 2) AS qoq_growth_pct
FROM q
ORDER BY quarter
;
