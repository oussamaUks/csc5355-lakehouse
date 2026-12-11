-- Sliding time window: the last 7 days, revenue per channel (live data from the CDC pipeline)
SELECT order_date,
       sum(revenue) FILTER (WHERE channel = 'web')    AS web,
       sum(revenue) FILTER (WHERE channel = 'mobile') AS mobile,
       sum(revenue) FILTER (WHERE channel = 'store')  AS store,
       sum(revenue)                                   AS total,
       sum(orders)                                    AS orders
FROM lake.gold.agg_daily_sales
WHERE order_date >= current_date - INTERVAL '7' DAY
GROUP BY order_date
ORDER BY order_date
;
