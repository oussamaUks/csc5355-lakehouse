-- Revenue by Moroccan region and customer segment over the last 4 quarters
SELECT region,
       sum(revenue) FILTER (WHERE segment = 'regular') AS regular,
       sum(revenue) FILTER (WHERE segment = 'premium') AS premium,
       sum(revenue) FILTER (WHERE segment = 'vip')     AS vip,
       sum(revenue)                                    AS total
FROM lake.gold.agg_region_segment
WHERE quarter >= date_trunc('quarter', current_date) - INTERVAL '9' MONTH
GROUP BY region
ORDER BY total DESC
;
