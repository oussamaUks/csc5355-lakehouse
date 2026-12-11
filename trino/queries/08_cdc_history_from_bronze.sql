-- The Bronze change log keeps every version of a row: orders with the most changes
SELECT order_id,
       count(*) AS change_events,
       array_join(array_agg(_cdc.op || ':' || coalesce(status, '-') ORDER BY _cdc."offset"), ' -> ') AS history
FROM lake.bronze.orders
GROUP BY order_id
ORDER BY change_events DESC, order_id DESC
LIMIT 5
;
