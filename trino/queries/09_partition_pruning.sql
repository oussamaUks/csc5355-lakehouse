-- Hidden partitioning: Silver orders files per month partition ($partitions metadata table)
SELECT date_add('month', partition.order_ts_month, DATE '1970-01-01') AS month, record_count, file_count,
       round(total_size / 1048576.0, 2) AS size_mb
FROM lake.silver."orders$partitions"
ORDER BY 1
;
