-- Top 10 products by revenue
SELECT revenue_rank, sku, product_name, category, units_sold, revenue
FROM lake.gold.dim_products
ORDER BY revenue_rank
LIMIT 10
;
