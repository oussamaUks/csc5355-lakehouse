-- Revenue by Moroccan region and customer segment, per quarter
select date_trunc('quarter', f.order_date) as quarter, c.region, c.segment,
       count(*) as revenue_orders, sum(f.total_amount) as revenue,
       count(distinct f.customer_id) as customers
from {{ ref('fct_orders') }} f
join {{ ref('dim_customers') }} c on c.customer_id = f.customer_id
where f.is_revenue
group by 1, 2, 3
