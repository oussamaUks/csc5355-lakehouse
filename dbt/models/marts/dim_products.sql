-- One row per product with units sold and revenue (revenue orders only)
with sold as (
    select i.product_id, sum(i.quantity) as units_sold, sum(i.line_amount) as revenue,
           count(distinct i.order_id) as orders
    from {{ ref('stg_order_items') }} i
    join {{ ref('stg_orders') }} o on o.order_id = i.order_id and o.is_revenue
    group by i.product_id
)
select p.product_id, p.sku, p.product_name, p.category, p.price, p.stock,
       coalesce(s.units_sold, 0) as units_sold, coalesce(s.revenue, 0) as revenue,
       coalesce(s.orders, 0) as orders,
       rank() over (order by coalesce(s.revenue, 0) desc) as revenue_rank
from {{ ref('stg_products') }} p
left join sold s on s.product_id = p.product_id
