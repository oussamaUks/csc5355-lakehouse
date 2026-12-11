-- One row per customer with lifetime metrics and a value tier (quartiles of lifetime value)
with stats as (
    select customer_id,
           count(*)                                              as orders,
           count_if(is_revenue)                                  as revenue_orders,
           sum(case when is_revenue then total_amount else 0 end) as lifetime_value,
           min(order_ts)                                         as first_order_ts,
           max(order_ts)                                         as last_order_ts
    from {{ ref('fct_orders') }}
    group by customer_id
)
select c.customer_id, c.customer_name, c.city, c.region, c.segment, c.created_at,
       coalesce(s.orders, 0) as orders, coalesce(s.revenue_orders, 0) as revenue_orders,
       coalesce(s.lifetime_value, 0) as lifetime_value,
       s.first_order_ts, s.last_order_ts,
       case ntile(4) over (order by coalesce(s.lifetime_value, 0) desc)
            when 1 then 'top 25%' when 2 then 'upper-mid' when 3 then 'lower-mid' else 'bottom 25%'
       end as value_tier
from {{ ref('stg_customers') }} c
left join stats s on s.customer_id = c.customer_id
