-- Daily KPIs per sales channel
select order_date, channel,
       count(*)                                                   as orders,
       count_if(is_revenue)                                       as revenue_orders,
       count_if(status = 'cancelled')                             as cancelled_orders,
       sum(case when is_revenue then total_amount else 0 end)     as revenue,
       round(avg(case when is_revenue then total_amount end), 2)  as avg_order_value,
       count(distinct customer_id)                                as customers
from {{ ref('fct_orders') }}
group by order_date, channel
