-- Monthly revenue with month-over-month growth and year-to-date running total (window functions)
with m as (
    select order_month,
           count_if(is_revenue)                                   as revenue_orders,
           sum(case when is_revenue then total_amount else 0 end) as revenue,
           count(distinct customer_id)                            as customers,
           cast(round(100.0 * count_if(status = 'cancelled') / count(*), 2) as decimal(5,2)) as cancel_rate_pct
    from {{ ref('fct_orders') }}
    group by order_month
)
select order_month, revenue_orders, revenue, customers, cancel_rate_pct,
       lag(revenue) over (order by order_month)                                    as revenue_prev_month,
       round(100.0 * (revenue - lag(revenue) over (order by order_month))
             / nullif(lag(revenue) over (order by order_month), 0), 2)            as mom_growth_pct,
       sum(revenue) over (partition by year(order_month) order by order_month)     as revenue_ytd
from m
