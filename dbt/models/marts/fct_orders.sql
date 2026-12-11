{{ config(properties={"partitioning": "ARRAY['month(order_ts)']"}) }}
-- One row per order: order facts + item counts + payment. Partitioned by month like Silver.
with items as (
    select order_id, count(*) as items, sum(quantity) as units, sum(line_amount) as items_amount
    from {{ ref('stg_order_items') }}
    group by order_id
),
pay as (
    select order_id, max(method) as payment_method, max(payment_status) as payment_status,
           max(paid_at) as paid_at
    from {{ ref('stg_payments') }}
    group by order_id
)
select o.order_id, o.customer_id, o.order_ts, o.order_date, o.order_month,
       o.status, o.channel, o.total_amount, o.is_revenue,
       coalesce(i.items, 0) as items, coalesce(i.units, 0) as units,
       p.payment_method, p.payment_status, p.paid_at,
       date_diff('minute', o.order_ts, p.paid_at) as minutes_to_pay
from {{ ref('stg_orders') }} o
left join items i on i.order_id = o.order_id
left join pay   p on p.order_id = o.order_id
