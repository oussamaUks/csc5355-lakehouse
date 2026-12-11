select order_id, customer_id, order_ts,
       cast(order_ts as date)                         as order_date,
       cast(date_trunc('month', order_ts) as date)    as order_month,
       status, channel, total_amount,
       {{ is_revenue('status') }}                     as is_revenue
from {{ source('silver', 'orders') }}
