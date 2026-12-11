select payment_id, order_id, order_ts, method, amount, status as payment_status, paid_at
from {{ source('silver', 'payments') }}
