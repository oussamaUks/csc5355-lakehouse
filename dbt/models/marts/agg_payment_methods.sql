-- Payment mix: share of each method in the paid amount, and refund rate
select method,
       count(*)                                                        as payments,
       sum(amount)                                                     as amount,
       round(100.0 * sum(amount) / sum(sum(amount)) over (), 2)        as amount_share_pct,
       round(100.0 * count_if(payment_status = 'refunded') / count(*), 2) as refund_rate_pct
from {{ ref('stg_payments') }}
group by method
