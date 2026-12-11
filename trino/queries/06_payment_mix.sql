-- Payment methods: share of the amount and refund rate
SELECT method, payments, amount, amount_share_pct, refund_rate_pct
FROM lake.gold.agg_payment_methods
ORDER BY amount DESC
;
