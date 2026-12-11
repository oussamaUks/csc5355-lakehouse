{{ config(warn_if=">0", error_if=">50") }}
-- warn_if/error_if: Silver tables are merged one after the other while the generator writes, so a
-- handful of brand-new orders can be ahead of their items; more than 50 means a real problem.
-- Business rule from the OLTP side: an order's total_amount is the sum of its lines
-- (quantity x unit price at order time). Failure = rows returned.
with lines as (
    select order_id, sum(line_amount) as lines_amount
    from {{ ref('stg_order_items') }}
    group by order_id
)
select f.order_id, f.total_amount, l.lines_amount
from {{ ref('fct_orders') }} f
join lines l on l.order_id = f.order_id
where abs(f.total_amount - l.lines_amount) > 0.01
