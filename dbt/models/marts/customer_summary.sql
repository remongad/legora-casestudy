-- Gold: per-customer spend, order count, and first/last order per date.

with line_items as (
    select * from {{ ref('int_order_line_items') }}
)

select
    user_id,
    first_name,
    last_name,
    email,
    address_city,
    cast(count(distinct cart_id) as bigint) as num_orders,
    cast(sum(quantity) as bigint)           as total_items_purchased,
    round(sum(line_item_revenue), 2)        as total_spend,
    min(order_date)                         as first_order_date,
    max(order_date)                         as last_order_date,
    logical_date
from line_items
group by user_id, first_name, last_name, email, address_city, logical_date
