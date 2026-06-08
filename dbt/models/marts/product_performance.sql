-- Gold: units sold, revenue, and distinct customers per product per date.

with line_items as (
    select * from {{ ref('int_order_line_items') }}
)

select
    product_id,
    title,
    category,
    price,
    cast(sum(quantity) as bigint)           as total_units_sold,
    round(sum(line_item_revenue), 2)        as total_revenue,
    cast(count(distinct user_id) as bigint) as distinct_customers,
    cast(count(distinct cart_id) as bigint) as num_orders,
    logical_date
from line_items
group by product_id, title, category, price, logical_date
