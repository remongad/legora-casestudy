-- Gold: revenue per product category per ingestion date.

with line_items as (
    select * from {{ ref('int_order_line_items') }}
)

select
    category,
    round(sum(line_item_revenue), 2)                            as total_revenue,
    cast(sum(quantity) as bigint)                               as total_items_sold,
    cast(count(distinct cart_id) as bigint)                     as num_orders,
    round(sum(line_item_revenue) / count(distinct cart_id), 2)  as avg_category_spend_per_order,
    logical_date
from line_items
group by category, logical_date
