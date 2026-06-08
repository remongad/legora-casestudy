-- Reusable foundation: one denormalized row per cart line item, enriched with
-- product and user context. Materialized as a table so this join is computed
-- once and referenced by every mart, instead of being recomputed inside each
-- mart (the "reusability" contract).
--
-- Point-in-time (PIT) join: all three staging models are joined on the same
-- logical_date, so revenue uses the product price and user details that were
-- current on the ingestion date — not whatever the latest run holds.

with cart_items as (
    select * from {{ ref('stg_fakestore__cart_items') }}
),

products as (
    select * from {{ ref('stg_fakestore__products') }}
),

users as (
    select * from {{ ref('stg_fakestore__users') }}
)

select
    ci.cart_id,
    ci.user_id,
    ci.order_date,
    ci.product_id,
    ci.quantity,
    p.price,
    p.category,
    p.title,
    u.first_name,
    u.last_name,
    u.email,
    u.address_city,
    round(ci.quantity * p.price, 2) as line_item_revenue,
    ci.logical_date
-- Inner joins are intentional: every cart line must enrich to a same-date
-- product and user (all entities are full-dumped on the same logical_date). A
-- missing match is a real upstream inconsistency, caught by the equal_rowcount
-- test on this model rather than silently dropping revenue.
from cart_items ci
join products p
    on  ci.product_id   = p.product_id
    and ci.logical_date = p.logical_date
join users u
    on  ci.user_id      = u.user_id
    and ci.logical_date = u.logical_date
