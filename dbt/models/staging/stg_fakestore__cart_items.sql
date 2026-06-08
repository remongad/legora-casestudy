-- Silver: cart line items. Grain change — explodes each cart's nested products
-- array into one row per (cart, product). This is the unnest that the previous
-- Python silver layer did by hand; here it is declarative SQL.

with source as (
    select * from {{ source('fakestore', 'carts') }}
),

carts as (
    select
        cast(raw ->> '$.id'     as integer)   as cart_id,
        cast(raw ->> '$.userId' as integer)   as user_id,
        cast(raw ->> '$.date'   as timestamp) as order_date,
        -- products is a JSON array; cast to a list of JSON so we can unnest it.
        cast(raw -> '$.products' as json[])   as products,
        cast(_ingested_at        as timestamp) as ingested_at,
        _logical_date                          as logical_date
    from source
),

line_items as (
    select
        cart_id,
        user_id,
        order_date,
        unnest(products) as item,
        ingested_at,
        logical_date
    from carts
)

select
    cart_id,
    user_id,
    order_date,
    cast(item ->> '$.productId' as integer) as product_id,
    cast(item ->> '$.quantity'  as integer) as quantity,
    ingested_at,
    logical_date
from line_items
