-- Silver: products. One row per product per ingestion date.
-- Parses the raw JSON envelope, types and renames every field. This is where
-- the source's shape becomes a stable, documented contract for everything
-- downstream.

with source as (
    select * from {{ source('fakestore', 'products') }}
)

select
    cast(raw ->> '$.id'           as integer)   as product_id,
    raw ->> '$.title'                           as title,
    cast(raw ->> '$.price'        as double)    as price,
    raw ->> '$.category'                        as category,
    raw ->> '$.description'                     as description,
    raw ->> '$.image'                           as image_url,
    cast(raw ->> '$.rating.rate'  as double)    as rating_rate,
    cast(raw ->> '$.rating.count' as integer)   as rating_count,
    cast(_ingested_at             as timestamp) as ingested_at,
    _logical_date                               as logical_date
from source
