-- Silver: users. One row per user per ingestion date. Flattens the nested
-- name, address, and geolocation objects into typed columns.

with source as (
    select * from {{ source('fakestore', 'users') }}
)

select
    cast(raw ->> '$.id' as integer)              as user_id,
    raw ->> '$.email'                            as email,
    raw ->> '$.username'                         as username,
    raw ->> '$.name.firstname'                   as first_name,
    raw ->> '$.name.lastname'                    as last_name,
    raw ->> '$.phone'                            as phone,
    raw ->> '$.address.city'                     as address_city,
    raw ->> '$.address.street'                   as address_street,
    cast(raw ->> '$.address.number' as integer)  as address_number,
    raw ->> '$.address.zipcode'                  as address_zipcode,
    raw ->> '$.address.geolocation.lat'          as geo_lat,
    raw ->> '$.address.geolocation.long'         as geo_long,
    cast(_ingested_at as timestamp)              as ingested_at,
    _logical_date                                as logical_date
from source
