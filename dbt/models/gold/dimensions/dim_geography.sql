{{
  config(
    materialized = 'table',
    schema       = 'gold',
    tags         = ['dimension', 'gold'],
    description  = 'Geography dimension derived from silver customers and orders'
  )
}}

with geo_from_customers as (
    select distinct
        coalesce(city,    'Unknown') as city,
        coalesce(state,   'Unknown') as state,
        coalesce(country, 'Unknown') as country
    from {{ source('silver', 'customers') }}
    where country is not null
),

enriched as (
    select
        city,
        state,
        country,
        -- Derive region from country
        case
            when country in ('United States', 'Canada', 'Mexico') then 'North America'
            when country in ('United Kingdom', 'Germany', 'France',
                             'Italy', 'Spain', 'Netherlands')     then 'Europe'
            when country in ('India', 'China', 'Japan',
                             'Singapore', 'Australia')            then 'Asia Pacific'
            when country in ('Brazil', 'Argentina', 'Colombia')   then 'Latin America'
            else 'Other'
        end as region,

        case
            when country = 'United States' then 'US'
            when country = 'United Kingdom' then 'GB'
            when country = 'Germany'        then 'DE'
            when country = 'France'         then 'FR'
            when country = 'Canada'         then 'CA'
            when country = 'India'          then 'IN'
            when country = 'Australia'      then 'AU'
            else null
        end as country_code,

        null::text as sub_region
    from geo_from_customers
)

select
    {{ dbt_utils.generate_surrogate_key(['city', 'state', 'country']) }} as geo_sk,
    *
from enriched
