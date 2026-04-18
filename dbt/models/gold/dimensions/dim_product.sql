{{
  config(
    materialized = 'table',
    schema       = 'gold',
    tags         = ['dimension', 'gold'],
    description  = 'Product dimension with SCD Type-2 and price banding'
  )
}}

with source as (
    select * from {{ source('silver', 'products') }}
    where _is_current = true
),

enriched as (
    select
        product_id,
        product_name,
        category,
        coalesce(sub_category, 'General')   as sub_category,
        coalesce(brand, 'Generic')           as brand,
        cost_price,
        list_price,
        is_active,

        case
            when list_price is null          then 'Unknown'
            when list_price < {{ var('price_band_budget_max') }}   then 'Budget'
            when list_price > {{ var('price_band_premium_min') }}  then 'Premium'
            else 'Mid'
        end                                  as price_band,

        current_date       as effective_date,
        '9999-12-31'::date as expiry_date,
        true               as is_current,
        now()              as created_at

    from source
)

select
    {{ dbt_utils.generate_surrogate_key(['product_id']) }} as product_sk,
    *
from enriched
