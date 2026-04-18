{{
  config(
    materialized = 'table',
    schema       = 'gold',
    tags         = ['dimension', 'gold', 'scd2'],
    description  = 'SCD Type-2 customer dimension built from silver.customers'
  )
}}

with source as (
    select * from {{ source('silver', 'customers') }}
    where _is_current = true
),

enriched as (
    select
        customer_id,
        full_name,
        email,
        coalesce(segment, 'Unknown')  as segment,
        city,
        state,
        country,
        postal_code,
        signup_date::date              as signup_date,

        -- Customer tier based on historical spend (joined via subquery)
        coalesce(tier.customer_tier, 'Standard') as customer_tier,

        -- Lookup date SK for signup
        coalesce(
            to_char(signup_date::date, 'YYYYMMDD')::int,
            19000101
        ) as signup_date_sk,

        current_date        as effective_date,
        '9999-12-31'::date  as expiry_date,
        true                as is_current,
        now()               as created_at

    from source

    left join (
        select
            c.customer_id,
            case
                when coalesce(sum(o.net_revenue), 0) >= 50000 then 'Platinum'
                when coalesce(sum(o.net_revenue), 0) >= 10000 then 'Gold'
                when coalesce(sum(o.net_revenue), 0) >= 2000  then 'Silver'
                else 'Standard'
            end as customer_tier
        from {{ source('silver', 'customers') }} c
        left join {{ source('silver', 'orders') }} o
            on  c.customer_id = o.customer_id
            and o.status not in ('CANCELLED', 'REFUNDED')
        group by 1
    ) tier using (customer_id)
)

select
    {{ dbt_utils.generate_surrogate_key(['customer_id']) }} as customer_sk,
    *
from enriched
