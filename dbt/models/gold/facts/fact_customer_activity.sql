{{
  config(
    materialized  = 'incremental',
    unique_key    = ['activity_date_sk', 'customer_sk', 'channel_sk'],
    schema        = 'gold',
    tags          = ['fact', 'gold', 'activity'],
    description   = 'Daily customer activity fact built from silver orders + event signals'
  )
}}

with order_activity as (
    select
        to_char(o.order_date, 'YYYYMMDD')::int          as activity_date_sk,
        c.customer_sk,
        ch.channel_sk,
        count(distinct o.order_id)                       as orders_placed,
        sum(o.net_revenue)                               as revenue
    from {{ source('silver', 'orders') }} o
    join {{ ref('dim_customer') }} c
        on o.customer_id = c.customer_id and c.is_current
    left join {{ source('gold', 'dim_sales_channel') }} ch
        on o.sales_channel = ch.channel_name
    {% if is_incremental() %}
    where o.order_date >= (
        select (max(activity_date_sk)::text)::date - interval '3 days'
        from {{ this }}
    )
    {% endif %}
    group by 1, 2, 3
)

select
    activity_date_sk,
    customer_sk,
    coalesce(channel_sk, -1) as channel_sk,
    0                        as sessions,
    0                        as page_views,
    0                        as cart_adds,
    0                        as checkouts,
    orders_placed,
    revenue,
    current_timestamp        as _loaded_at
from order_activity
