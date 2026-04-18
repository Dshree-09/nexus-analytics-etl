{{
  config(
    materialized  = 'incremental',
    unique_key    = 'order_id',
    schema        = 'gold',
    tags          = ['fact', 'gold', 'sales'],
    on_schema_change = 'fail',
    description   = 'Core sales fact table. Incremental on order_id.'
  )
}}

with orders as (
    select * from {{ source('silver', 'orders') }}
    where _is_current = true
    {% if is_incremental() %}
        and order_date >= (select max(order_date_sk)::text from {{ this }}
                           where order_date_sk is not null
                           limit 1)::date - interval '3 days'
    {% endif %}
),

customers as (
    select customer_id, customer_sk
    from {{ ref('dim_customer') }}
    where is_current = true
),

products as (
    select product_id, product_sk, cost_price,
           case
               when list_price < {{ var('price_band_budget_max') }}  then 'Budget'
               when list_price > {{ var('price_band_premium_min') }} then 'Premium'
               else 'Mid'
           end as price_band
    from {{ ref('dim_product') }}
    where is_current = true
),

channels as (
    select channel_name, channel_sk
    from {{ source('gold', 'dim_sales_channel') }}
),

statuses as (
    select status_code, status_sk
    from {{ source('gold', 'dim_order_status') }}
),

final as (
    select
        -- Natural key
        o.order_id,

        -- Date surrogate keys
        to_char(o.order_date, 'YYYYMMDD')::int           as order_date_sk,
        to_char(o.ship_date,  'YYYYMMDD')::int            as ship_date_sk,

        -- Dimension surrogate keys
        coalesce(c.customer_sk, -1)                       as customer_sk,
        coalesce(p.product_sk, -1)                        as product_sk,
        ch.channel_sk                                     as channel_sk,
        st.status_sk                                      as status_sk,

        -- Degenerate dimensions
        o.region,

        -- Measures
        o.quantity,
        o.unit_price,
        o.discount                                        as discount_pct,
        o.gross_revenue,
        round(o.gross_revenue - o.net_revenue, 4)        as discount_amount,
        o.net_revenue,

        -- Derived profitability
        coalesce(p.cost_price * o.quantity, null)        as cost_amount,
        case
            when p.cost_price is not null
            then o.net_revenue - (p.cost_price * o.quantity)
            else null
        end                                               as gross_profit,
        case
            when p.cost_price is not null and o.net_revenue > 0
            then round(
                    (o.net_revenue - p.cost_price * o.quantity) / o.net_revenue,
                    4)
            else null
        end                                               as gross_margin_pct,

        -- Shipping SLA
        case
            when o.ship_date is not null
            then (o.ship_date - o.order_date)
            else null
        end                                               as days_to_ship,

        -- Audit
        current_timestamp                                 as _loaded_at

    from orders o
    left join customers c  on o.customer_id   = c.customer_id
    left join products  p  on o.product_id    = p.product_id
    left join channels  ch on o.sales_channel = ch.channel_name
    left join statuses  st on o.status        = st.status_code
)

select * from final
