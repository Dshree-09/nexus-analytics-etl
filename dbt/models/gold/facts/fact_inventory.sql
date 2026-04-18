{{
  config(
    materialized  = 'incremental',
    unique_key    = ['snapshot_date_sk', 'product_sk', 'geo_sk'],
    schema        = 'gold',
    tags          = ['fact', 'gold', 'inventory'],
    description   = 'Daily inventory snapshot derived from sales consumption'
  )
}}

-- NOTE: In production this would ingest from a WMS / ERP system.
-- Here we simulate a running inventory from cumulative sales.

with product_sales as (
    select
        fs.product_sk,
        fs.order_date_sk,
        fs.geo_sk,
        sum(fs.quantity)      as units_sold,
        sum(fs.cost_amount)   as cost_consumed
    from {{ ref('fact_sales') }} fs
    {% if is_incremental() %}
    where fs.order_date_sk >= (
        select max(snapshot_date_sk) - 5
        from {{ this }}
    )
    {% endif %}
    group by 1, 2, 3
),

with_running_total as (
    select
        product_sk,
        order_date_sk                                       as snapshot_date_sk,
        geo_sk,
        units_sold,
        cost_consumed,
        -- Simulate starting inventory of 1000 units minus cumulative sales
        greatest(0,
            1000 - sum(units_sold) over (
                partition by product_sk
                order by order_date_sk
                rows between unbounded preceding and current row
            )
        )                                                   as units_on_hand,
        greatest(0,
            round(0.1 * sum(units_sold) over (
                partition by product_sk
                order by order_date_sk
                rows between unbounded preceding and current row
            ), 0)
        )                                                   as units_reserved,
        200                                                 as reorder_point,
        50                                                  as safety_stock
    from product_sales
),

final as (
    select
        snapshot_date_sk,
        product_sk,
        coalesce(geo_sk, -1)                                as geo_sk,
        units_on_hand,
        units_reserved,
        reorder_point,
        safety_stock,
        -- unit_cost from dim_product
        p.cost_price                                        as unit_cost,
        round(units_on_hand * p.cost_price, 4)              as inventory_value,
        -- Days of supply = on_hand / avg_daily_sales (rolling 30d)
        case
            when units_sold > 0
            then round(units_on_hand::numeric / greatest(units_sold, 1), 2)
            else null
        end                                                 as days_of_supply,
        current_timestamp                                   as _loaded_at
    from with_running_total t
    join {{ ref('dim_product') }} p
        on t.product_sk = p.product_sk
)

select * from final
