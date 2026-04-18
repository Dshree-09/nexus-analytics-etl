{{
  config(
    materialized = 'table',
    schema       = 'platinum',
    tags         = ['platinum', 'kpi', 'reporting'],
    description  = 'Pre-aggregated daily sales KPIs with WoW/MoM comparisons'
  )
}}

with daily_base as (
    select
        d.full_date                                 as kpi_date,
        coalesce(g.region, 'ALL')                   as region,
        coalesce(ch.channel_group, 'ALL')           as channel,
        coalesce(p.category, 'ALL')                 as category,

        count(distinct fs.order_id)                 as total_orders,
        coalesce(sum(fs.net_revenue), 0)            as total_revenue,
        coalesce(sum(fs.cost_amount), 0)            as total_cost,
        coalesce(sum(fs.gross_profit), 0)           as gross_profit,
        case
            when sum(fs.net_revenue) > 0
            then round(sum(fs.gross_profit) / sum(fs.net_revenue), 4)
            else null
        end                                         as gross_margin_pct,
        case
            when count(distinct fs.order_id) > 0
            then round(sum(fs.net_revenue) / count(distinct fs.order_id), 4)
            else null
        end                                         as avg_order_value,
        count(distinct fs.customer_sk)              as unique_customers,
        coalesce(sum(fs.quantity), 0)               as units_sold

    from {{ source('gold', 'dim_date') }} d
    left join {{ ref('fact_sales') }} fs
        on fs.order_date_sk = d.date_sk
    left join {{ source('gold', 'dim_sales_channel') }} ch
        on fs.channel_sk = ch.channel_sk
    left join {{ ref('dim_product') }} p
        on fs.product_sk = p.product_sk
    left join (
        select order_id, region from {{ ref('fact_sales') }}
    ) g using (order_id)

    where d.full_date >= '{{ var("start_date") }}'
      and d.full_date <= current_date
    group by 1, 2, 3, 4
),

with_new_customers as (
    select
        db.*,
        coalesce(nc.new_customers, 0) as new_customers
    from daily_base db
    left join (
        -- New customers = first order date
        select
            first_order_date as kpi_date,
            count(*) as new_customers
        from (
            select
                customer_sk,
                min(d.full_date) as first_order_date
            from {{ ref('fact_sales') }} fs
            join {{ source('gold', 'dim_date') }} d on fs.order_date_sk = d.date_sk
            group by 1
        ) x
        group by 1
    ) nc using (kpi_date, region)
    -- Note: simplified join; in prod use full composite key
),

with_wow_mom as (
    select
        w.*,
        -- WoW
        round(
            case
                when lag(w.total_revenue, 7) over (
                        partition by region, channel, category
                        order by kpi_date) > 0
                then (w.total_revenue - lag(w.total_revenue, 7) over (
                        partition by region, channel, category
                        order by kpi_date))
                     / lag(w.total_revenue, 7) over (
                        partition by region, channel, category
                        order by kpi_date)
                else null
            end,
            4
        ) as revenue_wow_pct,

        -- MoM (approx 30 days)
        round(
            case
                when lag(w.total_revenue, 30) over (
                        partition by region, channel, category
                        order by kpi_date) > 0
                then (w.total_revenue - lag(w.total_revenue, 30) over (
                        partition by region, channel, category
                        order by kpi_date))
                     / lag(w.total_revenue, 30) over (
                        partition by region, channel, category
                        order by kpi_date)
                else null
            end,
            4
        ) as revenue_mom_pct

    from with_new_customers w
)

select
    kpi_date,
    region,
    channel,
    category,
    total_orders,
    total_revenue,
    total_cost,
    gross_profit,
    gross_margin_pct,
    avg_order_value,
    unique_customers,
    new_customers,
    units_sold,
    revenue_wow_pct,
    revenue_mom_pct,
    now() as _refreshed_at
from with_wow_mom
