{{
  config(
    materialized = 'table',
    schema       = 'platinum',
    tags         = ['platinum', 'product', 'ranking'],
    description  = 'Monthly product performance with revenue/unit rankings'
  )
}}

with monthly_product as (
    select
        date_trunc('month', d.full_date)::date as kpi_month,
        p.product_id,
        p.product_name,
        p.category,
        sum(fs.quantity)                        as units_sold,
        sum(fs.net_revenue)                     as revenue,
        coalesce(sum(fs.gross_profit), 0)       as gross_profit,
        count(distinct fs.order_id)             as orders_count
    from {{ ref('fact_sales') }} fs
    join {{ source('gold', 'dim_date') }} d
        on fs.order_date_sk = d.date_sk
    join {{ ref('dim_product') }} p
        on fs.product_sk = p.product_sk
    where fs.order_id is not null
      and p.product_id is not null
    group by 1, 2, 3, 4
)

select
    kpi_month,
    product_id,
    product_name,
    category,
    units_sold,
    revenue,
    gross_profit,
    round(
        case when revenue > 0
             then gross_profit / revenue
             else null end,
        4
    )                                                   as margin_pct,
    orders_count,
    rank() over (partition by kpi_month order by revenue    desc) as rank_by_revenue,
    rank() over (partition by kpi_month order by units_sold desc) as rank_by_units,
    now() as _refreshed_at
from monthly_product
order by 1, rank_by_revenue
