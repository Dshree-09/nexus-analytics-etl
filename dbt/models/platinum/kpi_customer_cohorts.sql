{{
  config(
    materialized = 'table',
    schema       = 'platinum',
    tags         = ['platinum', 'cohort', 'retention'],
    description  = 'Monthly customer cohort retention analysis'
  )
}}

with first_orders as (
    select
        fs.customer_sk,
        date_trunc('month', d.full_date)::date as cohort_month
    from {{ ref('fact_sales') }} fs
    join {{ source('gold', 'dim_date') }} d
        on fs.order_date_sk = d.date_sk
    where fs.order_id is not null
    group by 1, 2
    having min(d.full_date) = min(d.full_date)  -- first-order month per customer
),

-- Tag every order with the customer's cohort month
order_cohorts as (
    select
        fo.cohort_month,
        date_trunc('month', d.full_date)::date as order_month,
        fs.customer_sk,
        fs.net_revenue,
        (
            extract(year  from age(date_trunc('month', d.full_date), fo.cohort_month)) * 12 +
            extract(month from age(date_trunc('month', d.full_date), fo.cohort_month))
        )::smallint as months_since_first
    from {{ ref('fact_sales') }} fs
    join {{ source('gold', 'dim_date') }} d
        on fs.order_date_sk = d.date_sk
    join first_orders fo
        on fs.customer_sk = fo.customer_sk
    where fs.order_id is not null
),

cohort_agg as (
    select
        cohort_month,
        months_since_first,
        count(distinct customer_sk)  as customers_active,
        sum(net_revenue)             as revenue
    from order_cohorts
    group by 1, 2
),

cohort_sizes as (
    select cohort_month, customers_active as cohort_size
    from cohort_agg
    where months_since_first = 0
)

select
    ca.cohort_month,
    ca.months_since_first,
    ca.customers_active,
    ca.revenue,
    round(ca.customers_active::numeric / nullif(cs.cohort_size, 0), 4) as retention_rate,
    round(ca.revenue / nullif(ca.customers_active, 0), 4)              as avg_revenue_per_user,
    now() as _refreshed_at
from cohort_agg ca
join cohort_sizes cs using (cohort_month)
order by 1, 2
