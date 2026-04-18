{{
  config(
    materialized  = 'incremental',
    unique_key    = ['period_date_sk', 'employee_sk'],
    schema        = 'gold',
    tags          = ['fact', 'gold', 'hr'],
    description   = 'Monthly employee performance fact (orders processed, revenue, quota)'
  )
}}

-- Assign orders to employees via round-robin (no direct emp→order link in source)
-- In production this would come from a CRM / order-management system
with assigned as (
    select
        fs.order_id,
        fs.order_date_sk,
        fs.net_revenue,
        fs.quantity,
        -- Deterministic assignment by hash of order_id mod employee count
        e.employee_sk,
        e.employee_id
    from {{ ref('fact_sales') }} fs
    cross join lateral (
        select employee_sk, employee_id
        from {{ ref('dim_employee') }}
        where is_current = true
        order by md5(fs.order_id || employee_id)
        limit 1
    ) e
    {% if is_incremental() %}
    where fs.order_date_sk >= (
        select max(period_date_sk) - 100
        from {{ this }}
    )
    {% endif %}
),

monthly_perf as (
    select
        -- Roll up to monthly grain (first day of month as SK)
        to_char(date_trunc('month', d.full_date), 'YYYYMMDD')::int as period_date_sk,
        a.employee_sk,
        count(distinct a.order_id)           as orders_processed,
        sum(a.net_revenue)                   as total_revenue,
        round(avg(a.net_revenue), 4)         as avg_order_value,
        -- Quota attainment: simulated as revenue / fixed monthly quota of $50,000
        round(sum(a.net_revenue) / 50000.0, 4) as quota_attainment
    from assigned a
    join {{ source('gold', 'dim_date') }} d
        on a.order_date_sk = d.date_sk
    group by 1, 2
)

select
    *,
    current_timestamp as _loaded_at
from monthly_perf
