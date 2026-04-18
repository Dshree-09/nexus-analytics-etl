{{
  config(
    materialized = 'table',
    schema       = 'gold',
    tags         = ['dimension', 'gold'],
    description  = 'Employee dimension with hire date SK lookup'
  )
}}

with source as (
    select * from {{ source('silver', 'employees') }}
    where _is_current = true
),

enriched as (
    select
        employee_id,
        full_name,
        coalesce(department, 'Unknown') as department,
        coalesce(job_title,  'Unknown') as job_title,
        region,
        manager_id,
        hire_date::date                 as hire_date,
        coalesce(
            to_char(hire_date::date, 'YYYYMMDD')::int,
            19000101
        )                               as hire_date_sk,

        current_date        as effective_date,
        '9999-12-31'::date  as expiry_date,
        true                as is_current,
        now()               as created_at
    from source
)

select
    {{ dbt_utils.generate_surrogate_key(['employee_id']) }} as employee_sk,
    *
from enriched
