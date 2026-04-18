-- Singular test: No orphan fact_sales rows with invalid date_sk
-- All order_date_sk values must exist in dim_date

select fs.order_id, fs.order_date_sk
from {{ ref('fact_sales') }} fs
left join {{ source('gold', 'dim_date') }} d
    on fs.order_date_sk = d.date_sk
where d.date_sk is null
  and fs.order_date_sk is not null
