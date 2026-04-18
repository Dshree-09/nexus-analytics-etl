-- Singular test: Gross margin must be between -50% and 100%
-- Catches pricing data anomalies that slip past type validation

select order_id, gross_margin_pct
from {{ ref('fact_sales') }}
where gross_margin_pct is not null
  and (gross_margin_pct < -0.5 or gross_margin_pct > 1.0)
