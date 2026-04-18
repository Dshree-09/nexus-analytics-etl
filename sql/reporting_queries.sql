-- =============================================================
-- Nexus Analytics – Reporting Query Cookbook
-- Ready-to-run analytical queries against the Gold/Platinum layers
-- =============================================================


-- ─────────────────────────────────────────────────────────────
-- 1. EXECUTIVE DASHBOARD – Last 30 Days
-- ─────────────────────────────────────────────────────────────
SELECT
    sum(total_revenue)          AS total_revenue_30d,
    sum(total_orders)           AS total_orders_30d,
    sum(unique_customers)       AS active_customers_30d,
    sum(new_customers)          AS new_customers_30d,
    round(avg(avg_order_value), 2) AS avg_order_value,
    round(avg(gross_margin_pct) * 100, 1) AS avg_margin_pct,
    sum(units_sold)             AS units_sold_30d
FROM platinum.kpi_daily_sales
WHERE kpi_date >= current_date - 30
  AND region  = 'ALL'
  AND channel = 'ALL'
  AND category = 'ALL';


-- ─────────────────────────────────────────────────────────────
-- 2. REVENUE TREND – Daily Last 90 Days
-- ─────────────────────────────────────────────────────────────
SELECT
    kpi_date,
    total_revenue,
    total_orders,
    avg_order_value,
    revenue_wow_pct * 100  AS wow_pct,
    revenue_mom_pct * 100  AS mom_pct,
    sum(total_revenue) OVER (
        ORDER BY kpi_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    )                      AS revenue_7d_rolling
FROM platinum.kpi_daily_sales
WHERE kpi_date >= current_date - 90
  AND region   = 'ALL'
  AND channel  = 'ALL'
  AND category = 'ALL'
ORDER BY kpi_date DESC;


-- ─────────────────────────────────────────────────────────────
-- 3. CHANNEL MIX – Current Month
-- ─────────────────────────────────────────────────────────────
SELECT
    channel,
    sum(total_revenue)                              AS revenue,
    sum(total_orders)                               AS orders,
    round(
        100.0 * sum(total_revenue) /
        sum(sum(total_revenue)) OVER (), 2
    )                                               AS revenue_share_pct,
    round(avg(avg_order_value), 2)                  AS avg_order_value
FROM platinum.kpi_daily_sales
WHERE kpi_date >= date_trunc('month', current_date)
  AND channel  <> 'ALL'
  AND region   = 'ALL'
  AND category = 'ALL'
GROUP BY 1
ORDER BY 2 DESC;


-- ─────────────────────────────────────────────────────────────
-- 4. TOP 20 PRODUCTS – Current Month by Revenue
-- ─────────────────────────────────────────────────────────────
SELECT
    rank_by_revenue,
    product_name,
    category,
    units_sold,
    revenue,
    gross_profit,
    round(margin_pct * 100, 1) AS margin_pct,
    orders_count
FROM platinum.kpi_product_performance
WHERE kpi_month = date_trunc('month', current_date)::date
  AND rank_by_revenue <= 20
ORDER BY rank_by_revenue;


-- ─────────────────────────────────────────────────────────────
-- 5. COHORT RETENTION HEATMAP
-- ─────────────────────────────────────────────────────────────
SELECT
    cohort_month,
    max(case when months_since_first = 0  then retention_rate end) AS m0,
    max(case when months_since_first = 1  then retention_rate end) AS m1,
    max(case when months_since_first = 2  then retention_rate end) AS m2,
    max(case when months_since_first = 3  then retention_rate end) AS m3,
    max(case when months_since_first = 6  then retention_rate end) AS m6,
    max(case when months_since_first = 12 then retention_rate end) AS m12
FROM platinum.kpi_customer_cohorts
GROUP BY cohort_month
ORDER BY cohort_month DESC
LIMIT 12;


-- ─────────────────────────────────────────────────────────────
-- 6. CUSTOMER LIFETIME VALUE – Top Tier
-- ─────────────────────────────────────────────────────────────
SELECT
    dc.customer_id,
    dc.full_name,
    dc.customer_tier,
    dc.segment,
    dc.country,
    count(distinct fs.order_id)     AS total_orders,
    sum(fs.net_revenue)             AS total_ltv,
    round(avg(fs.net_revenue), 2)   AS avg_order_value,
    min(dd_ord.full_date)           AS first_order_date,
    max(dd_ord.full_date)           AS last_order_date,
    (max(dd_ord.full_date) - min(dd_ord.full_date)) AS customer_tenure_days
FROM gold.dim_customer dc
JOIN gold.fact_sales fs
    ON dc.customer_sk = fs.customer_sk
JOIN gold.dim_date dd_ord
    ON fs.order_date_sk = dd_ord.date_sk
WHERE dc.is_current = true
GROUP BY 1,2,3,4,5
ORDER BY total_ltv DESC
LIMIT 50;


-- ─────────────────────────────────────────────────────────────
-- 7. GEOGRAPHIC REVENUE BREAKDOWN
-- ─────────────────────────────────────────────────────────────
SELECT
    region,
    sum(total_revenue)                              AS revenue,
    sum(total_orders)                               AS orders,
    round(
        100.0 * sum(total_revenue) /
        sum(sum(total_revenue)) OVER (), 2
    )                                               AS revenue_share_pct,
    round(avg(gross_margin_pct) * 100, 1)           AS avg_margin_pct
FROM platinum.kpi_daily_sales
WHERE kpi_date >= current_date - 90
  AND region  <> 'ALL'
  AND channel  = 'ALL'
  AND category = 'ALL'
GROUP BY 1
ORDER BY 2 DESC;


-- ─────────────────────────────────────────────────────────────
-- 8. DATA PIPELINE AUDIT LOG
-- ─────────────────────────────────────────────────────────────
SELECT
    run_id,
    dag_id,
    run_date,
    layer,
    status,
    records_read,
    records_written,
    records_rejected,
    dq_pass_pct,
    EXTRACT(EPOCH FROM (finished_at - started_at)) / 60.0  AS duration_min,
    started_at,
    error_message
FROM public.pipeline_runs
ORDER BY started_at DESC
LIMIT 30;


-- ─────────────────────────────────────────────────────────────
-- 9. SCD2 HISTORY – Customer Changes Over Time
-- ─────────────────────────────────────────────────────────────
SELECT
    customer_id,
    full_name,
    segment,
    customer_tier,
    effective_date,
    expiry_date,
    is_current
FROM gold.dim_customer
ORDER BY customer_id, effective_date;


-- ─────────────────────────────────────────────────────────────
-- 10. STAR SCHEMA – Sample joined query
-- ─────────────────────────────────────────────────────────────
SELECT
    dd.year_number,
    dd.month_name,
    dc.segment,
    dp.category,
    dsc.channel_name,
    dos.status_label,
    sum(fs.net_revenue)        AS revenue,
    sum(fs.gross_profit)       AS gross_profit,
    count(distinct fs.order_id) AS orders,
    sum(fs.quantity)           AS units
FROM gold.fact_sales fs
JOIN gold.dim_date          dd  ON fs.order_date_sk = dd.date_sk
JOIN gold.dim_customer      dc  ON fs.customer_sk   = dc.customer_sk
JOIN gold.dim_product       dp  ON fs.product_sk    = dp.product_sk
JOIN gold.dim_sales_channel dsc ON fs.channel_sk    = dsc.channel_sk
JOIN gold.dim_order_status  dos ON fs.status_sk     = dos.status_sk
WHERE dd.year_number >= 2022
  AND dos.is_terminal = true
GROUP BY 1,2,3,4,5,6
ORDER BY 1,2,3;
