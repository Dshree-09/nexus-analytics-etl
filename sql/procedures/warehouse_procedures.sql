-- =============================================================
-- Nexus Analytics – Stored Procedures & Utility Functions
-- =============================================================

-- ─────────────────────────────────────────────────────────────
-- PROC: refresh_platinum_kpis
-- Truncates and rebuilds all platinum KPI tables from gold layer.
-- Call after dbt gold run when a full refresh is needed.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE PROCEDURE public.refresh_platinum_kpis()
LANGUAGE plpgsql AS $$
DECLARE
    v_start TIMESTAMPTZ := clock_timestamp();
    v_rows  BIGINT;
BEGIN
    RAISE NOTICE 'refresh_platinum_kpis started at %', v_start;

    -- kpi_daily_sales: aggregate from fact_sales + dim_date
    TRUNCATE TABLE platinum.kpi_daily_sales;

    INSERT INTO platinum.kpi_daily_sales (
        kpi_date, region, channel, category,
        total_orders, total_revenue, total_cost, gross_profit,
        gross_margin_pct, avg_order_value, unique_customers,
        new_customers, units_sold, _refreshed_at
    )
    SELECT
        d.full_date                                        AS kpi_date,
        'ALL'                                              AS region,
        'ALL'                                              AS channel,
        'ALL'                                              AS category,
        count(distinct fs.order_id)                        AS total_orders,
        coalesce(sum(fs.net_revenue), 0)                   AS total_revenue,
        coalesce(sum(fs.cost_amount), 0)                   AS total_cost,
        coalesce(sum(fs.gross_profit), 0)                  AS gross_profit,
        CASE WHEN sum(fs.net_revenue) > 0
             THEN round(sum(fs.gross_profit) / sum(fs.net_revenue), 4)
             ELSE NULL END                                 AS gross_margin_pct,
        CASE WHEN count(distinct fs.order_id) > 0
             THEN round(sum(fs.net_revenue) / count(distinct fs.order_id), 4)
             ELSE NULL END                                 AS avg_order_value,
        count(distinct fs.customer_sk)                     AS unique_customers,
        0                                                  AS new_customers,   -- populated by dbt
        coalesce(sum(fs.quantity), 0)                      AS units_sold,
        now()
    FROM gold.dim_date d
    LEFT JOIN gold.fact_sales fs ON fs.order_date_sk = d.date_sk
    WHERE d.full_date BETWEEN '2022-01-01' AND current_date
    GROUP BY d.full_date;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'kpi_daily_sales: % rows written', v_rows;

    -- kpi_product_performance: monthly product metrics
    TRUNCATE TABLE platinum.kpi_product_performance;

    INSERT INTO platinum.kpi_product_performance (
        kpi_month, product_id, product_name, category,
        units_sold, revenue, gross_profit, margin_pct,
        orders_count, rank_by_revenue, rank_by_units, _refreshed_at
    )
    SELECT
        date_trunc('month', d.full_date)::date             AS kpi_month,
        p.product_id,
        p.product_name,
        p.category,
        sum(fs.quantity)                                   AS units_sold,
        sum(fs.net_revenue)                                AS revenue,
        coalesce(sum(fs.gross_profit), 0)                  AS gross_profit,
        CASE WHEN sum(fs.net_revenue) > 0
             THEN round(sum(fs.gross_profit) / sum(fs.net_revenue), 4)
             ELSE NULL END                                 AS margin_pct,
        count(distinct fs.order_id)                        AS orders_count,
        rank() OVER (
            PARTITION BY date_trunc('month', d.full_date)
            ORDER BY sum(fs.net_revenue) DESC
        )                                                  AS rank_by_revenue,
        rank() OVER (
            PARTITION BY date_trunc('month', d.full_date)
            ORDER BY sum(fs.quantity) DESC
        )                                                  AS rank_by_units,
        now()
    FROM gold.fact_sales fs
    JOIN gold.dim_date    d ON fs.order_date_sk = d.date_sk
    JOIN gold.dim_product p ON fs.product_sk    = p.product_sk
    GROUP BY 1, p.product_id, p.product_name, p.category;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'kpi_product_performance: % rows written', v_rows;

    RAISE NOTICE 'refresh_platinum_kpis completed in % ms',
        EXTRACT(MILLISECONDS FROM clock_timestamp() - v_start)::int;
END;
$$;


-- ─────────────────────────────────────────────────────────────
-- PROC: close_scd2_records
-- Expires SCD2 dim records where the business key has changed.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE PROCEDURE gold.close_scd2_records(
    p_dim_table TEXT,
    p_bk_column TEXT
)
LANGUAGE plpgsql AS $$
DECLARE
    v_sql TEXT;
BEGIN
    v_sql := format($$
        UPDATE %I
        SET expiry_date = current_date - 1,
            is_current  = false
        WHERE is_current = true
          AND %I IN (
              SELECT %I FROM %I
              WHERE is_current = false
                AND expiry_date = current_date - 1
          )
    $$, p_dim_table, p_bk_column, p_bk_column, p_dim_table);

    EXECUTE v_sql;
    RAISE NOTICE 'Closed SCD2 records in % for column %', p_dim_table, p_bk_column;
END;
$$;


-- ─────────────────────────────────────────────────────────────
-- FUNCTION: get_date_sk
-- Returns the integer date surrogate key for a given date.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION gold.get_date_sk(p_date DATE)
RETURNS INTEGER
LANGUAGE sql STABLE AS $$
    SELECT TO_CHAR(p_date, 'YYYYMMDD')::INTEGER;
$$;


-- ─────────────────────────────────────────────────────────────
-- FUNCTION: get_pipeline_summary
-- Returns latest pipeline run summary for monitoring dashboards.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE FUNCTION public.get_pipeline_summary()
RETURNS TABLE (
    layer           TEXT,
    last_run_date   DATE,
    last_status     TEXT,
    last_dq_score   NUMERIC,
    records_written BIGINT,
    run_duration_min NUMERIC
)
LANGUAGE sql STABLE AS $$
    SELECT DISTINCT ON (layer)
        layer,
        run_date            AS last_run_date,
        status              AS last_status,
        dq_pass_pct         AS last_dq_score,
        records_written,
        EXTRACT(EPOCH FROM (finished_at - started_at)) / 60.0 AS run_duration_min
    FROM public.pipeline_runs
    WHERE finished_at IS NOT NULL
    ORDER BY layer, started_at DESC;
$$;


-- ─────────────────────────────────────────────────────────────
-- VIEW: pipeline_health_dashboard
-- Quick overview of the last 7 days of pipeline health.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW public.v_pipeline_health AS
SELECT
    run_date,
    layer,
    COUNT(*)                                            AS total_runs,
    COUNT(*) FILTER (WHERE status = 'success')          AS successful_runs,
    COUNT(*) FILTER (WHERE status = 'failed')           AS failed_runs,
    round(AVG(dq_pass_pct), 2)                          AS avg_dq_score,
    SUM(records_written)                                AS total_records,
    round(AVG(
        EXTRACT(EPOCH FROM (finished_at - started_at)) / 60.0
    ), 1)                                               AS avg_duration_min
FROM public.pipeline_runs
WHERE run_date >= current_date - 7
  AND finished_at IS NOT NULL
GROUP BY 1, 2
ORDER BY 1 DESC, 2;


-- ─────────────────────────────────────────────────────────────
-- VIEW: silver_quality_issues
-- Surfaces any data quality anomalies still in silver layer.
-- ─────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW silver.v_quality_issues AS
SELECT
    'silver.orders'                       AS table_name,
    'negative_quantity'                   AS issue_type,
    order_id                              AS record_id,
    quantity::text                        AS issue_value
FROM silver.orders
WHERE quantity <= 0

UNION ALL

SELECT
    'silver.orders',
    'future_order_date',
    order_id,
    order_date::text
FROM silver.orders
WHERE order_date > current_date

UNION ALL

SELECT
    'silver.orders',
    'missing_customer',
    order_id,
    'NULL customer_id'
FROM silver.orders
WHERE customer_id IS NULL

UNION ALL

SELECT
    'silver.products',
    'negative_list_price',
    product_id,
    list_price::text
FROM silver.products
WHERE list_price IS NOT NULL AND list_price < 0;
