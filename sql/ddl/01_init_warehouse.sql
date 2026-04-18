-- ============================================================
-- Nexus Analytics – Data Warehouse DDL
-- PostgreSQL 15 | Star Schema with Medallion Architecture
-- Schemas: bronze → silver → gold → platinum
-- ============================================================

-- ─────────────────────────────────────────────────────────────
-- SCHEMAS (Medallion Layers)
-- ─────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS bronze;   -- Raw ingested data (as-is)
CREATE SCHEMA IF NOT EXISTS silver;   -- Cleaned & conformed
CREATE SCHEMA IF NOT EXISTS gold;     -- Business-ready star schema
CREATE SCHEMA IF NOT EXISTS platinum; -- Aggregated KPI / reporting layer

COMMENT ON SCHEMA bronze   IS 'Raw zone: data landed as-is from source systems';
COMMENT ON SCHEMA silver   IS 'Cleaned zone: deduplicated, typed, conformed records';
COMMENT ON SCHEMA gold     IS 'Curated zone: star-schema fact & dimension tables';
COMMENT ON SCHEMA platinum IS 'Serving zone: pre-aggregated KPIs and reporting models';

-- ─────────────────────────────────────────────────────────────
-- PIPELINE CONTROL TABLE
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS public.pipeline_runs (
    run_id          BIGSERIAL PRIMARY KEY,
    dag_id          TEXT        NOT NULL,
    run_date        DATE        NOT NULL,
    layer           TEXT        NOT NULL CHECK (layer IN ('bronze','silver','gold','platinum')),
    status          TEXT        NOT NULL DEFAULT 'running' CHECK (status IN ('running','success','failed')),
    records_read    BIGINT      DEFAULT 0,
    records_written BIGINT      DEFAULT 0,
    records_rejected BIGINT     DEFAULT 0,
    dq_pass_pct     NUMERIC(5,2),
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at     TIMESTAMPTZ,
    error_message   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_dag_date ON public.pipeline_runs (dag_id, run_date);

-- ─────────────────────────────────────────────────────────────
-- BRONZE LAYER – Raw landing tables
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS bronze.raw_orders (
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT,
    _batch_id       TEXT,
    order_id        TEXT,
    customer_id     TEXT,
    product_id      TEXT,
    order_date      TEXT,
    ship_date       TEXT,
    quantity        TEXT,
    unit_price      TEXT,
    discount        TEXT,
    region          TEXT,
    sales_channel   TEXT,
    status          TEXT,
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS bronze.raw_customers (
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT,
    _batch_id       TEXT,
    customer_id     TEXT,
    first_name      TEXT,
    last_name       TEXT,
    email           TEXT,
    phone           TEXT,
    segment         TEXT,
    city            TEXT,
    state           TEXT,
    country         TEXT,
    postal_code     TEXT,
    signup_date     TEXT,
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS bronze.raw_products (
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT,
    _batch_id       TEXT,
    product_id      TEXT,
    product_name    TEXT,
    category        TEXT,
    sub_category    TEXT,
    brand           TEXT,
    cost_price      TEXT,
    list_price      TEXT,
    weight_kg       TEXT,
    is_active       TEXT,
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS bronze.raw_employees (
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT,
    _batch_id       TEXT,
    employee_id     TEXT,
    first_name      TEXT,
    last_name       TEXT,
    department      TEXT,
    job_title       TEXT,
    hire_date       TEXT,
    region          TEXT,
    manager_id      TEXT,
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS bronze.raw_events (
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file    TEXT,
    _batch_id       TEXT,
    event_id        TEXT,
    customer_id     TEXT,
    event_type      TEXT,
    event_ts        TEXT,
    session_id      TEXT,
    page_url        TEXT,
    device_type     TEXT,
    raw_payload     JSONB
);

-- ─────────────────────────────────────────────────────────────
-- SILVER LAYER – Cleaned & conformed
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS silver.orders (
    order_sk        BIGSERIAL PRIMARY KEY,
    order_id        TEXT        NOT NULL UNIQUE,
    customer_id     TEXT        NOT NULL,
    product_id      TEXT        NOT NULL,
    order_date      DATE        NOT NULL,
    ship_date       DATE,
    quantity        INTEGER     NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12,4) NOT NULL CHECK (unit_price >= 0),
    discount        NUMERIC(5,4) NOT NULL DEFAULT 0 CHECK (discount BETWEEN 0 AND 1),
    region          TEXT,
    sales_channel   TEXT,
    status          TEXT        NOT NULL,
    gross_revenue   NUMERIC(14,4) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    net_revenue     NUMERIC(14,4) GENERATED ALWAYS AS (quantity * unit_price * (1 - discount)) STORED,
    _batch_id       TEXT,
    _valid_from     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _valid_to       TIMESTAMPTZ,
    _is_current     BOOLEAN     NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS silver.customers (
    customer_sk     BIGSERIAL PRIMARY KEY,
    customer_id     TEXT        NOT NULL UNIQUE,
    first_name      TEXT        NOT NULL,
    last_name       TEXT        NOT NULL,
    full_name       TEXT GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    email           TEXT,
    phone           TEXT,
    segment         TEXT,
    city            TEXT,
    state           TEXT,
    country         TEXT        NOT NULL,
    postal_code     TEXT,
    signup_date     DATE,
    _batch_id       TEXT,
    _valid_from     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _valid_to       TIMESTAMPTZ,
    _is_current     BOOLEAN     NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS silver.products (
    product_sk      BIGSERIAL PRIMARY KEY,
    product_id      TEXT        NOT NULL UNIQUE,
    product_name    TEXT        NOT NULL,
    category        TEXT        NOT NULL,
    sub_category    TEXT,
    brand           TEXT,
    cost_price      NUMERIC(12,4),
    list_price      NUMERIC(12,4),
    margin_pct      NUMERIC(6,4) GENERATED ALWAYS AS (
                        CASE WHEN list_price > 0
                             THEN (list_price - cost_price) / list_price
                             ELSE NULL END) STORED,
    weight_kg       NUMERIC(8,3),
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    _batch_id       TEXT,
    _valid_from     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _valid_to       TIMESTAMPTZ,
    _is_current     BOOLEAN     NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS silver.employees (
    employee_sk     BIGSERIAL PRIMARY KEY,
    employee_id     TEXT        NOT NULL UNIQUE,
    first_name      TEXT        NOT NULL,
    last_name       TEXT        NOT NULL,
    full_name       TEXT GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    department      TEXT,
    job_title       TEXT,
    hire_date       DATE,
    region          TEXT,
    manager_id      TEXT,
    _batch_id       TEXT,
    _valid_from     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _valid_to       TIMESTAMPTZ,
    _is_current     BOOLEAN     NOT NULL DEFAULT TRUE
);

-- ─────────────────────────────────────────────────────────────
-- GOLD LAYER – Star Schema
-- ─────────────────────────────────────────────────────────────

-- Dimensions
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_sk         INTEGER     PRIMARY KEY,  -- YYYYMMDD
    full_date       DATE        NOT NULL UNIQUE,
    day_of_week     SMALLINT    NOT NULL,
    day_name        TEXT        NOT NULL,
    day_of_month    SMALLINT    NOT NULL,
    day_of_year     SMALLINT    NOT NULL,
    week_of_year    SMALLINT    NOT NULL,
    month_number    SMALLINT    NOT NULL,
    month_name      TEXT        NOT NULL,
    quarter_number  SMALLINT    NOT NULL,
    quarter_name    TEXT        NOT NULL,
    year_number     SMALLINT    NOT NULL,
    fiscal_year     SMALLINT    NOT NULL,
    fiscal_quarter  SMALLINT    NOT NULL,
    is_weekend      BOOLEAN     NOT NULL,
    is_holiday      BOOLEAN     NOT NULL DEFAULT FALSE,
    holiday_name    TEXT
);

CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_sk     BIGSERIAL   PRIMARY KEY,
    customer_id     TEXT        NOT NULL,
    full_name       TEXT        NOT NULL,
    email           TEXT,
    segment         TEXT        NOT NULL DEFAULT 'Unknown',
    city            TEXT,
    state           TEXT,
    country         TEXT        NOT NULL,
    postal_code     TEXT,
    signup_date_sk  INTEGER     REFERENCES gold.dim_date(date_sk),
    customer_tier   TEXT        NOT NULL DEFAULT 'Standard',
    -- SCD Type 2
    effective_date  DATE        NOT NULL,
    expiry_date     DATE        NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_customer_id_current
    ON gold.dim_customer (customer_id) WHERE is_current = TRUE;

CREATE TABLE IF NOT EXISTS gold.dim_product (
    product_sk      BIGSERIAL   PRIMARY KEY,
    product_id      TEXT        NOT NULL,
    product_name    TEXT        NOT NULL,
    category        TEXT        NOT NULL,
    sub_category    TEXT        NOT NULL DEFAULT 'Unknown',
    brand           TEXT        NOT NULL DEFAULT 'Generic',
    cost_price      NUMERIC(12,4),
    list_price      NUMERIC(12,4),
    price_band      TEXT,           -- Budget / Mid / Premium
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    -- SCD Type 2
    effective_date  DATE        NOT NULL,
    expiry_date     DATE        NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_product_id_current
    ON gold.dim_product (product_id) WHERE is_current = TRUE;

CREATE TABLE IF NOT EXISTS gold.dim_employee (
    employee_sk     BIGSERIAL   PRIMARY KEY,
    employee_id     TEXT        NOT NULL,
    full_name       TEXT        NOT NULL,
    department      TEXT        NOT NULL DEFAULT 'Unknown',
    job_title       TEXT        NOT NULL DEFAULT 'Unknown',
    region          TEXT,
    manager_id      TEXT,
    hire_date_sk    INTEGER     REFERENCES gold.dim_date(date_sk),
    -- SCD Type 2
    effective_date  DATE        NOT NULL,
    expiry_date     DATE        NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.dim_geography (
    geo_sk          BIGSERIAL   PRIMARY KEY,
    city            TEXT        NOT NULL,
    state           TEXT        NOT NULL,
    country         TEXT        NOT NULL,
    region          TEXT        NOT NULL,
    sub_region      TEXT,
    country_code    CHAR(2),
    UNIQUE (city, state, country)
);

CREATE TABLE IF NOT EXISTS gold.dim_sales_channel (
    channel_sk      BIGSERIAL   PRIMARY KEY,
    channel_name    TEXT        NOT NULL UNIQUE,
    channel_group   TEXT        NOT NULL,
    is_digital      BOOLEAN     NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS gold.dim_order_status (
    status_sk       BIGSERIAL   PRIMARY KEY,
    status_code     TEXT        NOT NULL UNIQUE,
    status_label    TEXT        NOT NULL,
    is_terminal     BOOLEAN     NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS gold.dim_product_category (
    category_sk     BIGSERIAL   PRIMARY KEY,
    category_name   TEXT        NOT NULL,
    sub_category    TEXT        NOT NULL,
    department      TEXT,
    UNIQUE (category_name, sub_category)
);

-- ── FACT TABLES ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.fact_sales (
    sales_sk            BIGSERIAL   PRIMARY KEY,
    order_id            TEXT        NOT NULL UNIQUE,
    order_date_sk       INTEGER     NOT NULL REFERENCES gold.dim_date(date_sk),
    ship_date_sk        INTEGER     REFERENCES gold.dim_date(date_sk),
    customer_sk         BIGINT      NOT NULL REFERENCES gold.dim_customer(customer_sk),
    product_sk          BIGINT      NOT NULL REFERENCES gold.dim_product(product_sk),
    employee_sk         BIGINT      REFERENCES gold.dim_employee(employee_sk),
    geo_sk              BIGINT      REFERENCES gold.dim_geography(geo_sk),
    channel_sk          BIGINT      REFERENCES gold.dim_sales_channel(channel_sk),
    status_sk           BIGINT      REFERENCES gold.dim_order_status(status_sk),
    -- Measures
    quantity            INTEGER     NOT NULL,
    unit_price          NUMERIC(12,4) NOT NULL,
    discount_pct        NUMERIC(5,4) NOT NULL DEFAULT 0,
    gross_revenue       NUMERIC(14,4) NOT NULL,
    discount_amount     NUMERIC(14,4) NOT NULL DEFAULT 0,
    net_revenue         NUMERIC(14,4) NOT NULL,
    cost_amount         NUMERIC(14,4),
    gross_profit        NUMERIC(14,4),
    gross_margin_pct    NUMERIC(6,4),
    days_to_ship        INTEGER,
    -- Audit
    _batch_id           TEXT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.fact_inventory (
    inventory_sk        BIGSERIAL   PRIMARY KEY,
    snapshot_date_sk    INTEGER     NOT NULL REFERENCES gold.dim_date(date_sk),
    product_sk          BIGINT      NOT NULL REFERENCES gold.dim_product(product_sk),
    geo_sk              BIGINT      REFERENCES gold.dim_geography(geo_sk),
    -- Measures
    units_on_hand       INTEGER     NOT NULL DEFAULT 0,
    units_reserved      INTEGER     NOT NULL DEFAULT 0,
    units_available     INTEGER GENERATED ALWAYS AS (units_on_hand - units_reserved) STORED,
    reorder_point       INTEGER,
    safety_stock        INTEGER,
    unit_cost           NUMERIC(12,4),
    inventory_value     NUMERIC(16,4),
    days_of_supply      NUMERIC(8,2),
    -- Audit
    _batch_id           TEXT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (snapshot_date_sk, product_sk, geo_sk)
);

CREATE TABLE IF NOT EXISTS gold.fact_customer_activity (
    activity_sk         BIGSERIAL   PRIMARY KEY,
    activity_date_sk    INTEGER     NOT NULL REFERENCES gold.dim_date(date_sk),
    customer_sk         BIGINT      NOT NULL REFERENCES gold.dim_customer(customer_sk),
    channel_sk          BIGINT      REFERENCES gold.dim_sales_channel(channel_sk),
    -- Measures (daily snapshot per customer)
    sessions            INTEGER     NOT NULL DEFAULT 0,
    page_views          INTEGER     NOT NULL DEFAULT 0,
    cart_adds           INTEGER     NOT NULL DEFAULT 0,
    checkouts           INTEGER     NOT NULL DEFAULT 0,
    orders_placed       INTEGER     NOT NULL DEFAULT 0,
    revenue             NUMERIC(14,4) NOT NULL DEFAULT 0,
    -- Audit
    _batch_id           TEXT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (activity_date_sk, customer_sk, channel_sk)
);

CREATE TABLE IF NOT EXISTS gold.fact_employee_performance (
    perf_sk             BIGSERIAL   PRIMARY KEY,
    period_date_sk      INTEGER     NOT NULL REFERENCES gold.dim_date(date_sk),
    employee_sk         BIGINT      NOT NULL REFERENCES gold.dim_employee(employee_sk),
    geo_sk              BIGINT      REFERENCES gold.dim_geography(geo_sk),
    -- Measures
    orders_processed    INTEGER     NOT NULL DEFAULT 0,
    total_revenue       NUMERIC(14,4) NOT NULL DEFAULT 0,
    avg_order_value     NUMERIC(12,4),
    quota_attainment    NUMERIC(6,4),
    -- Audit
    _batch_id           TEXT,
    _loaded_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (period_date_sk, employee_sk)
);

-- ─────────────────────────────────────────────────────────────
-- PLATINUM LAYER – Pre-aggregated KPIs
-- ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS platinum.kpi_daily_sales (
    kpi_date            DATE        NOT NULL,
    region              TEXT        NOT NULL DEFAULT 'ALL',
    channel             TEXT        NOT NULL DEFAULT 'ALL',
    category            TEXT        NOT NULL DEFAULT 'ALL',
    -- Metrics
    total_orders        INTEGER     NOT NULL DEFAULT 0,
    total_revenue       NUMERIC(16,4) NOT NULL DEFAULT 0,
    total_cost          NUMERIC(16,4) NOT NULL DEFAULT 0,
    gross_profit        NUMERIC(16,4) NOT NULL DEFAULT 0,
    gross_margin_pct    NUMERIC(6,4),
    avg_order_value     NUMERIC(12,4),
    unique_customers    INTEGER     NOT NULL DEFAULT 0,
    new_customers       INTEGER     NOT NULL DEFAULT 0,
    units_sold          INTEGER     NOT NULL DEFAULT 0,
    -- WoW / MoM
    revenue_wow_pct     NUMERIC(8,4),
    revenue_mom_pct     NUMERIC(8,4),
    -- Audit
    _refreshed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kpi_date, region, channel, category)
);

CREATE TABLE IF NOT EXISTS platinum.kpi_customer_cohorts (
    cohort_month        DATE        NOT NULL,
    months_since_first  SMALLINT    NOT NULL,
    customers_active    INTEGER     NOT NULL DEFAULT 0,
    revenue             NUMERIC(16,4) NOT NULL DEFAULT 0,
    retention_rate      NUMERIC(6,4),
    avg_revenue_per_user NUMERIC(12,4),
    _refreshed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (cohort_month, months_since_first)
);

CREATE TABLE IF NOT EXISTS platinum.kpi_product_performance (
    kpi_month           DATE        NOT NULL,
    product_id          TEXT        NOT NULL,
    product_name        TEXT        NOT NULL,
    category            TEXT        NOT NULL,
    units_sold          INTEGER     NOT NULL DEFAULT 0,
    revenue             NUMERIC(16,4) NOT NULL DEFAULT 0,
    gross_profit        NUMERIC(16,4) NOT NULL DEFAULT 0,
    margin_pct          NUMERIC(6,4),
    orders_count        INTEGER     NOT NULL DEFAULT 0,
    rank_by_revenue     INTEGER,
    rank_by_units       INTEGER,
    _refreshed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kpi_month, product_id)
);

-- ─────────────────────────────────────────────────────────────
-- INDEXES
-- ─────────────────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_fact_sales_order_date    ON gold.fact_sales (order_date_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer      ON gold.fact_sales (customer_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product       ON gold.fact_sales (product_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_channel       ON gold.fact_sales (channel_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_net_rev       ON gold.fact_sales (net_revenue);
CREATE INDEX IF NOT EXISTS idx_silver_orders_date       ON silver.orders (order_date);
CREATE INDEX IF NOT EXISTS idx_silver_orders_customer   ON silver.orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_kpi_daily_date           ON platinum.kpi_daily_sales (kpi_date);

-- ─────────────────────────────────────────────────────────────
-- SEED: dim_date (2020-01-01 → 2026-12-31)
-- ─────────────────────────────────────────────────────────────
INSERT INTO gold.dim_date
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER              AS date_sk,
    d                                             AS full_date,
    EXTRACT(DOW  FROM d)::SMALLINT               AS day_of_week,
    TO_CHAR(d, 'Day')                             AS day_name,
    EXTRACT(DAY  FROM d)::SMALLINT               AS day_of_month,
    EXTRACT(DOY  FROM d)::SMALLINT               AS day_of_year,
    EXTRACT(WEEK FROM d)::SMALLINT               AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT              AS month_number,
    TO_CHAR(d, 'Month')                           AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT            AS quarter_number,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT         AS quarter_name,
    EXTRACT(YEAR FROM d)::SMALLINT               AS year_number,
    EXTRACT(YEAR FROM d)::SMALLINT               AS fiscal_year,
    EXTRACT(QUARTER FROM d)::SMALLINT            AS fiscal_quarter,
    EXTRACT(DOW FROM d) IN (0, 6)                AS is_weekend,
    FALSE                                         AS is_holiday,
    NULL                                          AS holiday_name
FROM generate_series('2020-01-01'::DATE, '2026-12-31'::DATE, '1 day') AS d
ON CONFLICT DO NOTHING;

-- SEED: Sales channels
INSERT INTO gold.dim_sales_channel (channel_name, channel_group, is_digital)
VALUES
    ('Online Direct',     'Digital',   TRUE),
    ('Marketplace',       'Digital',   TRUE),
    ('Mobile App',        'Digital',   TRUE),
    ('Retail Store',      'Physical',  FALSE),
    ('Distributor',       'Wholesale', FALSE),
    ('Telesales',         'Direct',    FALSE),
    ('Partner Portal',    'Digital',   TRUE)
ON CONFLICT DO NOTHING;

-- SEED: Order statuses
INSERT INTO gold.dim_order_status (status_code, status_label, is_terminal)
VALUES
    ('PENDING',    'Pending',    FALSE),
    ('CONFIRMED',  'Confirmed',  FALSE),
    ('SHIPPED',    'Shipped',    FALSE),
    ('DELIVERED',  'Delivered',  TRUE),
    ('CANCELLED',  'Cancelled',  TRUE),
    ('RETURNED',   'Returned',   TRUE),
    ('REFUNDED',   'Refunded',   TRUE)
ON CONFLICT DO NOTHING;

-- Grant permissions
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA bronze    TO nexus;
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA silver    TO nexus;
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA gold      TO nexus;
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA platinum  TO nexus;
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA public    TO nexus;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA bronze    TO nexus;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA silver    TO nexus;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA gold      TO nexus;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA platinum  TO nexus;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public    TO nexus;
