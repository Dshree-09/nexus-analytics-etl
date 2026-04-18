# Nexus Analytics – Architecture & Design Document

## 1. System Overview

Nexus Analytics is a production-grade data warehouse pipeline built around the
**Medallion Architecture** (Bronze → Silver → Gold → Platinum), orchestrated by
Apache Airflow, transformed via dbt, and quality-gated by Great Expectations.

### Key Engineering Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Warehouse DB | PostgreSQL 15 | Full SQL, JSONB support, free, excellent for 10–100GB warehouses |
| Orchestration | Apache Airflow 2.8 | Industry standard, rich UI, extensible operators |
| Transformation | dbt 1.7 | SQL-first, lineage, auto-docs, incremental patterns |
| Data Quality | Great Expectations 0.18 | Declarative suites, data docs, CI-ready |
| Containerisation | Docker + Compose | Reproducible, portable, no cloud lock-in |
| SCD Strategy | Type 2 | Full historical tracking for customer/product/employee dims |
| Fact Grain | One row per order | Cleanest, most flexible for ad-hoc slicing |

---

## 2. Medallion Layer Specifications

### 2.1 Bronze (Raw Landing)
- **Purpose:** Ingest data exactly as received – no transformations
- **Retention:** Rolling 90 days of raw CSVs kept on disk
- **Schema:** Wide TEXT columns, no constraints, `_ingested_at` audit column
- **Key tables:** `raw_orders`, `raw_customers`, `raw_products`, `raw_employees`, `raw_events`
- **Latency:** Near-real-time capable; current schedule: daily batch

### 2.2 Silver (Cleansed & Conformed)
- **Purpose:** Apply type casting, deduplication, validation, and SCD tracking
- **Quality gates:** >99.0% completeness, no negative quantities, valid date ranges
- **SCD columns:** `_valid_from`, `_valid_to`, `_is_current`
- **Key tables:** `orders`, `customers`, `products`, `employees`
- **Rejection handling:** Bad rows written to `silver.v_quality_issues` view

### 2.3 Gold (Star Schema)
- **Purpose:** Business-ready dimensional model for BI tools
- **Design:** Kimball-style star schema, SCD Type 2 dimensions

#### Fact Tables (4)
```
fact_sales                – grain: order
  ├── order_date_sk  → dim_date
  ├── customer_sk    → dim_customer  (SCD2)
  ├── product_sk     → dim_product   (SCD2)
  ├── channel_sk     → dim_sales_channel
  ├── status_sk      → dim_order_status
  └── measures: quantity, unit_price, gross_revenue,
                net_revenue, gross_profit, gross_margin_pct,
                discount_amount, days_to_ship

fact_inventory            – grain: product × geography × date
  └── measures: units_on_hand, units_reserved,
                inventory_value, days_of_supply

fact_customer_activity    – grain: customer × channel × date
  └── measures: sessions, page_views, cart_adds,
                checkouts, orders_placed, revenue

fact_employee_performance – grain: employee × month
  └── measures: orders_processed, total_revenue,
                avg_order_value, quota_attainment
```

#### Dimension Tables (8)
```
dim_date          – 2020-01-01 to 2026-12-31 (pre-seeded)
dim_customer      – SCD Type 2, customer tier, segment
dim_product       – SCD Type 2, price band, margin_pct
dim_employee      – SCD Type 2, department, hire date
dim_geography     – city/state/country/region lookup
dim_sales_channel – channel group, is_digital flag
dim_order_status  – lifecycle status, is_terminal flag
dim_product_category – category/subcategory hierarchy
```

### 2.4 Platinum (Serving Layer)
- **Purpose:** Pre-aggregated KPIs for dashboards, avoiding live fan-out queries
- **Refresh:** Full table rebuild nightly (post-gold dbt run)
- **Key models:**
  - `kpi_daily_sales` – daily metrics with WoW/MoM, filterable by region/channel/category
  - `kpi_customer_cohorts` – monthly retention matrix
  - `kpi_product_performance` – revenue & unit rankings by product/month

---

## 3. Pipeline Orchestration

### DAG Structure

```
nexus_etl_pipeline (daily @ 02:00 UTC)
│
├── generate_batch_id
├── health_check
│
└── data_generation/
    └── generate_synthetic_data (300K orders, 5K customers, ...)
        │
        └── bronze_ingestion/ (5 parallel tasks)
            ├── ingest_customers
            ├── ingest_products
            ├── ingest_employees
            ├── ingest_orders
            └── ingest_events
                │
                └── data_quality/
                    ├── dq_bronze
                    └── dq_silver (after transform)
                        │
                        └── silver_transform/
                            └── transform_silver
                                │
                                └── gold_layer_dbt/
                                    ├── dbt_deps
                                    ├── dbt_run_dimensions
                                    ├── dbt_run_facts
                                    └── dbt_test_gold
                                        │
                                        └── platinum_layer_dbt/
                                            ├── dbt_run_platinum
                                            ├── dbt_test_platinum
                                            └── dbt_generate_docs
                                                │
                                                └── record_pipeline_metrics
```

### Performance Optimizations

The original 4-hour pipeline was reduced to ~45 minutes through:

1. **Parallel Bronze Ingestion** – 5 entity tables loaded simultaneously
2. **Incremental dbt Models** – fact tables only process records changed in last 3 days
3. **Batch INSERT with execute_values** – 1000-row page size, 10x faster than row-by-row
4. **Database Indexes** – B-tree indexes on all FK columns and frequently filtered date columns
5. **dbt Threads = 4** – 4 concurrent model runs
6. **Materialized Views** – Platinum layer pre-computed; BI queries hit materialized tables, not raw facts

---

## 4. Data Quality Framework

### Quality Gates Per Layer

| Layer | Check Type | Target | Action on Fail |
|-------|-----------|--------|----------------|
| Bronze | Row count, key not-null | >1000 rows, 0 nulls on PKs | Airflow task warning |
| Silver | Completeness, range, uniqueness | >99% completeness | Reject row, log to audit |
| Gold | dbt schema tests (unique, not_null, relationships) | 100% pass | Fail DAG task |
| Platinum | Singular SQL tests (margin, date SK) | 0 violations | Fail DAG task |

### DQ Score Calculation
```
dq_score = (passed_checks / total_checks) * 100
Alert threshold: < 99.0%
Pipeline_runs table records score for every layer every run.
```

---

## 5. Slowly Changing Dimensions (SCD Type 2)

All three business entity dimensions (`dim_customer`, `dim_product`, `dim_employee`)
implement SCD Type 2:

```sql
-- Current record lookup (always use this)
SELECT * FROM gold.dim_customer
WHERE customer_id = 'CUST-000001'
  AND is_current = TRUE;

-- Full history for a customer
SELECT * FROM gold.dim_customer
WHERE customer_id = 'CUST-000001'
ORDER BY effective_date;

-- Point-in-time join (as of a specific date)
SELECT * FROM gold.dim_customer
WHERE customer_id = 'CUST-000001'
  AND effective_date <= '2023-06-01'
  AND expiry_date    > '2023-06-01';
```

---

## 6. Infrastructure

### Docker Services

| Container | Image | Ports | Purpose |
|-----------|-------|-------|---------|
| `postgres-dw` | postgres:15 | 5432 | Data warehouse |
| `postgres-airflow` | postgres:15 | 5433 | Airflow metadata |
| `airflow-webserver` | nexus-airflow | 8080 | Airflow UI |
| `airflow-scheduler` | nexus-airflow | – | DAG execution |
| `airflow-init` | nexus-airflow | – | One-time DB init |
| `pgadmin` | pgadmin4 | 5050 | DB GUI |

### Resource Requirements

| Component | Min RAM | Recommended |
|-----------|---------|-------------|
| postgres-dw | 512 MB | 2 GB |
| postgres-airflow | 256 MB | 512 MB |
| airflow-webserver | 1 GB | 2 GB |
| airflow-scheduler | 1 GB | 2 GB |
| **Total** | **~3 GB** | **~7 GB** |

---

## 7. Monitoring

- **Airflow UI** – DAG run history, task logs, SLA misses
- `nexus_monitoring` DAG – hourly health checks:
  - Revenue anomaly detection (>40% day-over-day drop)
  - Data freshness check (stale if no orders in 24h)
  - Row count audit across all layers
- `public.pipeline_runs` – central audit table for every run
- `public.v_pipeline_health` – 7-day rolling health summary view
- `silver.v_quality_issues` – surfaces lingering data anomalies

---

## 8. Extension Points

To add a new data source:

1. Add raw table to `sql/ddl/01_init_warehouse.sql` (bronze schema)
2. Add entity to `ENTITY_MAP` in `scripts/ingest_bronze.py`
3. Add transform logic in `scripts/transform_silver.py`
4. Add GE expectations in `great_expectations/expectations/`
5. Create dbt models in `dbt/models/gold/` and `dbt/models/platinum/`
6. Add Airflow task to `airflow/dags/nexus_etl_pipeline.py`
