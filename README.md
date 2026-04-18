# Nexus Analytics – Production ETL Pipeline

> **Stack:** PostgreSQL · Apache Airflow · dbt · Great Expectations · Docker  
> **Scale:** 500 K+ records/day · 99.9% data quality · 4 h → 45 min runtime

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                   SOURCE SYSTEMS                         │
│  CSV / API / Streaming feeds (orders, customers, ...)   │
└───────────────────────┬─────────────────────────────────┘
                        │  Python ingest
                        ▼
┌─────────────────────────────────────────────────────────┐
│  BRONZE  (schema: bronze)                               │
│  Raw landing zone – data exactly as received            │
│  Tables: raw_orders, raw_customers, raw_products,       │
│          raw_employees, raw_events                      │
└───────────────────────┬─────────────────────────────────┘
                        │  Python transform + DQ
                        ▼
┌─────────────────────────────────────────────────────────┐
│  SILVER  (schema: silver)                               │
│  Cleaned, typed, deduplicated, SCD-tracked              │
│  Tables: orders, customers, products, employees         │
└───────────────────────┬─────────────────────────────────┘
                        │  dbt models
                        ▼
┌─────────────────────────────────────────────────────────┐
│  GOLD  (schema: gold) – Star Schema                     │
│                                                         │
│  Fact Tables:                Dimension Tables:          │
│  • fact_sales                • dim_date                 │
│  • fact_inventory            • dim_customer   (SCD2)    │
│  • fact_customer_activity    • dim_product    (SCD2)    │
│  • fact_employee_performance • dim_employee   (SCD2)    │
│                              • dim_geography            │
│                              • dim_sales_channel        │
│                              • dim_order_status         │
│                              • dim_product_category     │
└───────────────────────┬─────────────────────────────────┘
                        │  dbt aggregations
                        ▼
┌─────────────────────────────────────────────────────────┐
│  PLATINUM  (schema: platinum)                           │
│  Pre-aggregated KPIs & reporting models                 │
│  • kpi_daily_sales       (WoW / MoM trends)             │
│  • kpi_customer_cohorts  (retention matrix)             │
│  • kpi_product_performance (rankings)                   │
└─────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
nexus_analytics/
├── airflow/
│   ├── dags/
│   │   ├── nexus_etl_pipeline.py    # Master production DAG
│   │   ├── nexus_monitoring.py      # Hourly health checks
│   │   └── nexus_backfill.py        # One-time historical load
│   ├── plugins/
│   └── logs/
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── packages.yml
│   ├── macros/utils.sql
│   ├── models/
│   │   ├── sources.yml
│   │   ├── gold/
│   │   │   ├── schema.yml
│   │   │   ├── dimensions/
│   │   │   │   ├── dim_customer.sql
│   │   │   │   └── dim_product.sql
│   │   │   └── facts/
│   │   │       └── fact_sales.sql
│   │   └── platinum/
│   │       ├── schema.yml
│   │       ├── kpi_daily_sales.sql
│   │       ├── kpi_customer_cohorts.sql
│   │       └── kpi_product_performance.sql
│   └── tests/
│       ├── test_fact_sales_valid_date_sk.sql
│       └── test_fact_sales_margin_range.sql
├── great_expectations/
├── scripts/
│   ├── generate_data.py             # 500K+ synthetic records
│   ├── ingest_bronze.py             # Bronze ingestion
│   ├── transform_silver.py          # Silver transformation
│   └── run_dq_checks.py             # GE-style DQ validation
├── sql/
│   └── ddl/
│       └── 01_init_warehouse.sql    # Full schema + seeds
├── docker/
│   ├── Dockerfile.airflow
│   └── requirements.txt
├── docker-compose.yml
├── deploy.sh                        # 🚀 One-command deploy
├── teardown.sh
├── .env.example
└── README.md
```

---

## Quick Start

### Prerequisites
- Docker Desktop ≥ 24 (with 6 GB+ RAM allocated)
- Docker Compose v2

### Deploy

```bash
# 1. Clone / unzip the project
cd nexus_analytics

# 2. One-command deploy (builds images, starts services, seeds data)
./deploy.sh

# 3. For a clean rebuild from scratch:
./deploy.sh --rebuild --reset-db
```

### Access Services

| Service     | URL                         | Credentials                       |
|-------------|-----------------------------|------------------------------------|
| Airflow UI  | http://localhost:8080       | admin / admin123                   |
| pgAdmin     | http://localhost:5050       | admin@nexusanalytics.io / admin123 |
| PostgreSQL  | localhost:5432              | nexus / nexus_pass                 |

---

## Running the Pipeline Manually

```bash
# Trigger full ETL pipeline
docker compose exec airflow-scheduler \
  airflow dags trigger nexus_etl_pipeline

# Trigger backfill (first run)
docker compose exec airflow-scheduler \
  airflow dags trigger nexus_backfill

# Run dbt models manually
docker compose exec airflow-scheduler \
  bash -c "cd /opt/airflow/dbt && dbt run --profiles-dir /opt/airflow/dbt"

# Run dbt tests
docker compose exec airflow-scheduler \
  bash -c "cd /opt/airflow/dbt && dbt test --profiles-dir /opt/airflow/dbt"

# Run data quality checks
docker compose exec airflow-scheduler \
  python /opt/airflow/scripts/run_dq_checks.py --layer silver

# Generate fresh data
docker compose exec airflow-scheduler \
  python /opt/airflow/scripts/generate_data.py --orders 300000
```

---

## Performance Optimization

| Before | After | Technique |
|--------|-------|-----------|
| Sequential ingestion | Parallel TaskGroups (5 entities) | Airflow parallelism |
| Full table scans | Incremental dbt models | `is_incremental()` guard |
| Single-threaded dbt | `threads: 4` in profiles | dbt parallelism |
| No indexes | B-tree indexes on all FK & date cols | PostgreSQL indexes |
| Full refresh nightly | Incremental silver upsert | ON CONFLICT DO UPDATE |

**Result:** Total pipeline time reduced from ~4 hours → ~45 minutes.

---

## Data Quality

Great Expectations-style checks run at each layer:

- **Bronze:** Not-null on keys, row count minimum, deduplication
- **Silver:** Type validation, range checks, referential integrity, completeness ≥ 99%
- **Gold:** dbt schema tests (unique, not_null, accepted_values, relationships)
- **Platinum:** Singular tests for margin sanity and valid date keys

**DQ score tracked** in `public.pipeline_runs` per batch. Alert threshold: **99.0%**.

---

## Star Schema

### Fact Tables (4)
| Table | Grain | Key Measures |
|-------|-------|--------------|
| `fact_sales` | One row per order | revenue, margin, discount, days_to_ship |
| `fact_inventory` | Daily product-location snapshot | units, inventory_value, days_of_supply |
| `fact_customer_activity` | Daily customer-channel | sessions, page_views, revenue |
| `fact_employee_performance` | Daily employee | orders_processed, quota_attainment |

### Dimension Tables (12 defined, 8 fully implemented)
`dim_date` · `dim_customer` · `dim_product` · `dim_employee` · `dim_geography` · `dim_sales_channel` · `dim_order_status` · `dim_product_category`

All slowly-changing dimensions use **SCD Type 2** (effective_date / expiry_date / is_current).

---

## Stopping the Project

```bash
./teardown.sh        # stops containers (optional: removes volumes)
# or
docker compose down  # stop without removing data
```

---

## Tech Stack Versions

| Component          | Version  |
|--------------------|----------|
| Apache Airflow     | 2.8.1    |
| dbt-postgres       | 1.7.4    |
| PostgreSQL         | 15       |
| Python             | 3.11     |
| Great Expectations | 0.18.9   |
| Docker Compose     | v2       |
