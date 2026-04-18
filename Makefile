# =============================================================
# Nexus Analytics – Makefile
# =============================================================
.PHONY: help up down build rebuild logs shell-airflow \
        dbt-run dbt-test dbt-docs generate-data ingest-bronze \
        transform-silver run-dq trigger-pipeline trigger-backfill \
        test psql-dw psql-airflow status

AIRFLOW_SVC  := airflow-scheduler
DW_SVC       := postgres-dw
COMPOSE      := docker compose

# ── Help ──────────────────────────────────────────────────────
help:
	@echo ""
	@echo "Nexus Analytics – Available Make Targets"
	@echo "─────────────────────────────────────────────────────"
	@echo "  make up              Start all services"
	@echo "  make down            Stop all services"
	@echo "  make build           Build Docker images"
	@echo "  make rebuild         Rebuild images from scratch"
	@echo "  make logs            Tail all logs"
	@echo "  make status          Show container health"
	@echo ""
	@echo "  make generate-data   Generate 500K+ synthetic records"
	@echo "  make ingest-bronze   Run bronze ingestion"
	@echo "  make transform-silver Run silver transform"
	@echo "  make run-dq LAYER=silver  Run DQ checks"
	@echo ""
	@echo "  make dbt-run         Run all dbt models"
	@echo "  make dbt-test        Run all dbt tests"
	@echo "  make dbt-docs        Generate dbt documentation"
	@echo ""
	@echo "  make trigger-pipeline  Trigger main ETL DAG"
	@echo "  make trigger-backfill  Trigger backfill DAG"
	@echo ""
	@echo "  make test            Run Python unit tests"
	@echo "  make psql-dw         Connect to data warehouse"
	@echo "  make shell-airflow   Shell into Airflow scheduler"
	@echo ""

# ── Infrastructure ────────────────────────────────────────────
up:
	$(COMPOSE) up -d
	@echo "Services started. Airflow UI: http://localhost:8080"

down:
	$(COMPOSE) down

build:
	$(COMPOSE) build

rebuild:
	$(COMPOSE) build --no-cache

logs:
	$(COMPOSE) logs -f

status:
	$(COMPOSE) ps

# ── ETL Pipeline ─────────────────────────────────────────────
generate-data:
	$(COMPOSE) exec $(AIRFLOW_SVC) python /opt/airflow/scripts/generate_data.py \
		--output /opt/airflow/data/sample \
		--orders 300000 \
		--customers 5000 \
		--inject-issues

ingest-bronze:
	$(COMPOSE) exec $(AIRFLOW_SVC) python /opt/airflow/scripts/ingest_bronze.py \
		--truncate

transform-silver:
	$(COMPOSE) exec $(AIRFLOW_SVC) python /opt/airflow/scripts/transform_silver.py \
		--batch-id manual-$(shell date +%Y%m%d)

run-dq:
	$(COMPOSE) exec $(AIRFLOW_SVC) python /opt/airflow/scripts/run_dq_checks.py \
		--layer $(or $(LAYER),silver)

# ── dbt ──────────────────────────────────────────────────────
dbt-deps:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt deps --profiles-dir /opt/airflow/dbt"

dbt-run: dbt-deps
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt run --profiles-dir /opt/airflow/dbt --target prod"

dbt-run-full:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt run --full-refresh --profiles-dir /opt/airflow/dbt --target prod"

dbt-test:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt test --profiles-dir /opt/airflow/dbt --target prod"

dbt-docs:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt docs generate --profiles-dir /opt/airflow/dbt && dbt docs serve --port 8001"

dbt-select:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash -c \
		"cd /opt/airflow/dbt && dbt run --select $(or $(SELECT),gold) \
		--profiles-dir /opt/airflow/dbt --target prod"

# ── Airflow DAGs ──────────────────────────────────────────────
trigger-pipeline:
	$(COMPOSE) exec $(AIRFLOW_SVC) airflow dags trigger nexus_etl_pipeline

trigger-backfill:
	$(COMPOSE) exec $(AIRFLOW_SVC) airflow dags trigger nexus_backfill

list-dags:
	$(COMPOSE) exec $(AIRFLOW_SVC) airflow dags list

dag-status:
	$(COMPOSE) exec $(AIRFLOW_SVC) airflow dags list-runs -d nexus_etl_pipeline --limit 5

# ── Testing ───────────────────────────────────────────────────
test:
	$(COMPOSE) exec $(AIRFLOW_SVC) pytest /opt/airflow/tests/ -v --tb=short

# ── Database ──────────────────────────────────────────────────
psql-dw:
	$(COMPOSE) exec $(DW_SVC) psql -U nexus -d nexus_analytics

psql-airflow:
	$(COMPOSE) exec postgres-airflow psql -U airflow -d airflow

shell-airflow:
	$(COMPOSE) exec $(AIRFLOW_SVC) bash

# ── Full pipeline run (manual) ────────────────────────────────
run-full-pipeline: generate-data ingest-bronze transform-silver run-dq dbt-run
	@echo "✅ Full pipeline complete"
