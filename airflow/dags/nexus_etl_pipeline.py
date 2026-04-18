"""
Nexus Analytics – Master ETL Pipeline DAG
Orchestrates: Data Generation → Bronze → Silver → Gold (dbt) → Platinum → DQ Checks
Run time optimized from ~4h → ~45min via parallel task groups.
"""
from __future__ import annotations

import os
import uuid
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

log = logging.getLogger(__name__)

# ── Default args ──────────────────────────────────────────────
default_args = {
    "owner":             "nexus-data-eng",
    "depends_on_past":   False,
    "email_on_failure":  False,
    "email_on_retry":    False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=3),
    "execution_timeout": timedelta(hours=2),
}

# ── DAG ───────────────────────────────────────────────────────
with DAG(
    dag_id="nexus_etl_pipeline",
    default_args=default_args,
    description="Production ETL: Raw → Bronze → Silver → Gold → Platinum",
    schedule_interval="0 2 * * *",   # Daily at 02:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nexus", "etl", "production"],
    doc_md="""
## Nexus Analytics ETL Pipeline

**Architecture:** Medallion (Bronze → Silver → Gold → Platinum)
**Target:** 500K+ records / day with 99.9% data quality

### Layer Responsibilities
| Layer    | Purpose                        | Technology     |
|----------|-------------------------------|----------------|
| Bronze   | Raw landing (as-is ingest)    | Python + COPY  |
| Silver   | Clean, type, deduplicate      | Python pandas  |
| Gold     | Star-schema dims & facts      | dbt            |
| Platinum | KPI aggregations & reporting  | dbt + SQL      |

### Performance
- Parallelised extraction across 5 entity types
- dbt incremental models for fact tables
- Materialized platinum views refreshed nightly
    """,
) as dag:

    # ── TASK: Generate batch ID ───────────────────────────────
    def _generate_batch_id(**context):
        batch_id = f"batch-{context['ds_nodash']}-{uuid.uuid4().hex[:6]}"
        context["ti"].xcom_push(key="batch_id", value=batch_id)
        log.info(f"Batch ID: {batch_id}")
        return batch_id

    generate_batch_id = PythonOperator(
        task_id="generate_batch_id",
        python_callable=_generate_batch_id,
    )

    # ── TASK: Health checks ───────────────────────────────────
    def _check_dw_health(**context):
        hook = PostgresHook(postgres_conn_id="nexus_dw")
        result = hook.get_first("SELECT COUNT(*) FROM gold.dim_date")
        assert result[0] > 0, "dim_date is empty!"
        log.info(f"DW health check passed. dim_date has {result[0]:,} rows.")

    health_check = PythonOperator(
        task_id="health_check",
        python_callable=_check_dw_health,
    )

    start = EmptyOperator(task_id="pipeline_start")
    end   = EmptyOperator(task_id="pipeline_complete")

    # ── TASK GROUP: Data Generation ───────────────────────────
    with TaskGroup("data_generation") as tg_generate:
        generate_data = BashOperator(
            task_id="generate_synthetic_data",
            bash_command=(
                "python /opt/airflow/scripts/generate_data.py "
                "--output /opt/airflow/data/sample "
                "--orders 300000 "
                "--customers 5000 "
                "--inject-issues"
            ),
        )

    # ── TASK GROUP: Bronze Ingestion (parallel) ───────────────
    with TaskGroup("bronze_ingestion") as tg_bronze:

        def _ingest_bronze(entity: str, **context):
            import subprocess, sys
            batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id", key="batch_id")
            cmd = [
                sys.executable,
                "/opt/airflow/scripts/ingest_bronze.py",
                "--entities", entity,
                "--batch-id", batch_id,
                "--run-date", context["ds"],
            ]
            result = subprocess.run(cmd, capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(f"Bronze ingest {entity} failed:\n{result.stderr}")
            log.info(result.stdout)

        for entity in ["customers", "products", "employees", "orders", "events"]:
            PythonOperator(
                task_id=f"ingest_{entity}",
                python_callable=_ingest_bronze,
                op_kwargs={"entity": entity},
            )

    # ── TASK GROUP: Silver Transformation ────────────────────
    with TaskGroup("silver_transform") as tg_silver:

        def _transform_silver(**context):
            import subprocess, sys
            batch_id = context["ti"].xcom_pull(task_ids="generate_batch_id", key="batch_id")
            cmd = [
                sys.executable,
                "/opt/airflow/scripts/transform_silver.py",
                "--batch-id", batch_id,
                "--run-date", context["ds"],
            ]
            result = subprocess.run(cmd, capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(f"Silver transform failed:\n{result.stderr}")
            log.info(result.stdout)

        transform_silver = PythonOperator(
            task_id="transform_silver",
            python_callable=_transform_silver,
        )

    # ── TASK GROUP: Data Quality (Great Expectations) ─────────
    with TaskGroup("data_quality") as tg_dq:

        def _run_dq_checks(layer: str, **context):
            """Run Great Expectations checkpoint for given layer."""
            import subprocess, sys
            cmd = [
                sys.executable,
                "/opt/airflow/scripts/run_dq_checks.py",
                "--layer", layer,
                "--run-date", context["ds"],
            ]
            result = subprocess.run(cmd, capture_output=True, text=True)
            log.info(result.stdout)
            if result.returncode != 0:
                log.warning(f"DQ check {layer} reported issues:\n{result.stderr}")
                # Non-fatal – record but continue
            return result.returncode == 0

        dq_bronze = PythonOperator(
            task_id="dq_bronze",
            python_callable=_run_dq_checks,
            op_kwargs={"layer": "bronze"},
        )
        dq_silver = PythonOperator(
            task_id="dq_silver",
            python_callable=_run_dq_checks,
            op_kwargs={"layer": "silver"},
        )

    # ── TASK GROUP: Gold Layer (dbt) ──────────────────────────
    with TaskGroup("gold_layer_dbt") as tg_gold:

        dbt_deps = BashOperator(
            task_id="dbt_deps",
            bash_command="cd /opt/airflow/dbt && dbt deps --profiles-dir /opt/airflow/dbt",
        )

        dbt_run_dims = BashOperator(
            task_id="dbt_run_dimensions",
            bash_command=(
                "cd /opt/airflow/dbt && dbt run "
                "--select tag:dimension "
                "--profiles-dir /opt/airflow/dbt "
                "--target prod"
            ),
        )

        dbt_run_facts = BashOperator(
            task_id="dbt_run_facts",
            bash_command=(
                "cd /opt/airflow/dbt && dbt run "
                "--select tag:fact "
                "--profiles-dir /opt/airflow/dbt "
                "--target prod"
            ),
        )

        dbt_test_gold = BashOperator(
            task_id="dbt_test_gold",
            bash_command=(
                "cd /opt/airflow/dbt && dbt test "
                "--select gold "
                "--profiles-dir /opt/airflow/dbt "
                "--target prod"
            ),
        )

        dbt_deps >> dbt_run_dims >> dbt_run_facts >> dbt_test_gold

    # ── TASK GROUP: Platinum Layer (dbt) ─────────────────────
    with TaskGroup("platinum_layer_dbt") as tg_platinum:

        dbt_run_platinum = BashOperator(
            task_id="dbt_run_platinum",
            bash_command=(
                "cd /opt/airflow/dbt && dbt run "
                "--select platinum "
                "--profiles-dir /opt/airflow/dbt "
                "--target prod"
            ),
        )

        dbt_test_platinum = BashOperator(
            task_id="dbt_test_platinum",
            bash_command=(
                "cd /opt/airflow/dbt && dbt test "
                "--select platinum "
                "--profiles-dir /opt/airflow/dbt "
                "--target prod"
            ),
        )

        dbt_docs = BashOperator(
            task_id="dbt_generate_docs",
            bash_command=(
                "cd /opt/airflow/dbt && dbt docs generate "
                "--profiles-dir /opt/airflow/dbt --target prod"
            ),
        )

        dbt_run_platinum >> dbt_test_platinum >> dbt_docs

    # ── TASK: Post-pipeline metrics ───────────────────────────
    def _record_pipeline_metrics(**context):
        hook = PostgresHook(postgres_conn_id="nexus_dw")
        metrics = hook.get_records("""
            SELECT
                (SELECT COUNT(*) FROM silver.orders)     AS silver_orders,
                (SELECT COUNT(*) FROM gold.fact_sales)   AS gold_facts,
                (SELECT COUNT(*) FROM gold.dim_customer) AS gold_customers,
                (SELECT COUNT(*) FROM platinum.kpi_daily_sales) AS platinum_kpis
        """)
        if metrics:
            row = metrics[0]
            log.info("=" * 60)
            log.info("Pipeline Metrics:")
            log.info(f"  Silver orders  : {row[0]:,}")
            log.info(f"  Gold facts     : {row[1]:,}")
            log.info(f"  Gold customers : {row[2]:,}")
            log.info(f"  Platinum KPIs  : {row[3]:,}")
            log.info("=" * 60)

    record_metrics = PythonOperator(
        task_id="record_pipeline_metrics",
        python_callable=_record_pipeline_metrics,
    )

    # ── DAG Dependencies ──────────────────────────────────────
    (
        start
        >> [generate_batch_id, health_check]
        >> tg_generate
        >> tg_bronze
        >> tg_dq
        >> tg_silver
        >> tg_gold
        >> tg_platinum
        >> record_metrics
        >> end
    )
