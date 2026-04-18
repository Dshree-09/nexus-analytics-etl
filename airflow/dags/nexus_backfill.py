"""
Nexus Analytics – Historical Backfill DAG
Run once to populate all layers from the beginning of time.
Parameterized via Airflow Variables or manual trigger with conf.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, date

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable

log = logging.getLogger(__name__)

default_args = {
    "owner":            "nexus-data-eng",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
}


def _backfill_silver(**context):
    """Re-run silver transforms for a specified historical batch."""
    import subprocess, sys, uuid
    batch_id = f"backfill-{uuid.uuid4().hex[:8]}"
    cmd = [
        sys.executable,
        "/opt/airflow/scripts/transform_silver.py",
        "--batch-id", batch_id,
        "--run-date", context["ds"],
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    log.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(result.stderr)


with DAG(
    dag_id="nexus_backfill",
    default_args=default_args,
    description="One-time historical backfill for all layers",
    schedule_interval=None,   # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["nexus", "backfill", "ops"],
    params={
        "start_date": "2022-01-01",
        "end_date":   "2024-12-31",
    },
) as dag:

    start = EmptyOperator(task_id="backfill_start")
    end   = EmptyOperator(task_id="backfill_complete")

    generate_all = BashOperator(
        task_id="generate_full_dataset",
        bash_command=(
            "python /opt/airflow/scripts/generate_data.py "
            "--output /opt/airflow/data/sample "
            "--orders 300000 "
            "--customers 5000 "
            "--products 500 "
            "--employees 200 "
            "--events 250000"
        ),
    )

    ingest_all_bronze = BashOperator(
        task_id="ingest_all_bronze",
        bash_command=(
            "python /opt/airflow/scripts/ingest_bronze.py "
            "--truncate "
            "--run-date {{ ds }}"
        ),
    )

    transform_all_silver = PythonOperator(
        task_id="transform_all_silver",
        python_callable=_backfill_silver,
    )

    dbt_full_refresh = BashOperator(
        task_id="dbt_full_refresh",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt run --full-refresh "
            "--profiles-dir /opt/airflow/dbt "
            "--target prod"
        ),
    )

    dbt_test_all = BashOperator(
        task_id="dbt_test_all",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt test "
            "--profiles-dir /opt/airflow/dbt "
            "--target prod"
        ),
    )

    (
        start
        >> generate_all
        >> ingest_all_bronze
        >> transform_all_silver
        >> dbt_full_refresh
        >> dbt_test_all
        >> end
    )
