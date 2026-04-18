"""
Nexus Analytics – Pipeline Monitoring DAG
Runs hourly lightweight checks, tracks SLA, and surfaces anomalies.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

default_args = {
    "owner":            "nexus-ops",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=1),
}

ANOMALY_THRESHOLDS = {
    "revenue_drop_pct":         -0.40,   # 40% day-over-day drop
    "order_count_drop_pct":     -0.50,
    "null_customer_pct_max":     0.01,   # >1% nulls = alert
    "dq_score_min":             99.0,    # DQ score below 99%
}


def _check_pipeline_health(**context):
    hook = PostgresHook(postgres_conn_id="nexus_dw")

    # Recent pipeline runs
    runs = hook.get_records("""
        SELECT dag_id, run_date, layer, status, dq_pass_pct, records_written
        FROM public.pipeline_runs
        WHERE run_date >= current_date - 2
        ORDER BY started_at DESC
        LIMIT 20
    """)

    failed = [r for r in runs if r[3] == "failed"]
    warnings = [r for r in runs if r[4] and r[4] < ANOMALY_THRESHOLDS["dq_score_min"]]

    log.info(f"Recent pipeline runs: {len(runs)}")
    log.info(f"Failed runs: {len(failed)}")
    log.info(f"DQ warnings: {len(warnings)}")

    for r in failed:
        log.error(f"  FAILED: {r[0]} on {r[1]} layer={r[2]}")
    for r in warnings:
        log.warning(f"  DQ LOW: {r[0]} on {r[1]} layer={r[2]} dq={r[4]}%")


def _check_revenue_anomaly(**context):
    hook = PostgresHook(postgres_conn_id="nexus_dw")

    result = hook.get_first("""
        WITH daily AS (
            SELECT
                kpi_date,
                sum(total_revenue) AS revenue
            FROM platinum.kpi_daily_sales
            WHERE region = 'ALL' AND channel = 'ALL' AND category = 'ALL'
              AND kpi_date >= current_date - 7
            GROUP BY 1
            ORDER BY 1 DESC
        )
        SELECT
            d1.kpi_date,
            d1.revenue AS today_rev,
            d2.revenue AS yesterday_rev,
            CASE WHEN d2.revenue > 0
                 THEN (d1.revenue - d2.revenue) / d2.revenue
                 ELSE NULL END AS pct_change
        FROM daily d1
        LEFT JOIN daily d2 ON d2.kpi_date = d1.kpi_date - 1
        ORDER BY d1.kpi_date DESC
        LIMIT 1
    """)

    if result:
        kpi_date, today, yesterday, pct = result
        log.info(f"Revenue check: {kpi_date} today={today:.2f} yesterday={yesterday} chg={pct}")
        if pct and pct < ANOMALY_THRESHOLDS["revenue_drop_pct"]:
            log.warning(f"ANOMALY: Revenue dropped {pct:.1%} on {kpi_date}!")
    else:
        log.info("No platinum KPI data available yet.")


def _check_data_freshness(**context):
    hook = PostgresHook(postgres_conn_id="nexus_dw")

    result = hook.get_first("""
        SELECT
            MAX(order_date)::text       AS latest_order_date,
            COUNT(*)                    AS total_silver_orders,
            COUNT(*) FILTER (
                WHERE order_date >= current_date - 1
            )                           AS orders_last_24h
        FROM silver.orders
    """)

    if result:
        latest, total, recent = result
        log.info(f"Data freshness: latest_order={latest} total={total:,} last_24h={recent:,}")
        if recent == 0:
            log.warning("WARNING: No orders in silver layer in last 24h – pipeline may be stale!")


def _check_row_counts(**context):
    hook = PostgresHook(postgres_conn_id="nexus_dw")

    counts = hook.get_records("""
        SELECT 'bronze.raw_orders'          AS tbl, COUNT(*) FROM bronze.raw_orders    UNION ALL
        SELECT 'bronze.raw_customers',               COUNT(*) FROM bronze.raw_customers UNION ALL
        SELECT 'silver.orders',                      COUNT(*) FROM silver.orders         UNION ALL
        SELECT 'silver.customers',                   COUNT(*) FROM silver.customers      UNION ALL
        SELECT 'gold.fact_sales',                    COUNT(*) FROM gold.fact_sales        UNION ALL
        SELECT 'gold.dim_customer',                  COUNT(*) FROM gold.dim_customer      UNION ALL
        SELECT 'gold.dim_product',                   COUNT(*) FROM gold.dim_product       UNION ALL
        SELECT 'platinum.kpi_daily_sales',           COUNT(*) FROM platinum.kpi_daily_sales
    """)

    log.info("Row count audit:")
    log.info("-" * 45)
    for tbl, cnt in counts:
        log.info(f"  {tbl:<40} {cnt:>10,}")
    log.info("-" * 45)


with DAG(
    dag_id="nexus_monitoring",
    default_args=default_args,
    description="Pipeline health monitoring and anomaly detection",
    schedule_interval="0 * * * *",  # every hour
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nexus", "monitoring", "ops"],
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

    check_health = PythonOperator(
        task_id="check_pipeline_health",
        python_callable=_check_pipeline_health,
    )

    check_revenue = PythonOperator(
        task_id="check_revenue_anomaly",
        python_callable=_check_revenue_anomaly,
    )

    check_freshness = PythonOperator(
        task_id="check_data_freshness",
        python_callable=_check_data_freshness,
    )

    check_counts = PythonOperator(
        task_id="check_row_counts",
        python_callable=_check_row_counts,
    )

    start >> [check_health, check_revenue, check_freshness, check_counts] >> end
