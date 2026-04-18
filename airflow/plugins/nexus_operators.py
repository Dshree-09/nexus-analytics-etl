"""
Nexus Analytics – Custom Airflow Plugins
Provides:
  - NexusRowCountSensor  : waits until a table has >= N rows
  - NexusDQOperator      : runs a SQL assertion, fails if rows returned
  - NexusPipelineMetrics : records custom metrics to pipeline_runs
"""
from __future__ import annotations

import logging
from typing import Optional

from airflow.models import BaseOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.decorators import apply_defaults

log = logging.getLogger(__name__)


class NexusRowCountSensor(BaseSensorOperator):
    """
    Pokes a PostgreSQL table until its row count reaches `min_rows`.

    :param conn_id:   Airflow connection ID for the DW
    :param table:     Fully-qualified table name (schema.table)
    :param min_rows:  Minimum number of rows required
    :param where:     Optional WHERE clause (no WHERE keyword)
    """
    template_fields = ("table", "where")
    ui_color = "#1a73e8"

    @apply_defaults
    def __init__(
        self,
        conn_id: str = "nexus_dw",
        table: str = "",
        min_rows: int = 1,
        where: Optional[str] = None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.conn_id  = conn_id
        self.table    = table
        self.min_rows = min_rows
        self.where    = where

    def poke(self, context) -> bool:
        hook = PostgresHook(postgres_conn_id=self.conn_id)
        sql  = f"SELECT COUNT(*) FROM {self.table}"
        if self.where:
            sql += f" WHERE {self.where}"
        count = hook.get_first(sql)[0]
        self.log.info(f"{self.table}: {count:,} rows (need {self.min_rows:,})")
        return count >= self.min_rows


class NexusDQOperator(BaseOperator):
    """
    Runs a SQL assertion query. Fails the task if ANY rows are returned
    (i.e. treats returned rows as data quality violations).

    :param conn_id:   Airflow connection ID
    :param sql:       SQL query that should return 0 rows on success
    :param fail_on_violations: If False, logs warning instead of failing
    """
    template_fields = ("sql",)
    ui_color = "#f4b400"

    @apply_defaults
    def __init__(
        self,
        conn_id: str = "nexus_dw",
        sql: str = "",
        fail_on_violations: bool = True,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.conn_id            = conn_id
        self.sql                = sql
        self.fail_on_violations = fail_on_violations

    def execute(self, context):
        hook       = PostgresHook(postgres_conn_id=self.conn_id)
        violations = hook.get_records(self.sql)
        count      = len(violations)

        if count > 0:
            sample = violations[:5]
            msg    = f"DQ violation: {count} bad rows found.\nSample: {sample}\nSQL:\n{self.sql}"
            if self.fail_on_violations:
                raise ValueError(msg)
            else:
                self.log.warning(msg)
        else:
            self.log.info(f"DQ check passed (0 violations). SQL:\n{self.sql}")

        return count


class NexusPipelineMetrics(BaseOperator):
    """
    Records a custom pipeline-run record into public.pipeline_runs.
    Useful for manual metric checkpoints inside complex DAGs.
    """
    template_fields = ("dag_id_override", "layer")
    ui_color = "#0f9d58"

    @apply_defaults
    def __init__(
        self,
        conn_id: str = "nexus_dw",
        dag_id_override: Optional[str] = None,
        layer: str = "custom",
        status: str = "success",
        records_written: int = 0,
        dq_pass_pct: float = 100.0,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.conn_id         = conn_id
        self.dag_id_override = dag_id_override
        self.layer           = layer
        self.status          = status
        self.records_written = records_written
        self.dq_pass_pct     = dq_pass_pct

    def execute(self, context):
        hook   = PostgresHook(postgres_conn_id=self.conn_id)
        dag_id = self.dag_id_override or context["dag"].dag_id

        hook.run("""
            INSERT INTO public.pipeline_runs
                (dag_id, run_date, layer, status, records_written, dq_pass_pct, finished_at)
            VALUES (%s, %s, %s, %s, %s, %s, NOW())
        """, parameters=(
            dag_id,
            context["ds"],
            self.layer,
            self.status,
            self.records_written,
            self.dq_pass_pct,
        ))
        self.log.info(f"Metric recorded: {dag_id} | {self.layer} | {self.status}")
