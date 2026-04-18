#!/usr/bin/env python3
"""
Nexus Analytics – Bronze Layer Ingester
Reads CSV files and bulk-loads them into bronze.raw_* tables.
Tracks pipeline run metadata in public.pipeline_runs.
"""
import os
import uuid
import logging
import argparse
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)

DB_CONN = os.getenv(
    "NEXUS_DW_CONN",
    "postgresql://nexus:nexus_pass@postgres-dw:5432/nexus_analytics"
)

ENTITY_MAP = {
    "orders":    ("bronze.raw_orders",    [
        "order_id","customer_id","product_id","order_date","ship_date",
        "quantity","unit_price","discount","region","sales_channel","status"
    ]),
    "customers": ("bronze.raw_customers", [
        "customer_id","first_name","last_name","email","phone",
        "segment","city","state","country","postal_code","signup_date"
    ]),
    "products":  ("bronze.raw_products",  [
        "product_id","product_name","category","sub_category","brand",
        "cost_price","list_price","weight_kg","is_active"
    ]),
    "employees": ("bronze.raw_employees", [
        "employee_id","first_name","last_name","department","job_title",
        "hire_date","region","manager_id"
    ]),
    "events":    ("bronze.raw_events",    [
        "event_id","customer_id","event_type","event_ts","session_id",
        "page_url","device_type"
    ]),
}


def get_connection():
    return psycopg2.connect(DB_CONN)


def register_run(conn, dag_id: str, layer: str, run_date: date) -> int:
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO public.pipeline_runs (dag_id, run_date, layer, status)
            VALUES (%s, %s, %s, 'running')
            RETURNING run_id
        """, (dag_id, run_date, layer))
        run_id = cur.fetchone()[0]
        conn.commit()
    return run_id


def update_run(conn, run_id: int, status: str, read: int, written: int,
               rejected: int, dq_pct: float, error: str = None):
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE public.pipeline_runs
            SET status=%s, records_read=%s, records_written=%s,
                records_rejected=%s, dq_pass_pct=%s, finished_at=NOW(), error_message=%s
            WHERE run_id=%s
        """, (status, read, written, rejected, dq_pct, error, run_id))
        conn.commit()


def ingest_entity(entity: str, csv_path: Path, batch_id: str, conn,
                  truncate: bool = False) -> dict:
    table, cols = ENTITY_MAP[entity]
    log.info(f"Ingesting {entity} from {csv_path} → {table}")

    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    df = df.replace({"nan": None, "": None, "NaT": None})
    records_read = len(df)

    # Add metadata columns
    df["_source_file"] = str(csv_path)
    df["_batch_id"]    = batch_id
    # raw_payload as JSON string of each row
    df["raw_payload"]  = df[cols].apply(lambda r: r.to_json(), axis=1)

    all_cols = cols + ["_source_file", "_batch_id", "raw_payload"]
    # Keep only available columns
    available = [c for c in all_cols if c in df.columns]
    rows = [tuple(r) for r in df[available].itertuples(index=False)]

    col_str  = ", ".join(available)
    placeholders = "%s, " * len(available)

    with conn.cursor() as cur:
        if truncate:
            cur.execute(f"TRUNCATE TABLE {table}")
            log.info(f"  Truncated {table}")

        execute_values(
            cur,
            f"INSERT INTO {table} ({col_str}) VALUES %s",
            rows,
            page_size=1000
        )
        conn.commit()

    log.info(f"  ✅ {records_read:,} rows loaded into {table}")
    return {"read": records_read, "written": len(rows), "rejected": 0}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="/opt/airflow/data/sample")
    parser.add_argument("--entities", nargs="+", default=list(ENTITY_MAP.keys()))
    parser.add_argument("--truncate", action="store_true", default=True)
    parser.add_argument("--run-date", default=str(date.today()))
    args = parser.parse_args()

    batch_id = f"batch-{uuid.uuid4().hex[:8]}"
    data_dir = Path(args.data_dir)
    run_date = date.fromisoformat(args.run_date)

    conn = get_connection()
    run_id = register_run(conn, "nexus_bronze_ingest", "bronze", run_date)

    total_read = total_written = total_rejected = 0

    try:
        for entity in args.entities:
            csv_path = data_dir / f"{entity}.csv"
            if not csv_path.exists():
                log.warning(f"  ⚠  {csv_path} not found – skipping")
                continue

            stats = ingest_entity(entity, csv_path, batch_id, conn, truncate=args.truncate)
            total_read     += stats["read"]
            total_written  += stats["written"]
            total_rejected += stats["rejected"]

        dq_pct = round((total_written / max(total_read, 1)) * 100, 2)
        update_run(conn, run_id, "success", total_read, total_written, total_rejected, dq_pct)
        log.info(f"Bronze ingestion complete | read={total_read:,} written={total_written:,} dq={dq_pct}%")

    except Exception as e:
        log.error(f"Bronze ingestion FAILED: {e}", exc_info=True)
        update_run(conn, run_id, "failed", total_read, total_written, total_rejected, 0.0, str(e))
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
