#!/usr/bin/env python3
"""
Nexus Analytics – Great Expectations Data Quality Runner
Validates bronze and silver layer data against defined expectation suites.
Outputs pass/fail per column and overall DQ score.
"""
import os
import sys
import json
import logging
import argparse
from datetime import date
from pathlib import Path

import psycopg2
import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)

DB_CONN = os.getenv(
    "NEXUS_DW_CONN",
    "postgresql://nexus:nexus_pass@postgres-dw:5432/nexus_analytics"
)


def get_connection():
    return psycopg2.connect(DB_CONN)


# ── Expectation definitions ───────────────────────────────────
EXPECTATIONS = {
    "bronze": {
        "raw_orders": [
            {"type": "not_null",       "column": "order_id"},
            {"type": "not_null",       "column": "customer_id"},
            {"type": "not_null",       "column": "order_date"},
            {"type": "row_count_min",  "min": 1000},
            {"type": "unique",         "column": "order_id"},
        ],
        "raw_customers": [
            {"type": "not_null",  "column": "customer_id"},
            {"type": "not_null",  "column": "first_name"},
            {"type": "not_null",  "column": "country"},
            {"type": "unique",    "column": "customer_id"},
        ],
    },
    "silver": {
        "orders": [
            {"type": "not_null",        "column": "order_id"},
            {"type": "not_null",        "column": "net_revenue"},
            {"type": "positive",        "column": "quantity"},
            {"type": "positive",        "column": "unit_price"},
            {"type": "between",         "column": "discount", "min": 0, "max": 1},
            {"type": "date_range",      "column": "order_date",
             "min_date": "2020-01-01",  "max_date": str(date.today())},
            {"type": "unique",          "column": "order_id"},
            {"type": "accepted_values", "column": "status",
             "values": ["PENDING","CONFIRMED","SHIPPED","DELIVERED","CANCELLED","RETURNED","REFUNDED","UNKNOWN"]},
            {"type": "completeness",    "column": "customer_id", "min_pct": 0.99},
        ],
        "customers": [
            {"type": "not_null",     "column": "customer_id"},
            {"type": "not_null",     "column": "country"},
            {"type": "unique",       "column": "customer_id"},
            {"type": "completeness", "column": "email", "min_pct": 0.90},
        ],
        "products": [
            {"type": "not_null",  "column": "product_id"},
            {"type": "not_null",  "column": "category"},
            {"type": "positive",  "column": "list_price"},
            {"type": "unique",    "column": "product_id"},
        ],
    },
}


def run_expectation(conn, schema: str, table: str, exp: dict) -> dict:
    full_table = f"{schema}.{table}"
    exp_type = exp["type"]
    result = {"type": exp_type, "column": exp.get("column"), "passed": False, "details": ""}

    try:
        with conn.cursor() as cur:
            if exp_type == "not_null":
                col = exp["column"]
                cur.execute(f"SELECT COUNT(*) FROM {full_table} WHERE {col} IS NULL")
                null_count = cur.fetchone()[0]
                result["passed"] = null_count == 0
                result["details"] = f"{null_count} nulls found"

            elif exp_type == "unique":
                col = exp["column"]
                cur.execute(f"""
                    SELECT COUNT(*) - COUNT(DISTINCT {col})
                    FROM {full_table}
                    WHERE {col} IS NOT NULL
                """)
                dupes = cur.fetchone()[0]
                result["passed"] = dupes == 0
                result["details"] = f"{dupes} duplicate values"

            elif exp_type == "positive":
                col = exp["column"]
                cur.execute(f"SELECT COUNT(*) FROM {full_table} WHERE {col} <= 0 OR {col} IS NULL")
                bad = cur.fetchone()[0]
                result["passed"] = bad == 0
                result["details"] = f"{bad} non-positive values"

            elif exp_type == "between":
                col = exp["column"]
                lo, hi = exp["min"], exp["max"]
                cur.execute(f"""
                    SELECT COUNT(*) FROM {full_table}
                    WHERE {col} IS NULL OR {col} < {lo} OR {col} > {hi}
                """)
                bad = cur.fetchone()[0]
                result["passed"] = bad == 0
                result["details"] = f"{bad} out-of-range values [{lo}, {hi}]"

            elif exp_type == "row_count_min":
                cur.execute(f"SELECT COUNT(*) FROM {full_table}")
                cnt = cur.fetchone()[0]
                result["passed"] = cnt >= exp["min"]
                result["details"] = f"{cnt} rows (min={exp['min']})"

            elif exp_type == "date_range":
                col = exp["column"]
                lo, hi = exp.get("min_date"), exp.get("max_date")
                cur.execute(f"""
                    SELECT COUNT(*) FROM {full_table}
                    WHERE CASE WHEN {col} IS NULL THEN TRUE
                               WHEN {col}::text ~ '^\d{{4}}-\d{{2}}-\d{{2}}$'
                               THEN {col}::date < '{lo}'::date OR {col}::date > '{hi}'::date
                               ELSE TRUE END
                """)
                bad = cur.fetchone()[0]
                result["passed"] = bad == 0
                result["details"] = f"{bad} dates outside [{lo}, {hi}]"

            elif exp_type == "accepted_values":
                col = exp["column"]
                vals = ", ".join(f"'{v}'" for v in exp["values"])
                cur.execute(f"""
                    SELECT COUNT(*) FROM {full_table}
                    WHERE {col} IS NOT NULL AND {col} NOT IN ({vals})
                """)
                bad = cur.fetchone()[0]
                result["passed"] = bad == 0
                result["details"] = f"{bad} unexpected values"

            elif exp_type == "completeness":
                col = exp["column"]
                min_pct = exp["min_pct"]
                cur.execute(f"""
                    SELECT
                        COUNT(*) FILTER (WHERE {col} IS NOT NULL)::numeric / NULLIF(COUNT(*), 0)
                    FROM {full_table}
                """)
                pct = float(cur.fetchone()[0] or 0)
                result["passed"] = pct >= min_pct
                result["details"] = f"{pct:.2%} complete (required {min_pct:.0%})"

    except Exception as e:
        result["details"] = f"ERROR: {e}"

    status = "✅ PASS" if result["passed"] else "❌ FAIL"
    log.info(f"  [{status}] {exp_type} on {exp.get('column', 'table')} | {result['details']}")
    return result


def run_layer_checks(conn, layer: str, run_date: str) -> dict:
    log.info(f"\n{'='*60}\nRunning DQ for layer: {layer.upper()}\n{'='*60}")
    summary = {"layer": layer, "run_date": run_date, "tables": {}, "total_checks": 0,
               "passed": 0, "failed": 0, "dq_score": 0.0}

    layer_exps = EXPECTATIONS.get(layer, {})
    for table, exps in layer_exps.items():
        log.info(f"\n  Table: {layer}.{table}")
        table_results = []
        for exp in exps:
            r = run_expectation(conn, layer, table, exp)
            table_results.append(r)
            summary["total_checks"] += 1
            if r["passed"]:
                summary["passed"] += 1
            else:
                summary["failed"] += 1
        summary["tables"][table] = table_results

    if summary["total_checks"] > 0:
        summary["dq_score"] = round(summary["passed"] / summary["total_checks"] * 100, 2)

    log.info(f"\n{'='*60}")
    log.info(f"DQ Summary for {layer}:")
    log.info(f"  Total checks : {summary['total_checks']}")
    log.info(f"  Passed       : {summary['passed']}")
    log.info(f"  Failed       : {summary['failed']}")
    log.info(f"  DQ Score     : {summary['dq_score']}%")
    log.info(f"{'='*60}\n")

    return summary


def persist_results(conn, summary: dict):
    """Write DQ results to pipeline_runs for audit."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO public.pipeline_runs
                (dag_id, run_date, layer, status, dq_pass_pct, finished_at)
            VALUES (%s, %s, %s, %s, %s, NOW())
        """, (
            f"dq_{summary['layer']}",
            summary["run_date"],
            summary["layer"],
            "success" if summary["dq_score"] >= 99.0 else "warning",
            summary["dq_score"],
        ))
        conn.commit()


def main():
    parser = argparse.ArgumentParser(description="Nexus Analytics DQ Runner")
    parser.add_argument("--layer",    required=True, choices=["bronze", "silver", "gold"])
    parser.add_argument("--run-date", default=str(date.today()))
    parser.add_argument("--fail-threshold", type=float, default=95.0,
                        help="DQ score below this fails the task")
    args = parser.parse_args()

    conn = get_connection()
    summary = run_layer_checks(conn, args.layer, args.run_date)
    persist_results(conn, summary)

    # Write JSON report
    out_dir = Path("/opt/airflow/data/dq_reports")
    out_dir.mkdir(exist_ok=True, parents=True)
    report_path = out_dir / f"dq_{args.layer}_{args.run_date}.json"
    report_path.write_text(json.dumps(summary, indent=2, default=str))
    log.info(f"DQ report written to {report_path}")

    conn.close()

    if summary["dq_score"] < args.fail_threshold:
        log.error(f"DQ score {summary['dq_score']}% below threshold {args.fail_threshold}%")
        sys.exit(1)

    log.info(f"✅ DQ check complete. Score: {summary['dq_score']}%")


if __name__ == "__main__":
    main()
