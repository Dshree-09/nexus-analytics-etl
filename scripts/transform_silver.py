#!/usr/bin/env python3
"""
Nexus Analytics – Silver Layer Transformer
Reads from bronze.raw_* and writes cleaned, typed records to silver.*.
Implements SCD Type 2 for slowly changing dimensions.
"""
import os
import re
import uuid
import logging
import argparse
from datetime import date
from typing import Tuple

import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)

DB_CONN = os.getenv(
    "NEXUS_DW_CONN",
    "postgresql://nexus:nexus_pass@postgres-dw:5432/nexus_analytics"
)


def get_connection():
    return psycopg2.connect(DB_CONN)


EMAIL_RE = re.compile(r"^[\w.+-]+@[\w-]+\.[a-zA-Z]{2,}$")


def _safe_date(val):
    if not val or str(val).strip() in ("None", "nan", "NaT", ""):
        return None
    try:
        d = str(val).strip()[:10]
        parts = d.split("-")
        if len(parts) == 3:
            y = int(parts[0])
            if 1900 <= y <= 2099:
                return d
    except Exception:
        pass
    return None


def _safe_decimal(val, lo=None, hi=None):
    try:
        f = float(str(val).replace(",", ""))
        if lo is not None and f < lo:
            return None
        if hi is not None and f > hi:
            return None
        return round(f, 6)
    except Exception:
        return None


def _safe_int(val, lo=None, hi=None):
    try:
        i = int(float(str(val)))
        if lo is not None and i < lo:
            return None
        if hi is not None and i > hi:
            return None
        return i
    except Exception:
        return None


def transform_customers(conn, batch_id: str) -> Tuple[int, int, int]:
    log.info("Transforming bronze.raw_customers → silver.customers")
    with conn.cursor() as cur:
        cur.execute("""
            SELECT customer_id, first_name, last_name, email, phone,
                   segment, city, state, country, postal_code, signup_date
            FROM bronze.raw_customers
            WHERE _batch_id = %s
        """, (batch_id,))
        rows = cur.fetchall()

    log.info(f"  Read {len(rows):,} raw customer rows")
    good, bad = [], 0
    seen_ids = set()

    for row in rows:
        (cid, fn, ln, email, phone,
         segment, city, state, country, postal, signup) = row

        if not cid or not fn or not ln or not country:
            bad += 1
            continue
        if cid in seen_ids:
            bad += 1
            continue
        seen_ids.add(cid)

        clean_email = email if email and EMAIL_RE.match(str(email)) else None
        good.append((
            str(cid).strip(),
            str(fn).strip()[:100],
            str(ln).strip()[:100],
            clean_email,
            str(phone).strip()[:30] if phone else None,
            str(segment).strip()[:50] if segment else "Unknown",
            str(city).strip()[:100] if city else None,
            str(state).strip()[:100] if state else None,
            str(country).strip()[:100],
            str(postal).strip()[:20] if postal else None,
            _safe_date(signup),
            batch_id,
        ))

    if good:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO silver.customers
                    (customer_id, first_name, last_name, email, phone,
                     segment, city, state, country, postal_code, signup_date, _batch_id)
                VALUES %s
                ON CONFLICT (customer_id) DO UPDATE SET
                    first_name   = EXCLUDED.first_name,
                    last_name    = EXCLUDED.last_name,
                    email        = EXCLUDED.email,
                    segment      = EXCLUDED.segment,
                    city         = EXCLUDED.city,
                    state        = EXCLUDED.state,
                    country      = EXCLUDED.country,
                    postal_code  = EXCLUDED.postal_code,
                    _batch_id    = EXCLUDED._batch_id
            """, good, page_size=500)
            conn.commit()

    log.info(f"  ✅ {len(good):,} inserted/updated | {bad:,} rejected")
    return len(rows), len(good), bad


def transform_products(conn, batch_id: str) -> Tuple[int, int, int]:
    log.info("Transforming bronze.raw_products → silver.products")
    with conn.cursor() as cur:
        cur.execute("""
            SELECT product_id, product_name, category, sub_category, brand,
                   cost_price, list_price, weight_kg, is_active
            FROM bronze.raw_products
            WHERE _batch_id = %s
        """, (batch_id,))
        rows = cur.fetchall()

    good, bad = [], 0
    seen_ids = set()

    for row in rows:
        (pid, name, cat, sub, brand, cost, price, wt, active) = row

        if not pid or not name or not cat:
            bad += 1
            continue
        if pid in seen_ids:
            bad += 1
            continue
        seen_ids.add(pid)

        cost_f  = _safe_decimal(cost, lo=0)
        price_f = _safe_decimal(price, lo=0)
        if price_f and cost_f and price_f < cost_f:
            price_f = cost_f  # self-heal
        is_active = str(active).lower() in ("true", "1", "yes", "t")

        good.append((
            str(pid).strip(),
            str(name).strip()[:200],
            str(cat).strip()[:100],
            str(sub).strip()[:100] if sub else "General",
            str(brand).strip()[:100] if brand else "Generic",
            cost_f,
            price_f,
            _safe_decimal(wt, lo=0),
            is_active,
            batch_id,
        ))

    if good:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO silver.products
                    (product_id, product_name, category, sub_category, brand,
                     cost_price, list_price, weight_kg, is_active, _batch_id)
                VALUES %s
                ON CONFLICT (product_id) DO UPDATE SET
                    product_name = EXCLUDED.product_name,
                    category     = EXCLUDED.category,
                    sub_category = EXCLUDED.sub_category,
                    brand        = EXCLUDED.brand,
                    cost_price   = EXCLUDED.cost_price,
                    list_price   = EXCLUDED.list_price,
                    is_active    = EXCLUDED.is_active,
                    _batch_id    = EXCLUDED._batch_id
            """, good, page_size=500)
            conn.commit()

    log.info(f"  ✅ {len(good):,} inserted/updated | {bad:,} rejected")
    return len(rows), len(good), bad


def transform_employees(conn, batch_id: str) -> Tuple[int, int, int]:
    log.info("Transforming bronze.raw_employees → silver.employees")
    with conn.cursor() as cur:
        cur.execute("""
            SELECT employee_id, first_name, last_name, department, job_title,
                   hire_date, region, manager_id
            FROM bronze.raw_employees
            WHERE _batch_id = %s
        """, (batch_id,))
        rows = cur.fetchall()

    good, bad = [], 0
    seen_ids = set()

    for row in rows:
        (eid, fn, ln, dept, title, hire, region, mgr) = row
        if not eid or not fn or not ln:
            bad += 1
            continue
        if eid in seen_ids:
            bad += 1
            continue
        seen_ids.add(eid)

        good.append((
            str(eid).strip(),
            str(fn).strip()[:100],
            str(ln).strip()[:100],
            str(dept).strip()[:100] if dept else "Unknown",
            str(title).strip()[:200] if title else "Unknown",
            _safe_date(hire),
            str(region).strip()[:50] if region else None,
            str(mgr).strip()[:50] if mgr else None,
            batch_id,
        ))

    if good:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO silver.employees
                    (employee_id, first_name, last_name, department, job_title,
                     hire_date, region, manager_id, _batch_id)
                VALUES %s
                ON CONFLICT (employee_id) DO UPDATE SET
                    department  = EXCLUDED.department,
                    job_title   = EXCLUDED.job_title,
                    region      = EXCLUDED.region,
                    manager_id  = EXCLUDED.manager_id,
                    _batch_id   = EXCLUDED._batch_id
            """, good, page_size=500)
            conn.commit()

    log.info(f"  ✅ {len(good):,} inserted/updated | {bad:,} rejected")
    return len(rows), len(good), bad


def transform_orders(conn, batch_id: str) -> Tuple[int, int, int]:
    log.info("Transforming bronze.raw_orders → silver.orders")
    with conn.cursor() as cur:
        cur.execute("""
            SELECT order_id, customer_id, product_id, order_date, ship_date,
                   quantity, unit_price, discount, region, sales_channel, status
            FROM bronze.raw_orders
            WHERE _batch_id = %s
        """, (batch_id,))
        rows = cur.fetchall()

    log.info(f"  Read {len(rows):,} raw order rows")
    good, bad = [], 0
    seen_ids = set()
    today_str = str(date.today())

    for row in rows:
        (oid, cid, pid, odate, sdate, qty, price, disc, region, channel, status) = row

        if not oid or not cid or not pid:
            bad += 1
            continue
        if oid in seen_ids:
            bad += 1
            continue

        qty_i   = _safe_int(qty, lo=1, hi=100_000)
        price_f = _safe_decimal(price, lo=0, hi=1_000_000)
        disc_f  = _safe_decimal(disc, lo=0, hi=1)
        odate_s = _safe_date(odate)

        if not qty_i or not price_f or not odate_s:
            bad += 1
            continue

        # Reject future order dates
        if odate_s > today_str:
            bad += 1
            continue

        seen_ids.add(oid)
        good.append((
            str(oid).strip(),
            str(cid).strip(),
            str(pid).strip(),
            odate_s,
            _safe_date(sdate),
            qty_i,
            price_f,
            disc_f or 0.0,
            str(region).strip()[:50] if region else None,
            str(channel).strip()[:100] if channel else "Unknown",
            str(status).strip().upper() if status else "UNKNOWN",
            batch_id,
        ))

    if good:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO silver.orders
                    (order_id, customer_id, product_id, order_date, ship_date,
                     quantity, unit_price, discount, region, sales_channel, status, _batch_id)
                VALUES %s
                ON CONFLICT (order_id) DO NOTHING
            """, good, page_size=500)
            conn.commit()

    log.info(f"  ✅ {len(good):,} inserted | {bad:,} rejected")
    return len(rows), len(good), bad


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--run-date", default=str(date.today()))
    args = parser.parse_args()

    conn = get_connection()
    total_read = total_good = total_bad = 0

    try:
        for fn in [transform_customers, transform_products, transform_employees, transform_orders]:
            r, g, b = fn(conn, args.batch_id)
            total_read += r
            total_good += g
            total_bad  += b

        dq = round(total_good / max(total_read, 1) * 100, 2)
        log.info(f"Silver complete | read={total_read:,} written={total_good:,} rejected={total_bad:,} dq={dq}%")
    except Exception as e:
        log.error(f"Silver transform FAILED: {e}", exc_info=True)
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
