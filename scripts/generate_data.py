#!/usr/bin/env python3
"""
Nexus Analytics – Synthetic Data Generator
Produces 500 K+ records across customers, products, employees, orders & events.
"""
import os
import json
import random
import argparse
import logging
from datetime import date, timedelta, datetime
from pathlib import Path

import pandas as pd
import numpy as np
from faker import Faker

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger(__name__)

fake = Faker()
random.seed(42)
np.random.seed(42)

# ── Configuration ─────────────────────────────────────────────
N_CUSTOMERS  = 5_000
N_PRODUCTS   = 500
N_EMPLOYEES  = 200
N_ORDERS     = 300_000   # ≈ 300K order rows
N_EVENTS     = 250_000   # ≈ 250K web-event rows
START_DATE   = date(2022, 1, 1)
END_DATE     = date(2024, 12, 31)

SEGMENTS     = ["Consumer", "Corporate", "Home Office", "Small Business", "Enterprise"]
REGIONS      = ["North", "South", "East", "West", "Central", "International"]
CHANNELS     = ["Online Direct", "Marketplace", "Mobile App", "Retail Store", "Distributor", "Telesales", "Partner Portal"]
STATUSES     = ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED", "REFUNDED"]
STATUS_WEIGHTS = [0.03, 0.05, 0.07, 0.70, 0.07, 0.05, 0.03]

CATEGORIES   = {
    "Electronics":   ["Laptops", "Smartphones", "Tablets", "Accessories", "Wearables"],
    "Furniture":     ["Chairs", "Desks", "Shelving", "Storage", "Lighting"],
    "Office Supplies":["Paper", "Binders", "Pens", "Organizers", "Printers"],
    "Clothing":      ["Tops", "Bottoms", "Outerwear", "Footwear", "Accessories"],
    "Food & Beverage":["Snacks", "Beverages", "Health", "Gourmet", "Organic"],
    "Home & Garden": ["Tools", "Decor", "Plants", "Cleaning", "Kitchen"],
}
DEPARTMENTS  = ["Sales", "Engineering", "Marketing", "Operations", "Finance", "HR", "Product", "Support"]
EVENT_TYPES  = ["page_view", "product_view", "add_to_cart", "checkout_start", "purchase", "search", "wishlist_add"]
DEVICES      = ["desktop", "mobile", "tablet"]


def rand_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))


def generate_customers(n: int) -> pd.DataFrame:
    log.info(f"Generating {n:,} customers …")
    rows = []
    for i in range(1, n + 1):
        cid = f"CUST-{i:06d}"
        country = random.choices(
            ["United States", "Canada", "United Kingdom", "Germany", "France", "India", "Australia"],
            weights=[50, 10, 10, 8, 8, 8, 6]
        )[0]
        rows.append({
            "customer_id": cid,
            "first_name":  fake.first_name(),
            "last_name":   fake.last_name(),
            "email":       fake.unique.email(),
            "phone":       fake.phone_number()[:20],
            "segment":     random.choice(SEGMENTS),
            "city":        fake.city(),
            "state":       fake.state_abbr() if country == "United States" else fake.city(),
            "country":     country,
            "postal_code": fake.postcode()[:10],
            "signup_date": str(rand_date(date(2019, 1, 1), END_DATE)),
        })
    df = pd.DataFrame(rows)
    log.info(f"  → {len(df):,} customer records")
    return df


def generate_products(n: int) -> pd.DataFrame:
    log.info(f"Generating {n:,} products …")
    rows = []
    for i in range(1, n + 1):
        cat = random.choice(list(CATEGORIES.keys()))
        sub = random.choice(CATEGORIES[cat])
        cost = round(random.uniform(2.0, 800.0), 2)
        margin = random.uniform(0.15, 0.65)
        rows.append({
            "product_id":   f"PROD-{i:05d}",
            "product_name": f"{fake.word().title()} {sub} {fake.bothify('??-###')}",
            "category":     cat,
            "sub_category": sub,
            "brand":        fake.company().split()[0],
            "cost_price":   cost,
            "list_price":   round(cost / (1 - margin), 2),
            "weight_kg":    round(random.uniform(0.1, 25.0), 3),
            "is_active":    random.choices([True, False], weights=[95, 5])[0],
        })
    df = pd.DataFrame(rows)
    log.info(f"  → {len(df):,} product records")
    return df


def generate_employees(n: int) -> pd.DataFrame:
    log.info(f"Generating {n:,} employees …")
    rows = []
    managers = [f"EMP-{random.randint(1, max(1, n//10)):05d}" for _ in range(n//10)]
    for i in range(1, n + 1):
        dept = random.choice(DEPARTMENTS)
        rows.append({
            "employee_id": f"EMP-{i:05d}",
            "first_name":  fake.first_name(),
            "last_name":   fake.last_name(),
            "department":  dept,
            "job_title":   f"{random.choice(['Senior','Junior','Lead','Principal'])} {dept} Specialist",
            "hire_date":   str(rand_date(date(2015, 1, 1), END_DATE)),
            "region":      random.choice(REGIONS),
            "manager_id":  random.choice(managers) if i > 1 else None,
        })
    df = pd.DataFrame(rows)
    log.info(f"  → {len(df):,} employee records")
    return df


def generate_orders(n: int, customer_ids, product_ids, employee_ids) -> pd.DataFrame:
    log.info(f"Generating {n:,} orders …")
    rows = []
    # Simulate seasonal demand spikes
    weights_by_month = [0.06, 0.05, 0.07, 0.08, 0.09, 0.09, 0.08, 0.09, 0.10, 0.10, 0.12, 0.07]

    for i in range(1, n + 1):
        month = random.choices(range(1, 13), weights=weights_by_month)[0]
        year  = random.choice([2022, 2023, 2024])
        day   = random.randint(1, 28)
        order_date = date(year, month, day)
        ship_days  = random.randint(1, 14) if random.random() > 0.05 else None
        ship_date  = str(order_date + timedelta(days=ship_days)) if ship_days else None
        status = random.choices(STATUSES, weights=STATUS_WEIGHTS)[0]

        rows.append({
            "order_id":    f"ORD-{i:08d}",
            "customer_id": random.choice(customer_ids),
            "product_id":  random.choice(product_ids),
            "order_date":  str(order_date),
            "ship_date":   ship_date,
            "quantity":    random.choices([1,2,3,4,5,10,20], weights=[40,25,15,8,6,4,2])[0],
            "unit_price":  round(random.uniform(5.0, 1500.0), 2),
            "discount":    round(random.choices(
                [0, 0.05, 0.10, 0.15, 0.20, 0.25, 0.30],
                weights=[50, 15, 12, 10, 7, 4, 2]
            )[0], 4),
            "region":      random.choice(REGIONS),
            "sales_channel": random.choices(CHANNELS, weights=[30,20,18,12,8,7,5])[0],
            "status":      status,
        })

        if i % 50_000 == 0:
            log.info(f"  … {i:,}/{n:,} orders")

    df = pd.DataFrame(rows)
    log.info(f"  → {len(df):,} order records")
    return df


def generate_events(n: int, customer_ids) -> pd.DataFrame:
    log.info(f"Generating {n:,} web events …")
    rows = []
    pages = ["/", "/products", "/category", "/cart", "/checkout", "/account", "/search", "/deals"]

    for i in range(1, n + 1):
        ts = fake.date_time_between(start_date="-2y", end_date="now")
        rows.append({
            "event_id":    f"EVT-{i:09d}",
            "customer_id": random.choice(customer_ids) if random.random() > 0.3 else None,
            "event_type":  random.choices(
                EVENT_TYPES,
                weights=[35, 25, 15, 8, 5, 7, 5]
            )[0],
            "event_ts":    str(ts),
            "session_id":  f"SES-{fake.bothify('????????')}",
            "page_url":    random.choice(pages),
            "device_type": random.choices(DEVICES, weights=[45, 40, 15])[0],
        })

        if i % 50_000 == 0:
            log.info(f"  … {i:,}/{n:,} events")

    df = pd.DataFrame(rows)
    log.info(f"  → {len(df):,} event records")
    return df


def introduce_quality_issues(df: pd.DataFrame, entity: str) -> pd.DataFrame:
    """
    Deliberately introduce ~0.5–1% quality issues to showcase Great Expectations.
    """
    n = len(df)
    issues = max(1, int(n * 0.007))

    if entity == "orders":
        # Negative quantities
        idx = random.sample(range(n), min(issues, n))
        df.loc[idx[:issues//3], "quantity"] = -1
        # Future dates
        df.loc[idx[issues//3:2*issues//3], "order_date"] = "2099-01-01"
        # Null customer IDs
        df.loc[idx[2*issues//3:], "customer_id"] = None

    if entity == "customers":
        idx = random.sample(range(n), min(issues, n))
        df.loc[idx[:issues//2], "email"] = "not-an-email"

    log.info(f"  ⚠  Injected {issues} quality issues into {entity} for DQ demo")
    return df


def save_csv(df: pd.DataFrame, path: Path, entity: str) -> None:
    path.mkdir(parents=True, exist_ok=True)
    fp = path / f"{entity}.csv"
    df.to_csv(fp, index=False)
    log.info(f"  💾 Saved {fp}  ({len(df):,} rows, {fp.stat().st_size / 1024:.1f} KB)")


def main():
    parser = argparse.ArgumentParser(description="Nexus Analytics – Data Generator")
    parser.add_argument("--output", default="/opt/airflow/data/sample", help="Output directory")
    parser.add_argument("--orders",    type=int, default=N_ORDERS)
    parser.add_argument("--customers", type=int, default=N_CUSTOMERS)
    parser.add_argument("--products",  type=int, default=N_PRODUCTS)
    parser.add_argument("--employees", type=int, default=N_EMPLOYEES)
    parser.add_argument("--events",    type=int, default=N_EVENTS)
    parser.add_argument("--inject-issues", action="store_true", default=True)
    args = parser.parse_args()

    out = Path(args.output)
    log.info("=" * 60)
    log.info("Nexus Analytics – Synthetic Data Generator")
    log.info("=" * 60)

    customers  = generate_customers(args.customers)
    products   = generate_products(args.products)
    employees  = generate_employees(args.employees)

    orders = generate_orders(
        args.orders,
        customers["customer_id"].tolist(),
        products["product_id"].tolist(),
        employees["employee_id"].tolist(),
    )
    events = generate_events(args.events, customers["customer_id"].tolist())

    if args.inject_issues:
        orders    = introduce_quality_issues(orders,    "orders")
        customers = introduce_quality_issues(customers, "customers")

    save_csv(customers, out, "customers")
    save_csv(products,  out, "products")
    save_csv(employees, out, "employees")
    save_csv(orders,    out, "orders")
    save_csv(events,    out, "events")

    total = len(customers) + len(products) + len(employees) + len(orders) + len(events)
    log.info("=" * 60)
    log.info(f"✅  Total records generated: {total:,}")
    log.info(f"    Customers : {len(customers):,}")
    log.info(f"    Products  : {len(products):,}")
    log.info(f"    Employees : {len(employees):,}")
    log.info(f"    Orders    : {len(orders):,}")
    log.info(f"    Events    : {len(events):,}")
    log.info("=" * 60)

    # Write summary JSON
    summary = {
        "generated_at": datetime.utcnow().isoformat(),
        "totals": {
            "customers": len(customers), "products": len(products),
            "employees": len(employees), "orders": len(orders), "events": len(events),
            "grand_total": total,
        }
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
