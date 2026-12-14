"""
DAG 1: Fan-out and fan-in (cafe sales)

Concepts shown:
  - linear dependency   : start -> generate_orders
  - fan-out (parallel)  : generate_orders -> three calc_* tasks at the same time
  - fan-in with a non-default trigger rule: join_results uses "all_done"
  - explicit dependencies written with >>
"""
import csv
import json
import os
import random
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# One configurable base path. Default is the "data" folder next to the dags
# folder. Set the CAFE_BASE_DIR environment variable to move it elsewhere.
BASE_DIR = os.environ.get(
    "CAFE_BASE_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data")),
)
WORK_DIR = os.path.join(BASE_DIR, "dag1")
ORDERS_FILE = os.path.join(WORK_DIR, "orders.csv")
REPORT_FILE = os.path.join(WORK_DIR, "sales_report.txt")

MENU = {"Latte": 450, "Espresso": 300, "Cappuccino": 480, "Sandwich": 650, "Brownie": 250}


def generate_orders():
    """Create a small fake orders CSV (50 rows)."""
    os.makedirs(WORK_DIR, exist_ok=True)
    random.seed(337)  # fixed seed so the data is the same every run
    with open(ORDERS_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["order_id", "item", "qty", "price"])
        for i in range(1, 51):
            item = random.choice(list(MENU))
            writer.writerow([i, item, random.randint(1, 4), MENU[item]])


def _read_orders():
    with open(ORDERS_FILE, newline="") as f:
        return list(csv.DictReader(f))


def calc_total_revenue():
    rows = _read_orders()
    total = sum(int(r["qty"]) * int(r["price"]) for r in rows)
    with open(os.path.join(WORK_DIR, "total_revenue.json"), "w") as f:
        json.dump({"total_revenue": total}, f)


def calc_top_item():
    counts = {}
    for r in _read_orders():
        counts[r["item"]] = counts.get(r["item"], 0) + int(r["qty"])
    top = max(counts, key=counts.get)
    with open(os.path.join(WORK_DIR, "top_item.json"), "w") as f:
        json.dump({"top_item": top, "units_sold": counts[top]}, f)


def calc_avg_order_value():
    rows = _read_orders()
    values = [int(r["qty"]) * int(r["price"]) for r in rows]
    with open(os.path.join(WORK_DIR, "avg_order.json"), "w") as f:
        json.dump({"avg_order_value": round(sum(values) / len(values), 2)}, f)


def join_results():
    """Merge whatever result files exist. Because trigger_rule is all_done,
    this runs even if one of the parallel tasks failed, so we check each file."""
    merged = {}
    for name in ("total_revenue.json", "top_item.json", "avg_order.json"):
        path = os.path.join(WORK_DIR, name)
        if os.path.exists(path):
            with open(path) as f:
                merged.update(json.load(f))
        else:
            merged[name] = "MISSING (upstream task failed)"
    with open(os.path.join(WORK_DIR, "merged.json"), "w") as f:
        json.dump(merged, f)


def write_report():
    with open(os.path.join(WORK_DIR, "merged.json")) as f:
        merged = json.load(f)
    with open(REPORT_FILE, "w") as f:
        f.write("Cafe sales report\n")
        for key, value in merged.items():
            f.write(f"{key}: {value}\n")


with DAG(
    dag_id="cafe_fan_out_fan_in",
    description="Cafe sales: three parallel metrics joined with trigger_rule=all_done",
    start_date=datetime(2026, 12, 1),
    schedule=None,   # manual trigger only
    catchup=False,
    tags=["sen337", "cafe"],
) as dag:

    start = EmptyOperator(task_id="start")

    gen = PythonOperator(task_id="generate_orders", python_callable=generate_orders)

    revenue = PythonOperator(task_id="calc_total_revenue", python_callable=calc_total_revenue)
    top = PythonOperator(task_id="calc_top_item", python_callable=calc_top_item)
    avg = PythonOperator(task_id="calc_avg_order_value", python_callable=calc_avg_order_value)

    join = PythonOperator(
        task_id="join_results",
        python_callable=join_results,
        trigger_rule="all_done",   # non-default: runs once all parents finish, pass or fail
    )

    report = PythonOperator(task_id="write_report", python_callable=write_report)

    # Explicit dependencies
    start >> gen
    gen >> [revenue, top, avg]     # fan-out: these three run in parallel
    [revenue, top, avg] >> join    # fan-in
    join >> report
