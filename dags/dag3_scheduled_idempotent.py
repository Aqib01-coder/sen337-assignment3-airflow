"""
DAG 3: Scheduled and idempotent (cafe daily report)

Concepts shown:
  - cron schedule (every day at 06:00)
  - catchup set on purpose (False)
  - BashOperator
  - idempotency: output file names contain the logical date ({{ ds }}) and are
    opened in write mode, so re-running a date overwrites the same file
"""
import csv
import os
import random
import zlib
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

BASE_DIR = os.environ.get(
    "CAFE_BASE_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data")),
)
OUT_DIR = os.path.join(BASE_DIR, "dag3")

MENU = {"Latte": 450, "Espresso": 300, "Cappuccino": 480, "Sandwich": 650, "Brownie": 250}


def generate_daily_sales(ds):
    """Write sales for one date. The seed comes from the date, so the same date
    always gives the same data, and the file is opened with 'w' (overwrite)."""
    random.seed(zlib.crc32(ds.encode()))
    path = os.path.join(OUT_DIR, f"daily_sales_{ds}.csv")
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["order_id", "item", "qty", "price"])
        for i in range(1, 31):
            item = random.choice(list(MENU))
            writer.writerow([i, item, random.randint(1, 3), MENU[item]])


def compute_metrics(ds):
    """Read that date's CSV and write that date's report (overwrites on re-run)."""
    with open(os.path.join(OUT_DIR, f"daily_sales_{ds}.csv"), newline="") as f:
        rows = list(csv.DictReader(f))
    revenue = sum(int(r["qty"]) * int(r["price"]) for r in rows)
    with open(os.path.join(OUT_DIR, f"report_{ds}.txt"), "w") as f:
        f.write(f"Date: {ds}\nOrders: {len(rows)}\nRevenue: {revenue}\n")


with DAG(
    dag_id="cafe_daily_report_idempotent",
    description="Daily cafe report with date-named output files so re-runs overwrite",
    start_date=datetime(2026, 12, 1),
    schedule="0 6 * * *",   # cron: every day at 06:00
    catchup=False,          # on purpose, see README
    tags=["sen337", "cafe"],
) as dag:

    make_output_dir = BashOperator(
        task_id="make_output_dir",
        bash_command='mkdir -p "$OUT_DIR"',
        env={"OUT_DIR": OUT_DIR},
        append_env=True,   # keep PATH and the rest of the environment
    )

    generate_sales = PythonOperator(
        task_id="generate_daily_sales",
        python_callable=generate_daily_sales,
        op_kwargs={"ds": "{{ ds }}"},   # logical date, e.g. 2026-12-14
    )

    compute = PythonOperator(
        task_id="compute_metrics",
        python_callable=compute_metrics,
        op_kwargs={"ds": "{{ ds }}"},
    )

    verify_report = BashOperator(
        task_id="verify_report",
        bash_command='test -s "$OUT_DIR/report_{{ ds }}.txt" && cat "$OUT_DIR/report_{{ ds }}.txt"',
        env={"OUT_DIR": OUT_DIR},
        append_env=True,
    )

    make_output_dir >> generate_sales >> compute >> verify_report
