"""
DAG 2: Branching pipeline (cafe sales forecast)

Concepts shown:
  - branching with BranchPythonOperator (promote or reject the model)
  - XCom: evaluate_model returns a score, choose_path pulls it
  - retries and retry_delay on ingest_orders
"""
import csv
import os
import random
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

BASE_DIR = os.environ.get(
    "CAFE_BASE_DIR",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "data")),
)
WORK_DIR = os.path.join(BASE_DIR, "dag2")
SALES_FILE = os.path.join(WORK_DIR, "daily_sales.csv")
MODEL_FILE = os.path.join(WORK_DIR, "model.txt")
DECISION_FILE = os.path.join(WORK_DIR, "decision.txt")

ACCURACY_THRESHOLD = 0.85   # change this live to force the other branch
FAIL_FIRST_TRY = False      # set True to show retries: ingest fails once, then succeeds


def ingest_orders(ti):
    """Generate 30 days of fake daily revenue. Returns the row count (goes to XCom)."""
    if FAIL_FIRST_TRY and ti.try_number == 1:
        raise RuntimeError("Simulated failure on first try, Airflow will retry")
    os.makedirs(WORK_DIR, exist_ok=True)
    random.seed(337)
    with open(SALES_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["day", "revenue"])
        for day in range(1, 31):
            writer.writerow([day, round(20000 * random.uniform(0.9, 1.1))])
    return 30


def validate_orders():
    """Fail the DAG if the data is empty or has bad values."""
    with open(SALES_FILE, newline="") as f:
        rows = list(csv.DictReader(f))
    if not rows:
        raise ValueError("No rows ingested")
    if any(float(r["revenue"]) <= 0 for r in rows):
        raise ValueError("Found non-positive revenue")


def train_model():
    """'Train' a simple forecast model: the average of the first 24 days."""
    with open(SALES_FILE, newline="") as f:
        rows = [float(r["revenue"]) for r in csv.DictReader(f)]
    train = rows[:24]
    forecast = sum(train) / len(train)
    with open(MODEL_FILE, "w") as f:
        f.write(str(forecast))


def evaluate_model():
    """Test the forecast on the last 6 days. The returned value is pushed to XCom."""
    with open(SALES_FILE, newline="") as f:
        rows = [float(r["revenue"]) for r in csv.DictReader(f)]
    test = rows[24:]
    with open(MODEL_FILE) as f:
        forecast = float(f.read())
    error = sum(abs(forecast - actual) / actual for actual in test) / len(test)
    return round(1 - error, 4)   # accuracy, saved automatically as XCom "return_value"


def choose_path(ti):
    """Pull the accuracy from XCom and return the task_id of the branch to follow."""
    accuracy = ti.xcom_pull(task_ids="evaluate_model")
    print(f"Accuracy from XCom: {accuracy}, threshold: {ACCURACY_THRESHOLD}")
    if accuracy >= ACCURACY_THRESHOLD:
        return "promote_model"
    return "reject_model"


def promote_model():
    with open(DECISION_FILE, "w") as f:
        f.write("PROMOTED: model is good enough for production\n")


def reject_model():
    with open(DECISION_FILE, "w") as f:
        f.write("REJECTED: accuracy below threshold, retrain needed\n")


default_args = {"owner": "student"}

with DAG(
    dag_id="cafe_branching_pipeline",
    description="Cafe forecast pipeline with a promote/reject branch, XCom and retries",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["sen337", "cafe"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_orders",
        python_callable=ingest_orders,
        retries=2,                          # retry up to 2 times
        retry_delay=timedelta(seconds=10),  # wait 10 seconds between tries
    )

    validate = PythonOperator(task_id="validate_orders", python_callable=validate_orders)
    train = PythonOperator(task_id="train_model", python_callable=train_model)
    evaluate = PythonOperator(task_id="evaluate_model", python_callable=evaluate_model)

    branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)

    promote = PythonOperator(task_id="promote_model", python_callable=promote_model)
    reject = PythonOperator(task_id="reject_model", python_callable=reject_model)

    # Join after the branch. The skipped branch would block a default join,
    # so this rule runs when no parent failed and at least one succeeded.
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    ingest >> validate >> train >> evaluate >> branch
    branch >> [promote, reject]
    [promote, reject] >> end
