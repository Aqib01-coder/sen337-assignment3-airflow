# SEN 337 Assignment 3: Working Airflow DAGs

**Name:** Muhammad Aqib
**Enrollment number:** 02-131232-093
**Course:** SEN 337 Introduction to ML Ops, Bahria University Karachi, Fall 2026

Three small Apache Airflow DAGs for a cafe sales domain. Everything runs locally on CPU with no cloud account.

## The DAGs

### DAG 1: `cafe_fan_out_fan_in` (`dags/dag1_fan_out_fan_in.py`)
Generates a small orders CSV, then three tasks run in parallel (total revenue, top item, average order value). A `join_results` task merges their outputs and a final task writes a text report. It shows linear and parallel dependencies (fan-out and fan-in) and a non-default trigger rule: the join uses `all_done`, so it runs after all parallel tasks finish, even if one failed.

### DAG 2: `cafe_branching_pipeline` (`dags/dag2_branching_pipeline.py`)
A mini ML pipeline: ingest, validate, train a simple forecast model, evaluate it, then a `BranchPythonOperator` chooses between `promote_model` and `reject_model`. The evaluation accuracy is passed to the branch task with XCom. `ingest_orders` has `retries=2` and `retry_delay=10 seconds`. It shows branching, XCom and retries.

### DAG 3: `cafe_daily_report_idempotent` (`dags/dag3_scheduled_idempotent.py`)
Runs every day at 06:00 (cron `0 6 * * *`). It creates an output folder with a `BashOperator`, generates the day's sales, computes metrics and verifies the report with another `BashOperator`. Output files are named with the logical date (`daily_sales_{{ ds }}.csv`, `report_{{ ds }}.txt`) and written in overwrite mode, so re-running a date replaces the same file instead of adding a duplicate (idempotent).

**Why catchup is False:** I set `catchup=False` so the DAG only runs for new days and does not start a flood of backfill runs on my laptop, since the sample data is generated and old dates add no value.

## Setup (Windows with WSL2 Ubuntu, also works on Linux and macOS)

Airflow version: **2.10.5**, Python **3.12**.

```bash
# 1. Clone and enter the repo
git clone https://github.com/Aqib01-coder/sen337-assignment3-airflow.git
cd sen337-assignment3-airflow

# 2. Create a Python 3.12 virtual environment (uv downloads Python 3.12 if needed)
curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.local/bin/env
uv venv --python 3.12 venv
source venv/bin/activate

# 3. Point Airflow at this folder
export AIRFLOW_HOME=$(pwd)

# 4. Install Airflow with the official constraints file
uv pip install "apache-airflow==2.10.5" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

# 5. Start the scheduler and web UI together
airflow standalone
```

Open http://localhost:8080 and log in as `admin`. The password is printed in the terminal and saved in `standalone_admin_password.txt` (not committed). The DAG files are picked up from the `dags/` folder. Generated data goes to a `data/` folder next to `dags/`; set `CAFE_BASE_DIR` to change it.

## Screenshots

| DAG | Graph view | Successful run |
|---|---|---|
| DAG 1 | ![dag1 graph](screenshots/dag1_graph.png) | ![dag1 success](screenshots/dag1_success.png) |
| DAG 2 | ![dag2 graph](screenshots/dag2_graph.png) | |
| DAG 3 | ![dag3 graph](screenshots/dag3_graph.png) | |
