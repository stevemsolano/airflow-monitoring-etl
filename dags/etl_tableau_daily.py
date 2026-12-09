"""
Daily ETL that feeds a Tableau Public monitoring dashboard.

    extract -> transform -> load

extract pulls the day's demand and completed cases per queue (KYC
Onboarding, Transaction Monitoring QC, Sanctions Screening). Here the
numbers are generated; in production this step would read from the case
system or the database. transform works out the backlog and whether the
SLA was met (at least 95% completed). load writes
/opt/airflow/data/daily_mart.csv, one row per date and queue.

Tableau Public has no API and no scheduled refresh. The dashboard is
published by hand from Tableau Desktop (File -> Save to Tableau Public).
The DAG keeps the CSV fresh; the republish is the one manual step.

The chart: daily backlog per queue, one line per queue, reference line
at 25 cases, days that missed SLA marked.
"""

import csv
import os
import random
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Where the mart CSV lives. This folder is mounted to ./data on the laptop
# (see the volume line in docker-compose.yaml), so the file is visible
# outside the container and Tableau can read it.
DATA_DIR = "/opt/airflow/data"
MART_FILE = os.path.join(DATA_DIR, "daily_mart.csv")

# The three queues, with their typical daily demand. The split (45/35/20)
# comes from the capacity planning project: KYC takes the most, then
# Transaction Monitoring QC, then Sanctions.
QUEUES = [
    {"queue": "KYC Onboarding", "demand_min": 700, "demand_max": 800},
    {"queue": "Transaction Monitoring QC", "demand_min": 540, "demand_max": 620},
    {"queue": "Sanctions Screening", "demand_min": 300, "demand_max": 360},
]


def extract(**context):
    """Get the day's demand and completed cases, per queue. The date comes
    from the run; the random numbers are seeded with the date so a day
    reproduces itself."""
    date = context["logical_date"].strftime("%Y-%m-%d")
    random.seed(date)
    rows = []
    for q in QUEUES:
        demand = random.randint(q["demand_min"], q["demand_max"])
        # Completed is 93-100% of demand. Most days the queue keeps up,
        # some days it does not.
        completed = int(demand * random.uniform(0.93, 1.0))
        rows.append(
            {
                "date": date,
                "queue": q["queue"],
                "demand": demand,
                "completed": completed,
            }
        )
    print(f"Extracted {len(rows)} rows for {date}")
    return rows


def transform(**context):
    """Turn the raw numbers into the monitoring mart."""
    ti = context["ti"]
    rows = ti.xcom_pull(task_ids="extract")
    mart = []
    for r in rows:
        backlog = max(0, r["demand"] - r["completed"])
        sla_met = r["completed"] / r["demand"] >= 0.95
        mart.append(
            {
                "date": r["date"],
                "queue": r["queue"],
                "demand": r["demand"],
                "completed": r["completed"],
                "backlog": backlog,
                "sla_met": "YES" if sla_met else "NO",
            }
        )
    print(f"Mart calculated: {len(mart)} rows")
    return mart


def load(**context):
    """Write the mart to the CSV Tableau Desktop reads. One row per
    (date, queue); re-running a day replaces those rows."""
    ti = context["ti"]
    mart = ti.xcom_pull(task_ids="transform")
    os.makedirs(DATA_DIR, exist_ok=True)
    fields = ["date", "queue", "demand", "completed", "backlog", "sla_met"]
    existing = {}
    if os.path.exists(MART_FILE):
        with open(MART_FILE, newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                existing[(row["date"], row["queue"])] = row
    for row in mart:
        existing[(row["date"], row["queue"])] = {c: row[c] for c in fields}
    with open(MART_FILE, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for row in sorted(existing.values(), key=lambda r: (r["date"], r["queue"])):
            w.writerow(row)
    print(f"Mart updated at {MART_FILE}: {len(existing)} rows in total")
    print("Next step (manual, Tableau Public has no API): open the workbook")
    print("in Tableau Desktop and use File -> Save to Tableau Public to republish")
    print("it with the fresh data.")
    return MART_FILE


with DAG(
    dag_id="etl_tableau_daily",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "steve",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["example", "etl", "tableau"],
) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3
