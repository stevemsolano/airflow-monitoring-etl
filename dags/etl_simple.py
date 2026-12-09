"""
Simple Airflow 3 example: one SQL query, two uses.

    extract -> transform -> load
    extract -> counts

extract runs one SQL query on transaction monitoring alerts. The same
result feeds two things: the mart (load) and a risk summary (counts).
The database here is SQLite (comes with Python, no install needed).
In production only the connection changes: SQL Server or Oracle,
through an Airflow connection.
"""

import csv
import os
import sqlite3
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Files live in /opt/airflow/data, mounted to ./data on the laptop (see the
# volume line in docker-compose.yaml).
DATA_DIR = "/opt/airflow/data"
SOURCE_DB = os.path.join(DATA_DIR, "source_alerts.db")
MART_FILE = os.path.join(DATA_DIR, "alerts_mart.csv")

# Demo data: 8 transaction monitoring alerts for one day. In production
# these rows would already be in the alerts table.
# (alert_id, alert_type, risk, status)
SEED_ALERTS = [
    ("A-1001", "structuring", "high", "open"),
    ("A-1002", "sanctions hit", "high", "open"),
    ("A-1003", "unusual volume", "medium", "closed"),
    ("A-1004", "structuring", "medium", "open"),
    ("A-1005", "sanctions hit", "high", "closed"),
    ("A-1006", "unusual volume", "low", "open"),
    ("A-1007", "structuring", "low", "closed"),
    ("A-1008", "unusual volume", "medium", "open"),
]


def extract(**context):
    """Run the SQL query: today's alerts."""
    date = context["logical_date"].strftime("%Y-%m-%d")
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(SOURCE_DB)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS raw_alerts "
        "(alert_id TEXT, alert_date TEXT, alert_type TEXT, risk TEXT, status TEXT)"
    )
    existing = conn.execute(
        "SELECT COUNT(*) FROM raw_alerts WHERE alert_date = ?", (date,)
    ).fetchone()[0]
    if existing == 0:
        conn.executemany(
            "INSERT INTO raw_alerts VALUES (?, ?, ?, ?, ?)",
            [(a[0], date, a[1], a[2], a[3]) for a in SEED_ALERTS],
        )
        conn.commit()
    rows = conn.execute(
        "SELECT alert_id, alert_type, risk, status FROM raw_alerts "
        "WHERE alert_date = ? ORDER BY alert_id",
        (date,),
    ).fetchall()
    conn.close()
    alerts = [
        {"alert_id": r[0], "type": r[1], "risk": r[2], "status": r[3]}
        for r in rows
    ]
    print(f"Extracted {len(alerts)} alerts for {date} (SELECT from raw_alerts)")
    return alerts


def transform(**context):
    """Build the mart rows. High-risk open alerts get flagged for review."""
    ti = context["ti"]
    alerts = ti.xcom_pull(task_ids="extract")
    mart = []
    for a in alerts:
        mart.append(
            {
                "alert_id": a["alert_id"],
                "type": a["type"],
                "risk": a["risk"],
                "status": a["status"],
                "needs_review": "YES"
                if a["risk"] == "high" and a["status"] == "open"
                else "NO",
            }
        )
    print(f"Mart calculated: {len(mart)} rows")
    return mart


def load(**context):
    """Write the mart to the CSV."""
    ti = context["ti"]
    mart = ti.xcom_pull(task_ids="transform")
    os.makedirs(DATA_DIR, exist_ok=True)
    fields = ["alert_id", "type", "risk", "status", "needs_review"]
    with open(MART_FILE, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for row in mart:
            w.writerow(row)
    print(f"Mart updated at {MART_FILE}: {len(mart)} rows in total")
    return MART_FILE


def counts(**context):
    """Count the same alerts by risk and by status."""
    ti = context["ti"]
    alerts = ti.xcom_pull(task_ids="extract")
    by_risk = {}
    by_status = {}
    for a in alerts:
        by_risk[a["risk"]] = by_risk.get(a["risk"], 0) + 1
        by_status[a["status"]] = by_status.get(a["status"], 0) + 1
    print("=== ALERT COUNTS ===")
    for risk in ("high", "medium", "low"):
        print(f"Risk {risk}: {by_risk.get(risk, 0)}")
    for status in ("open", "closed"):
        print(f"Status {status}: {by_status.get(status, 0)}")
    return {"by_risk": by_risk, "by_status": by_status}


with DAG(
    dag_id="etl_simple",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "steve",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["example", "etl", "sql"],
) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)
    t4 = PythonOperator(task_id="counts", python_callable=counts)

    t1 >> [t2, t4]
    t2 >> t3
