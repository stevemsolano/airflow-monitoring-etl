"""
Small Airflow 3 DAG to try on your laptop. A miniature of the capacity
pipeline: extract -> aggregate -> SLA check.

Needs Docker Compose (Airflow 3.3). Copy this file into ./dags/, run
docker compose up airflow-init and docker compose up -d, open
http://localhost:8080 (airflow / airflow), unpause the DAG and press
Trigger. The DAG processor picks up new files in 1-2 min.

Try: trigger a run and read the logs; break task 2 on purpose and watch
the retry; backfill with: docker compose run airflow-cli airflow dags
backfill -s 2026-12-01 -e 2026-12-05 capacity_daily_mini
"""

from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "steve",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def extract_demand(**context):
    """Simulate the extract step: pretend we pulled today's demand."""
    import random

    random.seed(42)
    demand = {"kyc_onboarding": 740, "tm_qc": 580, "sanctions": 330}
    total = sum(demand.values())
    print(f"Extracted demand: {demand} (total {total})")
    return total


def build_marts(**context):
    """Aggregate: pull the extract result, compute capacity vs demand."""
    ti = context["ti"]
    demand = ti.xcom_pull(task_ids="extract_demand")
    scheduled_analysts = 410
    capacity = scheduled_analysts * 5  # ~5 cases per analyst per day
    print(f"Demand {demand} vs capacity {capacity}")
    return {"demand": demand, "capacity": capacity}


def check_sla(**context):
    """SLA check: backlog grows only if demand beats capacity."""
    ti = context["ti"]
    result = ti.xcom_pull(task_ids="build_marts")
    backlog = max(0, result["demand"] - result["capacity"])
    print(f"Backlog: {backlog} (SLA breach if > 5000)")
    assert backlog < 5000, f"SLA breached: backlog {backlog}"
    print("SLA OK")


with DAG(
    dag_id="capacity_daily_mini",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["capacity", "demo"],
) as dag:
    extract = PythonOperator(
        task_id="extract_demand",
        python_callable=extract_demand,
    )
    aggregate = PythonOperator(
        task_id="build_marts",
        python_callable=build_marts,
    )
    sla_check = PythonOperator(
        task_id="check_sla",
        python_callable=check_sla,
    )

    extract >> aggregate >> sla_check
