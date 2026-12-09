"""
Simple Airflow 3 example: a 3-step ETL, no capacity logic.

    extract -> transform -> load

extract makes up 4 sales (shirt, pants, shoes). In real life they would
come from a database or a file. transform works out the total sold, the
average ticket and the top product. load prints the summary; in real
life it would write it to a table or a file.
"""

from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


def extract(**context):
    """Get the data (here it is made up)."""
    sales = [
        {"product": "shirt", "quantity": 3, "price": 25},
        {"product": "pants", "quantity": 2, "price": 40},
        {"product": "shirt", "quantity": 1, "price": 25},
        {"product": "shoes", "quantity": 1, "price": 80},
    ]
    print(f"Extracted {len(sales)} sales")
    return sales


def transform(**context):
    """Add up the sales."""
    ti = context["ti"]
    sales = ti.xcom_pull(task_ids="extract")
    total = sum(s["quantity"] * s["price"] for s in sales)
    avg_ticket = total / len(sales)
    top = max(sales, key=lambda s: s["quantity"] * s["price"])
    summary = {
        "total": total,
        "avg_ticket": round(avg_ticket, 2),
        "top_product": top["product"],
    }
    print(f"Summary calculated: {summary}")
    return summary


def load(**context):
    """Leave the result ready (here it prints it)."""
    ti = context["ti"]
    summary = ti.xcom_pull(task_ids="transform")
    print("=== DAILY SALES SUMMARY ===")
    print(f"Total sold: ${summary['total']}")
    print(f"Average ticket: ${summary['avg_ticket']}")
    print(f"Top product: {summary['top_product']}")
    print("Load completed")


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
    tags=["example", "etl"],
) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3
