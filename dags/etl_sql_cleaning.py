"""
ETL for case monitoring: SQL extract, cleaning, load, email.

    extract -> clean -> load -> notify

The source is SQLite (comes with Python, no install needed). The query
is a real SELECT. In production only the connection changes: SQL Server
or Oracle, through an Airflow connection.

The raw data is dirty on purpose: duplicates, missing queues, bad or
missing SLA, unknown statuses, cancelled cases. clean drops them by
rule and reports the count per rule. load writes the clean cases to
/opt/airflow/data/clean_cases_mart.csv, one row per
(received_date, case_id). notify emails the team that the file is
ready, through Gmail SMTP: the server settings come from .env, the
login lives in the smtp_default connection (Admin -> Connections).
The password is never in this file. If sending fails, the task fails.

Demo day: 12 rows in, 6 out. Received 6, closed 3, open 3. SLA: 2 of
3 closed on time; 1 breach (KYC case C-1004, 7 days, SLA 5 days).

The clean mart feeds a Tableau monitoring dashboard. In production it
can go to Tableau Server with the Hyper API (see
variants/etl_tableau_daily_server.py).
"""

import csv
import os
import sqlite3
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Files live in /opt/airflow/data, mounted to ./data on the laptop (see the
# volume line in docker-compose.yaml). You can open source_cases.db with
# any SQLite browser and see the raw dirty data.
DATA_DIR = "/opt/airflow/data"
SOURCE_DB = os.path.join(DATA_DIR, "source_cases.db")
MART_FILE = os.path.join(DATA_DIR, "clean_cases_mart.csv")
NOTIFY_DIR = os.path.join(DATA_DIR, "notifications")

# Who gets the "file is ready" email. Read from the environment so the
# address is not written in the code: set NOTIFY_EMAIL in the .env file
# on the laptop (setup.ps1 adds the line), or an Airflow Variable in
# production. The default is a placeholder.
TEAM_EMAIL = os.environ.get("NOTIFY_EMAIL", "data-team@example.com")

# Demo seed data: 12 raw rows for one day, dirty on purpose. In production
# these rows would already be in the source database; here the DAG creates
# them so the example runs anywhere.
# (case_id, queue, status, analyst, sla_days, close_offset_days)
# close_offset None means the case is still open.
SEED_ROWS = [
    ("C-1001", "KYC Onboarding", "closed", "Ana", 5, 1),
    ("C-1002", "Transaction Monitoring QC", "open", "Luis", 5, None),
    ("C-1003", "Sanctions Screening", "closed", "Marta", 2, 2),
    ("C-1004", "KYC Onboarding", "CLOSED", "Ana", 5, 7),
    ("C-1002", "Transaction Monitoring QC", "open", "Luis", 5, None),
    ("C-1005", None, "open", "Pedro", 5, None),
    ("C-1006", "Transaction Monitoring QC", " open ", "Luis", 5, None),
    ("C-1007", "Sanctions Screening", "open", "Rosa", 0, None),
    ("C-1008", "KYC Onboarding", "waiting", "Carlos", 5, None),
    ("C-1009", "Transaction Monitoring QC", "cancelled", "Sofia", 5, None),
    ("C-1010", "KYC Onboarding", "open", "Elena", None, None),
    ("C-1011", "KYC Onboarding", "OPEN", "Diego", 5, None),
]

VALID_STATUSES = ("open", "closed", "cancelled")


def extract(**context):
    """Read the day's cases from the SQL database. The table and the demo
    rows are created the first time a date runs; later runs for the same
    date find them already there."""
    date = context["logical_date"].strftime("%Y-%m-%d")
    run_date = datetime.strptime(date, "%Y-%m-%d").date()
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(SOURCE_DB)
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS raw_cases ("
            "  received_date TEXT, case_id TEXT, queue TEXT,"
            "  status TEXT, analyst TEXT, sla_days INTEGER,"
            "  closed_date TEXT)"
        )
        already = conn.execute(
            "SELECT COUNT(*) FROM raw_cases WHERE received_date = ?", (date,)
        ).fetchone()[0]
        if already == 0:
            seed = []
            for case_id, queue, status, analyst, sla, offset in SEED_ROWS:
                closed = None
                if offset is not None:
                    closed = (run_date + timedelta(days=offset)).isoformat()
                seed.append((date, case_id, queue, status, analyst, sla, closed))
            conn.executemany(
                "INSERT INTO raw_cases VALUES (?, ?, ?, ?, ?, ?, ?)", seed
            )
            conn.commit()
        rows = conn.execute(
            "SELECT case_id, queue, received_date, status, analyst,"
            " sla_days, closed_date FROM raw_cases"
            " WHERE received_date = ? ORDER BY case_id",
            (date,),
        ).fetchall()
    finally:
        conn.close()
    result = [
        {
            "case_id": r[0],
            "queue": r[1],
            "received_date": r[2],
            "status": r[3],
            "analyst": r[4],
            "sla_days": r[5],
            "closed_date": r[6],
        }
        for r in rows
    ]
    print(f"Extracted {len(result)} rows for {date} (SELECT from raw_cases)")
    return result


def clean(**context):
    """Apply the cleaning rules. Every drop is counted by rule, so the
    log says what happened to the data."""
    ti = context["ti"]
    date = context["logical_date"].strftime("%Y-%m-%d")
    rows = ti.xcom_pull(task_ids="extract")
    dropped = {
        "duplicate": 0,
        "missing_queue": 0,
        "missing_sla": 0,
        "bad_sla": 0,
        "unknown_status": 0,
        "cancelled": 0,
    }
    seen_cases = set()
    mart = []
    for r in rows:
        if not r["queue"]:
            dropped["missing_queue"] += 1
            continue
        if r["sla_days"] is None:
            dropped["missing_sla"] += 1
            continue
        if r["sla_days"] <= 0:
            dropped["bad_sla"] += 1
            continue
        # Status is normalized first: case and spaces do not matter.
        status = (r["status"] or "").strip().lower()
        if status not in VALID_STATUSES:
            dropped["unknown_status"] += 1
            continue
        if status == "cancelled":
            dropped["cancelled"] += 1
            continue
        # A duplicate only counts after the other rules pass: if the first
        # copy was dropped for another reason, a clean second copy counts.
        if r["case_id"] in seen_cases:
            dropped["duplicate"] += 1
            continue
        seen_cases.add(r["case_id"])
        # SLA met: closed within the SLA days. Open cases have no SLA result yet.
        sla_met = ""
        if status == "closed" and r["closed_date"]:
            received = datetime.strptime(r["received_date"], "%Y-%m-%d").date()
            closed = datetime.strptime(r["closed_date"], "%Y-%m-%d").date()
            sla_met = "YES" if (closed - received).days <= r["sla_days"] else "NO"
        mart.append(
            {
                "case_id": r["case_id"],
                "queue": r["queue"].strip(),
                "received_date": r["received_date"],
                "closed_date": r["closed_date"] or "",
                "status": status,
                "analyst": (r["analyst"] or "").strip(),
                "sla_days": r["sla_days"],
                "sla_met": sla_met,
            }
        )
    print("=== DATA QUALITY REPORT ===")
    print(f"Rows in: {len(rows)}")
    for rule, count in dropped.items():
        print(f"Dropped ({rule}): {count}")
    print(f"Rows out: {len(mart)}")
    print("=== MONITORING SUMMARY ===")
    per_queue = []
    for q in sorted(set(m["queue"] for m in mart)):
        q_rows = [m for m in mart if m["queue"] == q]
        closed = [m for m in q_rows if m["status"] == "closed"]
        opened = [m for m in q_rows if m["status"] == "open"]
        on_time = [m for m in closed if m["sla_met"] == "YES"]
        per_queue.append(
            {
                "queue": q,
                "received": len(q_rows),
                "closed": len(closed),
                "open": len(opened),
                "sla_on_time": len(on_time),
                "sla_total": len(closed),
            }
        )
        print(
            f"{q}: received {len(q_rows)}, closed {len(closed)}, "
            f"open (backlog) {len(opened)}, SLA on time "
            f"{len(on_time)}/{len(closed)}"
        )
    closed_all = [m for m in mart if m["status"] == "closed"]
    report = {
        "date": date,
        "rows_in": len(rows),
        "dropped": dropped,
        "rows_out": len(mart),
        "received": len(mart),
        "closed": len(closed_all),
        "open": len([m for m in mart if m["status"] == "open"]),
        "sla_on_time": len([m for m in closed_all if m["sla_met"] == "YES"]),
        "sla_total": len(closed_all),
        "per_queue": per_queue,
    }
    return {"mart": mart, "report": report}


def load(**context):
    """Write the clean mart to the CSV. One row per (received_date,
    case_id); re-running a day replaces those rows."""
    ti = context["ti"]
    result = ti.xcom_pull(task_ids="clean")
    mart = result["mart"]
    os.makedirs(DATA_DIR, exist_ok=True)
    fields = ["case_id", "queue", "received_date", "closed_date", "status",
              "analyst", "sla_days", "sla_met"]
    existing = {}
    if os.path.exists(MART_FILE):
        with open(MART_FILE, newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                existing[(row["received_date"], row["case_id"])] = row
    for row in mart:
        existing[(row["received_date"], row["case_id"])] = {c: row[c] for c in fields}
    with open(MART_FILE, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for row in sorted(existing.values(), key=lambda r: (r["received_date"], r["case_id"])):
            w.writerow(row)
    print(f"Clean mart updated at {MART_FILE}: {len(existing)} rows in total")
    print("This mart is the input for a Tableau monitoring dashboard: count")
    print("open cases by queue and date for the backlog line, and received")
    print("vs closed for the demand vs completed lines. In production it")
    print("can be uploaded to Tableau Server with the Hyper API (see")
    print("variants/etl_tableau_daily_server.py).")
    return MART_FILE


def notify(**context):
    """Tell the team the file is ready, by real email. The server
    settings live in .env; the login lives in the smtp_default
    connection. The email is also saved as a .eml file. If sending fails,
    the task fails."""
    from airflow.utils.email import send_email

    ti = context["ti"]
    report = ti.xcom_pull(task_ids="clean")["report"]
    date = report["date"]
    dropped = ", ".join(f"{rule} {count}" for rule, count in report["dropped"].items())
    text_lines = [
        f"The monitoring mart for {date} is ready.",
        f"File: {MART_FILE}",
        "",
        f"Rows in: {report['rows_in']}",
        f"Rows out: {report['rows_out']}",
        f"Dropped: {dropped}",
        "",
        "Monitoring summary:",
    ]
    for q in report["per_queue"]:
        text_lines.append(
            f"- {q['queue']}: received {q['received']}, closed {q['closed']}, "
            f"open (backlog) {q['open']}, SLA on time "
            f"{q['sla_on_time']}/{q['sla_total']}"
        )
    text_lines += [
        "",
        "This is an automatic message from the etl_sql_cleaning DAG.",
    ]
    body_text = "\n".join(text_lines)
    subject = f"Monitoring mart ready - {date}"
    # Save the email as a file first, as a record of what was sent.
    os.makedirs(NOTIFY_DIR, exist_ok=True)
    email_file = os.path.join(NOTIFY_DIR, f"email_{date}.eml")
    with open(email_file, "w", encoding="utf-8") as fh:
        fh.write(f"To: {TEAM_EMAIL}\nSubject: {subject}\n\n{body_text}\n")
    print(f"Notification saved at {email_file}")
    # Send it. The HTML version is the same text with line breaks.
    html_body = "<html><body>" + body_text.replace("\n", "<br>\n") + "</body></html>"
    try:
        send_email(to=TEAM_EMAIL, subject=subject, html_content=html_body)
    except Exception as exc:
        print("EMAIL NOT SENT: the SMTP settings are missing or wrong.")
        print(f"Error: {exc}")
        print("Fix: check the smtp_default connection (Admin -> Connections)")
        print("and the SMTP lines in .env (see setup.ps1),")
        print("then run: docker compose up -d")
        raise
    print(f"Email sent to {TEAM_EMAIL}")
    return email_file


with DAG(
    dag_id="etl_sql_cleaning",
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
    t2 = PythonOperator(task_id="clean", python_callable=clean)
    t3 = PythonOperator(task_id="load", python_callable=load)
    t4 = PythonOperator(task_id="notify", python_callable=notify)

    t1 >> t2 >> t3 >> t4
