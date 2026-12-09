"""
SERVER VARIANT of etl_tableau_daily.py. Use this file INSTEAD of
dags/etl_tableau_daily.py, not alongside it: both define the same
dag_id, so Airflow would see the DAG twice.

Use it when the dashboard lives on Tableau Server or Tableau Cloud
(not Tableau Public). Public has no API, so this file does not apply
there.

    extract -> transform -> load -> build_hyper -> publish

Same ETL as the Public DAG, plus two steps: build_hyper turns the CSV
into a Tableau extract (.hyper), and publish sends it to the server
through the REST API, overwriting the data source. If the credentials
are not set, publish does not fail: it leaves the .hyper file ready
and prints the manual step.

Credentials (nothing is hardcoded): an Airflow connection named
"tableau_server" (Admin -> Connections), or the TABLEAU_* variables in
.env for local testing only. The connection wins if it exists. The
token is a Personal Access Token; the secret is shown only once.
"""

import csv
import os
import random
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Where the mart files live. This folder is mounted to ./data on the laptop
# (see the volume line in docker-compose.yaml), so the files are visible
# outside the container and Tableau can read them.
DATA_DIR = "/opt/airflow/data"
MART_FILE = os.path.join(DATA_DIR, "daily_mart.csv")
HYPER_FILE = os.path.join(DATA_DIR, "daily_mart.hyper")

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
    """Write the mart to the CSV the .hyper file is built from. One row
    per (date, queue); re-running a day replaces those rows."""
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
    return MART_FILE


def build_hyper(**context):
    """Turn the mart CSV into a Tableau extract (.hyper file). Building it
    here means the file always matches the mart that was just loaded:
    same run, same data."""
    try:
        from tableauhyperapi import (
            HyperProcess,
            Connection,
            Telemetry,
            TableDefinition,
            SqlType,
            Inserter,
            CreateMode,
            TableName,
        )
    except ImportError:
        raise ImportError(
            "tableauhyperapi is not installed in this Airflow image. "
            "Build the image from the Dockerfile in this kit and set "
            "AIRFLOW_IMAGE_NAME=airflow-tableau:3.3.2 in the .env file."
        )

    # Read the mart and convert the date text ("2026-12-08") into real dates,
    # so the column is a date in Tableau and not just text.
    rows = []
    with open(MART_FILE, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            y, m, d = map(int, r["date"].split("-"))
            rows.append(
                (
                    datetime(y, m, d).date(),
                    r["queue"],
                    int(r["demand"]),
                    int(r["completed"]),
                    int(r["backlog"]),
                    r["sla_met"],
                )
            )

    table = TableDefinition(
        TableName("Extract", "Extract"),
        [
            TableDefinition.Column("date", SqlType.date()),
            TableDefinition.Column("queue", SqlType.text()),
            TableDefinition.Column("demand", SqlType.int()),
            TableDefinition.Column("completed", SqlType.int()),
            TableDefinition.Column("backlog", SqlType.int()),
            TableDefinition.Column("sla_met", SqlType.text()),
        ],
    )

    # CREATE_AND_REPLACE: every run builds a fresh file from the current mart.
    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hp:
        with Connection(hp.endpoint, HYPER_FILE, CreateMode.CREATE_AND_REPLACE) as conn:
            conn.catalog.create_schema("Extract")
            conn.catalog.create_table(table)
            with Inserter(conn, table) as ins:
                for row in rows:
                    ins.add_row(row)
                ins.execute()
            count = conn.execute_scalar_query(
                'SELECT COUNT(*) FROM "Extract"."Extract"'
            )
    print(f"Hyper extract built at {HYPER_FILE}: {count} rows")
    return HYPER_FILE


def _tableau_signin(host, api, token_name, token_secret, site):
    """Sign in to Tableau Server with a Personal Access Token. Returns
    the session token and the site id."""
    body = (
        '<tsRequest><credentials name="%s" password="%s">'
        '<site contentUrl="%s"/></credentials></tsRequest>'
        % (token_name, token_secret, site)
    )
    req = urllib.request.Request(
        f"{host}/api/{api}/auth/signin",
        data=body.encode("utf-8"),
        headers={"Content-Type": "application/xml"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        root = ET.fromstring(resp.read())
    ns = {"t": "http://tableau.com/api"}
    token = root.find(".//t:credentials", ns).get("token")
    site_id = root.find(".//t:site", ns).get("id")
    return token, site_id


def _tableau_project_id(host, api, token, site_id, configured):
    """Work out which project the data source goes into. TABLEAU_PROJECT_ID
    wins if set; otherwise the project called "Default", or the first one."""
    if configured:
        return configured
    req = urllib.request.Request(
        f"{host}/api/{api}/sites/{site_id}/projects?pageSize=100",
        headers={"X-Tableau-Auth": token},
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        root = ET.fromstring(resp.read())
    ns = {"t": "http://tableau.com/api"}
    projects = root.findall(".//t:project", ns)
    for p in projects:
        if p.get("name") == "Default":
            return p.get("id")
    return projects[0].get("id") if projects else None


def _publish_datasource(host, api, token, site_id, hyper_path, name, project_id):
    """Publish the .hyper file as a data source, overwriting the old one.
    One multipart request: the XML says what to publish and where, and
    the file goes along in the same request. overwrite=true means the
    dashboard keeps pointing at the same data source and just sees new
    data."""
    boundary = "----tableau-boundary-7d2e4a1f"
    payload_xml = (
        '<tsRequest><datasource name="%s">'
        '<project id="%s"/></datasource></tsRequest>' % (name, project_id)
    )
    with open(hyper_path, "rb") as fh:
        file_bytes = fh.read()
    body = b""
    body += ("--" + boundary + "\r\n").encode()
    body += b'Content-Disposition: form-data; name="request_payload"\r\n\r\n'
    body += payload_xml.encode("utf-8") + b"\r\n"
    body += ("--" + boundary + "\r\n").encode()
    body += (
        'Content-Disposition: form-data; name="tableausource"; '
        'filename="daily_mart.hyper"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode()
    body += file_bytes + b"\r\n"
    body += ("--" + boundary + "--\r\n").encode()
    req = urllib.request.Request(
        f"{host}/api/{api}/sites/{site_id}/datasources?overwrite=true",
        data=body,
        headers={
            "X-Tableau-Auth": token,
            "Content-Type": f"multipart/mixed; boundary={boundary}",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:
        root = ET.fromstring(resp.read())
    ns = {"t": "http://tableau.com/api"}
    ds = root.find(".//t:datasource", ns)
    print(f"Published data source '{name}' (id {ds.get('id')})")
    return ds.get("id")


def _tableau_credentials():
    """Get the Tableau Server credentials. First the Airflow connection
    named "tableau_server" (Admin -> Connections). Fallback, for local
    testing only: the TABLEAU_* variables in .env. If the connection
    exists, it wins."""
    host = site = token_name = token_secret = ""
    project_id = ""
    ds_name = "daily_mart"
    try:
        from airflow.hooks.base import BaseHook

        conn = BaseHook.get_connection("tableau_server")
        host = (conn.host or "").rstrip("/")
        token_name = conn.login or ""
        token_secret = conn.password or ""
        extra = conn.extra_dejson or {}
        site = extra.get("site", "")
        project_id = extra.get("project_id", "")
        ds_name = extra.get("datasource_name", "daily_mart")
        print("Using the tableau_server connection.")
    except Exception as exc:  # noqa: BLE001 - the connection may simply not exist yet
        print(f"No tableau_server connection found ({exc}); using env vars (local dev only).")
    if not (host and token_name and token_secret):
        host = os.environ.get("TABLEAU_HOST", "").rstrip("/")
        site = os.environ.get("TABLEAU_SITE", site)
        token_name = os.environ.get("TABLEAU_TOKEN_NAME", "")
        token_secret = os.environ.get("TABLEAU_TOKEN_SECRET", "")
        project_id = os.environ.get("TABLEAU_PROJECT_ID", project_id)
        ds_name = os.environ.get("TABLEAU_DATASOURCE_NAME", ds_name)
    # Accept a bare hostname too: without a scheme, Tableau gets https://.
    if host and not host.startswith("http"):
        host = "https://" + host
    return host, site, token_name, token_secret, project_id, ds_name


def publish(**context):
    """Send the .hyper file to Tableau Server. If the credentials are not
    set, the task does not fail: the .hyper file is already built, so it
    prints where the file is and the manual step, and ends fine."""
    ti = context["ti"]
    hyper_path = ti.xcom_pull(task_ids="build_hyper")
    host, site, token_name, token_secret, project_id, ds_name = _tableau_credentials()

    if not (host and token_name and token_secret):
        print("No Tableau Server credentials set: the extract is already built at")
        print(f"  {hyper_path}")
        print("To publish it by hand:")
        print("  - Tableau Desktop: connect to the mart CSV, create an extract")
        print("    (that makes the .hyper file) and publish the data source to the server.")
        print("  - Or create the tableau_server connection in Airflow (Admin ->")
        print("    Connections), or set TABLEAU_HOST, TABLEAU_TOKEN_NAME and")
        print("    TABLEAU_TOKEN_SECRET in the .env file, and the next run will")
        print("    publish it itself.")
        return "no-credentials"

    api = "3.21"
    token, site_id = _tableau_signin(host, api, token_name, token_secret, site)
    try:
        project = _tableau_project_id(host, api, token, site_id, project_id)
        _publish_datasource(host, api, token, site_id, hyper_path, ds_name, project)
    finally:
        # Sign out, so the session token does not stay open.
        req = urllib.request.Request(
            f"{host}/api/{api}/auth/signout",
            data=b"", headers={"X-Tableau-Auth": token}, method="POST",
        )
        try:
            urllib.request.urlopen(req, timeout=30)
        except urllib.error.URLError:
            pass
    return "published"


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
    t4 = PythonOperator(task_id="build_hyper", python_callable=build_hyper)
    t5 = PythonOperator(task_id="publish", python_callable=publish)

    t1 >> t2 >> t3 >> t4 >> t5
