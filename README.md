# Airflow on your laptop: ready-to-run kit

A working Airflow example for interviews: a monitoring ETL (SQL extract,
data cleaning with a quality report, email notification) plus a daily
Tableau mart. All DAGs are in English, commented simply. See
PRODUCTION_VS_DEMO.md for what is production-grade and what is a stand-in.

**Why:** have a real Airflow example running on your laptop, so you can
answer in an interview how you use it. A small version of the capacity
pipeline: extract, aggregate, check SLA, with retries.

**Interview:** at work my production orchestration is Prefect; Airflow is
the variant I run locally the same way: DAGs in Git, scheduled runs,
retries, alerts on failure, backfills with validation. The concepts are
the same; only the tool changes. (Same as `docs/orchestration.md` in the
portfolio: Prefect here, Airflow as the documented 1:1 variant.)

## Status: where things stand

- 2026-12-08 21:42 EST: Docker Desktop 29.10.1 installed, WSL 3.0.5 + Ubuntu
  installed, stack up (`docker compose up -d`, 8/8 containers,
  apiserver healthy) and the simple DAG ran first try: Success,
  3/3 tasks green, 3.31 s. Login http://localhost:8080, `airflow` /
  `airflow`.

## Tableau DAG: `etl_tableau_daily` (Tableau Public)

A daily ETL that feeds a Tableau Public dashboard:

```
extract -> transform -> load
```

1. **extract:** demand and completed cases for the day, per queue (KYC, TM QC, Sanctions),
   seeded by date (reproducible).
2. **transform:** backlog for the day and SLA per queue.
3. **load:** writes/updates `data/daily_mart.csv`, one row per date and
   queue; re-running the same day does not duplicate (upsert by date+queue).

Tableau Public has no API, no scheduled refresh, no access tokens:
the dashboard is published by hand from Tableau Desktop (File → Save to
Tableau Public) and the data travels inside the workbook. To update it,
republish from Desktop. The DAG leaves the CSV fresh every morning; the
republish is the only manual step. For the same reason, this DAG has no
secrets: a Public workbook is public by definition.

For the CSV to land on your laptop, `docker-compose.yaml` needs one more
line under `x-airflow-common` → `volumes`:

```
      - ${AIRFLOW_PROJ_DIR:-.}/data:/opt/airflow/data
```

`setup.ps1` already creates the `data/` folder and warns you if that line
is missing. After adding it: `docker compose up -d`.

**Variant for Tableau Server / Cloud:** `variants/etl_tableau_daily_server.py`
Same ETL, but it builds a `.hyper` extract and publishes it through the
REST API (overwrites the data source). It needs the image with the Hyper API
(`Dockerfile` in this kit) and the credentials in the `tableau_server`
connection or in `.env`. Use it INSTEAD of the DAG in `dags/`, not with it:
both define the same `dag_id`.

**Interview:** "the DAG runs the ETL every morning and leaves the mart
ready; I publish the dashboard from Tableau Desktop, and the data is
fresh because the DAG already did the work."

## Secrets, the production way (nothing hardcoded). Server variant only

No secret is written in the DAG code: only the setting names
(`TABLEAU_HOST`, `tableau_server`), never their values. The credentials
live in one of these two places, in this order:

1. **Airflow connection `tableau_server` (the production way).** In the
   UI: Admin → Connections → Add. Type `HTTP`.
   - Host: the server URL
   - Login: the token name
   - Password: the token secret (stays encrypted in the database with
     the Fernet key, not in a file)
   - Extra (JSON): `{"site": "", "project_id": "", "datasource_name": "daily_mart"}`
   If the connection exists, the DAG uses it and ignores the env vars.
2. **`TABLEAU_*` variables in `.env` (local testing only).** If there is
   no connection, the DAG uses them and says so in the log. Not used in
   production.

The rest of the layers:

- **`.env` never goes to Git:** the kit has a `.gitignore` with `.env` and
  `*.hyper`. `setup.ps1` never overwrites `.env`: it only adds the lines
  that are missing. (Before, it overwrote the whole file: running it again
  would have wiped the Tableau secrets.)
- **FERNET_KEY:** encrypts the passwords Airflow keeps in its database.
  `setup.ps1` generates one if missing. It is created once: never change
  it after, or the stored passwords stop working. Do not share it or
  commit it.
- **File permissions:** `setup.ps1` locks `.env` to your Windows user only
  (`icacls`).
- **The token:** create it only for this DAG (name `airflow-daily-mart`),
  from a user that can only reach that project. Rotate it now and then:
  create a new token, update the connection, revoke the old one.

**Interview:** "the credentials live in an Airflow connection, encrypted
with the Fernet key; the code only knows the connection name, never the
secret."

**Interview (Server variant):** "the DAG runs the ETL every morning,
builds a Hyper extract from the mart and publishes it to Tableau Server,
so the dashboard has the day's numbers without anyone touching it."

## Outgoing email (SMTP): so the DAG alert really arrives

The `notify` task (in `etl_simple` and `etl_sql_cleaning`) sends the
email through Gmail SMTP. Two places hold the settings, and both are
needed:

- `.env` holds the server: host, port, TLS, the sender address and the
  recipient. `setup.ps1` already leaves those lines; you just fill in
  your Gmail in `AIRFLOW__SMTP__SMTP_MAIL_FROM=` and the recipient in
  `NOTIFY_EMAIL=`.
- The login (your Gmail + App Password) lives in an Airflow connection
  named `smtp_default`, not in `.env`: Airflow 3 reads the SMTP login
  only from that connection, so a user/password in `.env` would do
  nothing. Create it in the UI: Admin → Connections → + Add:
  Connection Id `smtp_default`, Connection Type `SMTP`,
  Host `smtp.gmail.com`, Port `587`, Login your Gmail, Password the
  16 characters (no spaces). No restart needed after saving it.

To get the App Password: in your Google account, turn on 2-Step
Verification if it is off (Google Account → Security → 2-Step
Verification), then on that same page: App passwords → app **Mail** →
Generate. It gives you 16 characters. Your normal Gmail password does
not work for SMTP: it has to be the App Password.

Then restart the containers so they read `.env` (`docker compose up -d`),
trigger the DAG and check your inbox (the address you put in
`NOTIFY_EMAIL`). The email is also saved as
`data/notifications/email_YYYY-MM-DD.eml`, as a record.

If the email does not arrive: open the logs of the `notify` task. If SMTP
is not set up, the task fails on purpose (it does not stay green pretending
it sent the alert) and the log says what is missing.

## Step 0: Install Docker Desktop

1. Download: https://www.docker.com/products/docker-desktop/, "Download for Windows" button.
2. Run the installer with the defaults (it uses the WSL2 backend).
3. When it finishes, open Docker Desktop and wait until it says it is running
   (bottom left, the icon stops being orange).
4. Close PowerShell and open it again, and check:
   ```
   docker --version
   docker compose version
   wsl --list --verbose
   ```
   If `docker --version` still says "not recognized", close the terminal and
   open it again: the installer updates the PATH and the old terminal does
   not see it. If `wsl --list` says there is no WSL, run in PowerShell as
   administrator: `wsl --install -d Ubuntu` and restart.

Also: Docker Desktop → Settings → Resources → Memory, at least **4 GB**
(8 GB better). If `airflow-init` later fails with exit code 1, it is almost
always memory: raise it and run init again.

## Step 1: Set up the folder (one script)

Copy this `airflow-laptop-kit` folder to your laptop (for example
`C:\airflow-lab`), open PowerShell **in that folder** and run:

```
.\setup.ps1
```

The script checks Docker, creates `dags/ logs/ plugins/ config/`, downloads
the official `docker-compose.yaml` (Airflow 3.3, `stable`), creates `.env`
with `AIRFLOW_UID=50000` (on Windows it avoids the warning about an unset
UID) and leaves the `capacity_daily_mini.py` DAG already in `dags/`.

If you would rather do it by hand, the commands are the same ones the script
runs:

```
mkdir airflow-lab; cd airflow-lab
curl.exe -LfO https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml
mkdir dags, logs, plugins, config
"AIRFLOW_UID=50000" | Out-File -Encoding ascii .env
copy capacity_daily_mini.py dags\
```

## Step 2: Init and start

```
docker compose up airflow-init
docker compose up -d
```

- The first time it downloads the image (~1.5 GB), it takes a few minutes.
- `airflow-init` has to end with `exited with code 0`. If it ends with code 1,
  raise the Docker memory (Step 0) and run `docker compose down --volumes`
  and then `docker compose up airflow-init` again.
- Open http://localhost:8080, login `airflow` / `airflow`.
- The DAG shows as `capacity_daily_mini`, paused: turn it on and press
  **Trigger**. It takes 1–2 min to show up the first time.

## Step 3: Practice (this is what counts in an interview)

1. **A normal run:** Trigger → Graph view → click a task → Logs.
   You will see: demand 1,650 (740 + 580 + 330) vs capacity 2,050 (410 analysts
   × 5 cases/day) → backlog 0, SLA OK.
2. **A retry on purpose:** break task 2 (`build_marts`, for example
   change `scheduled_analysts` to 0 or add `raise Exception("test")`),
   run it again and watch the retry (set to 2 retries, 5 min).
   Then undo the change.
3. **Backfill:**
   ```
   docker compose run airflow-cli airflow dags backfill -s 2026-12-01 -e 2026-12-05 capacity_daily_mini
   ```

## Stop / clean up

```
docker compose down        # stops, keeps data
docker compose down -v     # stops and deletes volumes (start from zero)
```

## If something fails

| Symptom | Likely cause / fix |
|---|---|
| `docker` not recognized | Docker Desktop not installed, or the terminal was open before installing it: close it and open it again |
| `wsl --list` empty / WSL error | `wsl --install -d Ubuntu` as administrator + restart |
| `airflow-init` exit code 1 | Docker memory under 4 GB: Settings → Resources → Memory |
| Port 8080 busy | Another service on 8080; stop that service or change the port in the compose file |
| The DAG does not show up | Wait 1–2 min (the DAG processor picks it up); check the file is in `dags/` and named `capacity_daily_mini.py` |

## Files in this kit

- `dags/etl_simple.py`: the simple example: one SQL query on transaction
  monitoring alerts, and the result feeds two things (the mart file and a
  risk summary), then an email tells the team the file is ready. The one
  to run live in an interview; syntax checked. The first run on 2026-12-08
  21:42 EST (3/3 green, 3.31 s) was the earlier sales version.
- `dags/etl_sql_cleaning.py`: monitoring ETL with a real SQL source (SQLite,
  comes with Python) and cleaning with a quality report: 12 cases in per
  day, 6 rules, 6 clean cases out (received 6, closed 3, open 3; SLA 2 of 3
  on time, 1 breach). 4 tasks: extract → clean → load → notify (sends the
  email through Gmail SMTP; the email is also saved as .eml in
  data/notifications, and if sending fails the task fails on purpose). The
  clean mart is the input for a Tableau monitoring dashboard; in production
  it can go to the Server with the Hyper API (see the variant). All in
  English, commented for review.
- `dags/etl_tableau_daily.py`: daily ETL that feeds a Tableau Public
  dashboard: mart CSV (upsert, no duplicates, checked by simulation).
  All in English, commented for review. Publishing to Public is done by
  hand from Desktop (Public has no API).
- `variants/etl_tableau_daily_server.py`: variant for Tableau Server /
  Cloud: same ETL, but it builds a `.hyper` extract (42 rows checked)
  and publishes it through the REST API (overwrites the data source; with
  no credentials it leaves the file ready and does not fail). Use it INSTEAD
  of the DAG in `dags/`.
- `Dockerfile`: Airflow image + Hyper API (`tableauhyperapi`), only for
  the Server variant (`build_hyper` step).
- `data/daily_mart_sample.csv`: 14-day sample (42 rows) of the mart,
  same logic and seeds as the DAG.
- `dags/capacity_daily_mini.py`: the DAG (syntax checked with
  `py_compile`; the real test is Airflow on your machine).
- `setup.ps1`: sets up the folder, downloads the official compose file
  and leaves `.env` ready. Pure ASCII (a long dash broke PowerShell 5.1 on
  2026-12-08; do not put non-ASCII characters back in).
- `PRODUCTION_VS_DEMO.md`: what is production-grade and what is a stand-in,
  including the CI/CD limits.
- `README.md`: this file.

Sources checked 2026-12-08: official Airflow 3.3 guide
https://airflow.apache.org/docs/apache-airflow/3.3.1/howto/docker-compose/index.html
(`airflow-init` still exists in 3.3, Compose v2.14+, 4 GB minimum,
login `airflow`/`airflow` on `localhost:8080`).
