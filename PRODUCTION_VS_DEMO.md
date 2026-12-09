# From demo to production: what changes, what stays

This DAG runs on a laptop with Docker Compose. It shows the same patterns
used in production, but several parts are simplified on purpose. This note
lists each one, so a reviewer can see what is real and what is a stand-in.

## What is production-grade already

- **Four steps in order, with retries.** Extract, clean, load, notify.
  `catchup` is off, so a late start never re-runs old days by itself.
- **Cleaning rules are explicit business rules.** Every dropped row is
  counted by rule and reported. Nothing is dropped silently.
- **The load is idempotent.** One row per business key
  (`received_date`, `case_id`). Re-running a day replaces those rows
  instead of duplicating them.
- **Notify runs only after load succeeds.** If the email fails, the task
  fails instead of pretending the team was told.
- **No secrets in the code.** The SMTP password lives in `.env`. The
  Tableau token (Server variant) lives in an Airflow connection. The code
  only knows the names, never the values.

## What is a stand-in, and what replaces it in production

| Demo (this kit) | Production |
|---|---|
| SQLite file, seeded by the DAG itself | SQL Server / Oracle, through an Airflow Connection. The DAG only reads; the source system owns the data. |
| CSV mart on a mounted folder | A table in the warehouse. The CSV works for the demo and for Tableau Public, but it is not a governed mart. |
| Whole rows passed through XCom | Only paths, counts, or keys through XCom. Data stays in staging; XCom is not a data pipe. |
| Gmail + App Password in `.env` | Corporate relay or SendGrid / SES. Credentials in a secrets backend (Vault, Secrets Manager) or an Airflow Connection. |
| Recipient in NOTIFY_EMAIL in `.env` | Recipient list in an Airflow Variable, so it changes without a code change. |
| Copy the file into `dags/` by hand | Git + CI/CD deploys the DAG. |
| No tests | pytest for the cleaning rules, run in CI. |
| Notify on success only | Plus alerting on failure (Slack / PagerDuty / email) and SLA monitoring. |
| Docker Compose on a laptop | Managed Airflow (MWAA / Cloud Composer) or a proper deployment. |

## CI/CD: what this repo has, and what it does not

CI: none. There is no GitHub Actions workflow and no test file in this
repo. A push only uploads the files; nothing checks that the DAGs compile
or that the cleaning rules still work. What CI would run on every push:
`python -m py_compile` on the DAGs, plus pytest for the cleaning rules
(extract, clean, load) with Airflow stubbed, so no Airflow install is
needed. The checks I run locally are not saved as test files in this
repo yet.

CD: none, and it cannot exist as-is. The deploy target is a laptop
(Docker Compose), not a server, so there is nothing for a pipeline to
deploy to. Deploy today is a manual copy of the DAG file into `dags/`.
CD would need a managed Airflow (MWAA / Cloud Composer) or a server
Airflow, and a workflow that copies the DAG there on every push to main.

Interview: "No CI/CD here yet. The DAGs are in Git, and the next step
is a workflow that runs the tests on every push. Deploy is manual
because Airflow runs on my laptop."

## Interview

The structure is the same as production: extract, clean with explicit
rules and a quality report, idempotent load, notify on success. What
changes in production is the setup around it: a real source connection,
a warehouse table instead of a CSV, no data through XCom, secrets in a
vault, and tests plus CI.
