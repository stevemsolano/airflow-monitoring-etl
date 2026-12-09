# Set up the Airflow example on your laptop (Windows + Docker Desktop).
# Run it in PowerShell FROM the airflow-lab folder, AFTER installing
# Docker Desktop and checking that `docker --version` works.
# It does not install Docker: that is Step 0 in README.md.

$ErrorActionPreference = "Stop"

# 1. Check Docker
try {
    $dockerVersion = docker --version
    Write-Host "OK: $dockerVersion"
} catch {
    Write-Host "Docker is not responding. Install Docker Desktop first (see README Step 0), open Docker Desktop, close this terminal and open it again." -ForegroundColor Red
    exit 1
}
docker compose version

# 2. Folders the official compose file expects (data/ holds the Tableau mart CSV)
New-Item -ItemType Directory -Force -Path dags, logs, plugins, config, data | Out-Null

# 3. Official compose file (Airflow 3.3, stable)
if (-not (Test-Path "docker-compose.yaml")) {
    curl.exe -LfO https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml
    Write-Host "Downloaded docker-compose.yaml"
} else {
    Write-Host "docker-compose.yaml already exists, not downloaded again"
}

# 3b. ./data volume for the Tableau DAG (the mart CSV has to land on your laptop)
$composeText = Get-Content "docker-compose.yaml" -Raw
if (-not $composeText.Contains('/opt/airflow/data')) {
    Write-Host 'For the etl_tableau_daily DAG to leave the mart on your laptop, add this line in docker-compose.yaml, under x-airflow-common -> volumes:' -ForegroundColor Yellow
    Write-Host '      - ${AIRFLOW_PROJ_DIR:-.}/data:/opt/airflow/data' -ForegroundColor Yellow
    Write-Host 'Then run: docker compose up -d' -ForegroundColor Yellow
}

# 4. .env: NEVER overwrite it. It holds secrets (FERNET_KEY, Tableau token),
# so we only add lines that are missing and keep everything else untouched.
# (An earlier version of this script overwrote the whole file: running it
# again would have wiped the Tableau secrets. That is fixed here.)
$envLines = @()
if (Test-Path ".env") { $envLines = @(Get-Content ".env") }
if (-not ($envLines -match '^AIRFLOW_UID=')) { $envLines += "AIRFLOW_UID=50000" }
if (-not ($envLines -match '^FERNET_KEY=')) {
    # A Fernet key encrypts the connection passwords Airflow stores in its
    # database. Generate it once, keep it in this file, never commit it,
    # and never change it afterwards: changing it makes every stored
    # password unreadable.
    $rng = New-Object System.Security.Cryptography.RNGCryptoServiceProvider
    $bytes = New-Object byte[] 32
    $rng.GetBytes($bytes)
    $key = [Convert]::ToBase64String($bytes).Replace('+','-').Replace('/','_')
    $envLines += "FERNET_KEY=$key"
    Write-Host "FERNET_KEY generated and saved in .env (do not share it or commit it)." -ForegroundColor Yellow
}
# 4b. SMTP server for the email alert in the DAGs (Gmail). The server
# settings live here in .env; the login does NOT: Airflow 3 reads the
# SMTP login only from a connection named smtp_default (Admin ->
# Connections in the UI), so SMTP_USER/SMTP_PASSWORD lines in .env would
# do nothing. See the SMTP section in README.md for the connection fields.
# The lines stay empty: fill them in .env with your Gmail address
# (SMTP_MAIL_FROM) and the recipient (NOTIFY_EMAIL).
# The App Password (created in your Google account, never written here
# and never shared) goes in the smtp_default connection, not in .env.
# With 2-Step Verification on: Google Account -> Security ->
# 2-Step Verification -> App passwords -> Mail -> Generate. It is 16
# characters: paste them with no spaces.
$smtpLines = @(
    "AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com",
    "AIRFLOW__SMTP__SMTP_PORT=587",
    "AIRFLOW__SMTP__SMTP_STARTTLS=True",
    "AIRFLOW__SMTP__SMTP_SSL=False",
    "AIRFLOW__SMTP__SMTP_MAIL_FROM=",
    "NOTIFY_EMAIL="
)
foreach ($line in $smtpLines) {
    $key = ($line -split '=', 2)[0]
    if (-not ($envLines -match "^$key=")) { $envLines += $line }
}
if (-not ($envLines -match '^AIRFLOW__SMTP__SMTP_MAIL_FROM=.') -or -not ($envLines -match '^NOTIFY_EMAIL=.')) {
    Write-Host "SMTP not set in .env: put your Gmail in SMTP_MAIL_FROM and the recipient in NOTIFY_EMAIL. The login goes in the smtp_default connection (see README)." -ForegroundColor Yellow
}
$envLines | Set-Content ".env" -Encoding ascii

# Lock the .env file to your Windows user only.
icacls .env /inheritance:r /grant:r "${env:USERNAME}:F" | Out-Null

# 5. The DAGs already come in dags\ in this kit.
if (-not (Test-Path "dags\capacity_daily_mini.py")) {
    Write-Host "Missing dags\capacity_daily_mini.py - copy the file from the kit to dags\." -ForegroundColor Yellow
} else {
    Write-Host "DAG ready: dags\capacity_daily_mini.py"
}
if (Test-Path "dags\etl_simple.py") {
    Write-Host "DAG ready: dags\etl_simple.py"
}
if (Test-Path "dags\etl_tableau_daily.py") {
    Write-Host "DAG ready: dags\etl_tableau_daily.py"
}
if (Test-Path "dags\etl_sql_cleaning.py") {
    Write-Host "DAG ready: dags\etl_sql_cleaning.py"
}

Write-Host ""
Write-Host "Done. Now run:"
Write-Host "  docker compose up airflow-init"
Write-Host "  docker compose up -d"
Write-Host "And open http://localhost:8080 (airflow / airflow)"
