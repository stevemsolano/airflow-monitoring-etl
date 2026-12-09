# Airflow image with the Tableau Hyper API, so the DAG can build .hyper files.
# The official image does not include tableauhyperapi, so we add it here.
# Build it from the airflow-lab folder:
#     docker build -t airflow-tableau:3.3.2 .
# Then tell Compose to use it by adding this line to the .env file:
#     AIRFLOW_IMAGE_NAME=airflow-tableau:3.3.2
# And restart: docker compose up -d
FROM apache/airflow:3.3.2
RUN pip install --no-cache-dir tableauhyperapi
