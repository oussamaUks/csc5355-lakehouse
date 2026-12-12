# Airflow 3 (standalone: API server + scheduler + DAG processor + triggerer in one container)
# + the Docker SDK, used by the DAGs to run steps inside the existing Spark / dbt / Trino containers
# through a restricted Docker API proxy (see docker-proxy in docker-compose.yml).
ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12
ARG AIRFLOW_VERSION
# pin apache-airflow itself so pip cannot up/downgrade it while adding the Docker SDK
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" docker \
 && mkdir -p /opt/airflow/state
