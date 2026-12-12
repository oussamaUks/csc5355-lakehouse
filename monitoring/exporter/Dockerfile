# lakehouse-exporter: one small Prometheus exporter for the pipeline-level metrics no off-the-shelf
# exporter gives (PostgreSQL roles + replication/slot lag, Kafka Connect status, Spark workers,
# Iceberg files/snapshots/freshness via Trino, Airflow DAG run results).
FROM python:3.12-slim
RUN pip install --no-cache-dir "psycopg2-binary>=2.9,<3"
COPY exporter.py /app/exporter.py
USER nobody
EXPOSE 9500
CMD ["python", "-u", "/app/exporter.py"]
