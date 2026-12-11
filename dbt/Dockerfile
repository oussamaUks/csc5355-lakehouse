# dbt Core + the Trino adapter. The project folder ./dbt is mounted at /usr/app at run time.
FROM python:3.12-slim
ARG DBT_TRINO_VERSION=1.10.3
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir "dbt-trino==${DBT_TRINO_VERSION}" \
 && dbt --version
WORKDIR /usr/app
ENV DBT_PROFILES_DIR=/usr/app
ENTRYPOINT ["dbt"]
CMD ["--help"]
