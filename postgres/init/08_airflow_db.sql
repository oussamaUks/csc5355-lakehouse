-- =====================================================================
-- Metadata database of Airflow (DAG runs, task states, pools, connections).
-- Kept in the replicated PostgreSQL cluster: the orchestrator's state survives a
-- primary failover like everything else (multi-host connection string, read-write target).
-- On an EXISTING cluster this is run by scripts/airflow_init_db.ps1.
-- =====================================================================
SELECT 'CREATE ROLE airflow WITH LOGIN PASSWORD ''airflow_pw'''
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow')\gexec

SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow')\gexec
