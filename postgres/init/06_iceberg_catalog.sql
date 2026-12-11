-- =====================================================================
-- Database for the Iceberg JDBC catalog (table names, schemas, snapshot pointers).
-- Stored in the replicated PostgreSQL cluster -> the catalog metadata is replicated too.
-- On an EXISTING cluster run it once with:
--   docker exec -i pg-primary psql -U postgres -f /docker-entrypoint-initdb.d/06_iceberg_catalog.sql
-- =====================================================================
SELECT 'CREATE ROLE iceberg WITH LOGIN PASSWORD ''iceberg_pw'''
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'iceberg')\gexec

SELECT 'CREATE DATABASE iceberg_catalog OWNER iceberg'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'iceberg_catalog')\gexec
