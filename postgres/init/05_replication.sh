#!/bin/bash
# Runs once on first start of the PRIMARY (docker-entrypoint-initdb.d).
# 1) allow the replicator role to open physical replication connections
# 2) create one physical replication slot per replica, so the primary keeps
#    the WAL a replica still needs even if it is down for a while.
set -e
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-SQL
    SELECT pg_create_physical_replication_slot('replica1_slot');
    SELECT pg_create_physical_replication_slot('replica2_slot');
SQL
