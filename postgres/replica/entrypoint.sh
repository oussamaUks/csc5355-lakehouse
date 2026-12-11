#!/bin/bash
# Entrypoint for a STREAMING REPLICA (hot standby).
# First start: clone the primary with pg_basebackup, then run as a read-only standby.
# Later starts: just start postgres (it resumes streaming from where it stopped).
set -euo pipefail

: "${PRIMARY_HOST:?}" "${SLOT_NAME:?}" "${REPLICATION_PASSWORD:?}" "${POSTGRES_DB:?}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "[replica] waiting for primary $PRIMARY_HOST ..."
    until gosu postgres pg_isready -h "$PRIMARY_HOST" -p 5432 -q; do sleep 2; done

    echo "[replica] cloning primary with pg_basebackup (slot $SLOT_NAME)"
    PGPASSWORD="$REPLICATION_PASSWORD" gosu postgres pg_basebackup \
        -h "$PRIMARY_HOST" -p 5432 -U replicator \
        -D "$PGDATA" -X stream -S "$SLOT_NAME" -R -P

    # -R already wrote standby.signal + primary_conninfo; we override primary_conninfo
    # to add dbname (needed by PG17 slot synchronisation) and application_name
    # (shows up in pg_stat_replication on the primary).
    cat >> "$PGDATA/postgresql.auto.conf" <<CONF
primary_conninfo = 'host=$PRIMARY_HOST port=5432 user=replicator password=$REPLICATION_PASSWORD dbname=$POSTGRES_DB application_name=$SLOT_NAME'
primary_slot_name = '$SLOT_NAME'
CONF
    chown postgres:postgres "$PGDATA/postgresql.auto.conf"
fi

echo "[replica] starting hot standby"
# Any extra "-c key=value" flags from docker-compose `command:` are passed through.
exec gosu postgres postgres "$@"
