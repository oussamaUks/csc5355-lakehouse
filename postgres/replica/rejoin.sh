#!/bin/bash
# Turns a FAILED former primary into a replica of the new primary, without re-copying the database.
# Runs in a one-off container that mounts the old primary's data volume (the old primary must be stopped).
#  1. pg_rewind: finds where the two timelines diverged and copies back only the changed blocks
#     from the new primary -> writes the old primary made after the divergence (never replicated) are discarded
#  2. standby.signal + primary_conninfo -> the node starts as a hot standby of the new primary
set -euo pipefail
: "${NEW_PRIMARY:?}" "${SLOT_NAME:?}" "${ADMIN_PASSWORD:?}" "${REPLICATION_PASSWORD:?}" "${POSTGRES_DB:?}"
PGDATA=/var/lib/postgresql/data

echo "[rejoin] old primary BEFORE rewind:"
gosu postgres pg_controldata "$PGDATA" | grep -E "Database cluster state|Latest checkpoint's TimeLineID"

# the old postmaster was killed: its lock file is stale (and would point at PID 1 in this container)
rm -f "$PGDATA/postmaster.pid"
# pg_rewind's single-user crash recovery ignores -c flags: a node that holds a logical
# (failover) slot such as debezium_slot refuses to start unless wal_level=logical is persisted
grep -q "^wal_level" "$PGDATA/postgresql.auto.conf" || echo "wal_level = 'logical'" >> "$PGDATA/postgresql.auto.conf"

echo "[rejoin] pg_rewind against the new primary $NEW_PRIMARY ..."
PGPASSWORD="$ADMIN_PASSWORD" gosu postgres pg_rewind \
    --target-pgdata="$PGDATA" \
    --source-server="host=$NEW_PRIMARY port=5432 user=postgres dbname=postgres" \
    --progress

gosu postgres touch "$PGDATA/standby.signal"
cat >> "$PGDATA/postgresql.auto.conf" <<CONF
# --- added by rejoin.sh: follow the new primary ---
primary_conninfo = 'host=$NEW_PRIMARY port=5432 user=replicator password=$REPLICATION_PASSWORD dbname=$POSTGRES_DB application_name=$SLOT_NAME'
primary_slot_name = '$SLOT_NAME'
CONF
chown postgres:postgres "$PGDATA/postgresql.auto.conf"

# pg_rewind copied postgresql.auto.conf from the new primary: synchronized_standby_slots names
# physical slots that exist only there, so a standby would reject it -> remove it
sed -i '/^synchronized_standby_slots/d' "$PGDATA/postgresql.auto.conf"
echo "[rejoin] old primary AFTER rewind (now configured as a standby of $NEW_PRIMARY):"
gosu postgres pg_controldata "$PGDATA" | grep -E "Database cluster state|Latest checkpoint's TimeLineID"
echo "[rejoin] done"
