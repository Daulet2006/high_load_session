#!/bin/sh
# Starts a PostgreSQL hot standby that streams WAL from the primary.
#   1. pg_basebackup copies the primary's data directory (only the first time);
#   2. -R writes standby.signal + primary_conninfo, so PostgreSQL starts in
#      recovery mode and keeps applying the WAL stream (physical replication);
#   3. hot_standby=on allows read-only queries while it replays.
set -e
PRIMARY_HOST="${PRIMARY_HOST:-order-db-primary}"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "waiting for primary $PRIMARY_HOST..."
    until pg_isready -h "$PRIMARY_HOST" -p 5432 -U app -d orders >/dev/null 2>&1; do sleep 1; done
    sleep 2
    rm -rf "${PGDATA:?}"/*
    echo "taking base backup..."
    PGPASSWORD=replicator pg_basebackup -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" \
        -X stream -R -S replica_1 -P
    # name the stream so the primary can list it in synchronous_standby_names
    sed -i "s/^primary_conninfo = '/primary_conninfo = 'application_name=replica_1 /" "$PGDATA/postgresql.auto.conf"
    chmod 0700 "$PGDATA"
fi
exec postgres -c hot_standby=on -c hot_standby_feedback=on
