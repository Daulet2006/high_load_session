#!/bin/sh
# Starts a hot standby: base backup once, then streams WAL from the primary.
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
    # Name the stream for synchronous_standby_names
    sed -i "s/^primary_conninfo = '/primary_conninfo = 'application_name=replica_1 /" "$PGDATA/postgresql.auto.conf"
    chmod 0700 "$PGDATA"
fi
exec postgres -c hot_standby=on -c hot_standby_feedback=on
