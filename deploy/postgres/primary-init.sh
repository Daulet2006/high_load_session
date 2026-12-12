#!/bin/sh
# Runs once, when the primary's data directory is initialised.
# Creates the replication user and a physical replication slot: the slot makes
# the primary keep WAL until the replica has received it, so a replica that
# was down for a while can catch up instead of needing a new base backup.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator';
    SELECT pg_create_physical_replication_slot('replica_1');
EOSQL
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
