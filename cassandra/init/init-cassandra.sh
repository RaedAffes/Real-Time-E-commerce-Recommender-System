#!/bin/bash
set -euo pipefail

CASSANDRA_HOST="${CASSANDRA_HOST:-cassandra}"
CASSANDRA_PORT="${CASSANDRA_PORT:-9042}"

echo "[cassandra-init] Waiting for Cassandra at ${CASSANDRA_HOST}:${CASSANDRA_PORT}..."
until cqlsh "$CASSANDRA_HOST" "$CASSANDRA_PORT" -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do
  sleep 5
done

echo "[cassandra-init] Applying CQL schema..."
cqlsh "$CASSANDRA_HOST" "$CASSANDRA_PORT" -f /init/001_keyspace_tables.cql

echo "[cassandra-init] Verifying tables..."
cqlsh "$CASSANDRA_HOST" "$CASSANDRA_PORT" -e "USE ecommerce; DESCRIBE TABLES;"
echo "[cassandra-init] Done."
