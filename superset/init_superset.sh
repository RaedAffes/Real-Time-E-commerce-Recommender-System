#!/bin/bash
set -euo pipefail

INIT_MARKER="/app/superset_home/.superset_initialized_v1"

if [ ! -f "$INIT_MARKER" ]; then
  echo "[superset] First-time DB upgrade & admin setup..."
  superset db upgrade

  superset fab create-admin \
    --username "${SUPERSET_ADMIN_USERNAME:-admin}" \
    --firstname "${SUPERSET_ADMIN_FIRSTNAME:-Admin}" \
    --lastname "${SUPERSET_ADMIN_LASTNAME:-User}" \
    --email "${SUPERSET_ADMIN_EMAIL:-admin@example.com}" \
    --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true

  superset init
  touch "$INIT_MARKER"
else
  echo "[superset] Already initialized, skipping DB upgrade/init for fast startup."
fi

echo "[superset] Starting server..."
superset run -h 0.0.0.0 -p 8088 --with-threads &
SERVER_PID=$!

echo "[superset] Bootstrapping Trino views, datasource, and datasets..."
python /app/bootstrap_trino_views.py || echo "[superset] Trino view bootstrap skipped/failed (can be configured manually)."
python /app/bootstrap_datasource.py || echo "[superset] Datasource bootstrap skipped/failed (can be configured manually)."
python /app/bootstrap_dashboard.py || echo "[superset] Dashboard/dataset bootstrap skipped/failed (can be configured manually)."

echo "[superset] Server running (pid=$SERVER_PID)"
wait "$SERVER_PID"
