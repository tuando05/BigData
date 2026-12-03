#!/usr/bin/env bash
# Khoi tao database rieng cho Airflow metadata tren PostgreSQL (idempotent).
set -euo pipefail

AIRFLOW_DB_NAME="${AIRFLOW_DB:-airflow}"

echo "[init_pg] Kiem tra database '${AIRFLOW_DB_NAME}' cho Airflow..."
EXISTS=$(psql -U "$POSTGRES_USER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='${AIRFLOW_DB_NAME}'")
if [ "$EXISTS" != "1" ]; then
    psql -U "$POSTGRES_USER" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${AIRFLOW_DB_NAME}\";"
    echo "[init_pg] Da tao database '${AIRFLOW_DB_NAME}'."
else
    echo "[init_pg] Database '${AIRFLOW_DB_NAME}' da ton tai, bo qua."
fi
