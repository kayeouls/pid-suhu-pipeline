#!/bin/sh
# Dijalankan oleh service "db-setup" SETIAP kali `docker compose up`.
# Aman dijalankan berulang (idempotent), jadi tetap jalan walau database sudah ada dari run sebelumnya:
#   1) database "airflow" untuk metadata Airflow
#   2) user READ-ONLY "report_reader" untuk Report API & Grafana
#      (tidak bisa ubah data, tidak bisa membaca schema raw)
set -e
export PGPASSWORD="$POSTGRES_PASSWORD"
PSQL="psql -v ON_ERROR_STOP=1 -h postgres -U $POSTGRES_USER -d $POSTGRES_DB"

if ! $PSQL -tAc "SELECT 1 FROM pg_database WHERE datname='airflow'" | grep -q 1; then
  $PSQL -c "CREATE DATABASE airflow"
  echo "[db-setup] database airflow dibuat"
fi

$PSQL <<EOSQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'report_reader') THEN
    CREATE ROLE report_reader LOGIN;
  END IF;
END
\$\$;
ALTER ROLE report_reader WITH LOGIN PASSWORD '${REPORT_DB_PASSWORD}';
ALTER ROLE report_reader SET default_transaction_read_only = on;
ALTER ROLE report_reader SET statement_timeout = '10s';
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO report_reader;
GRANT USAGE ON SCHEMA master, processed, ops TO report_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA master, processed, ops TO report_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA master, processed, ops GRANT SELECT ON TABLES TO report_reader;
REVOKE ALL ON SCHEMA raw FROM report_reader;
EOSQL

echo "[db-setup] selesai"
