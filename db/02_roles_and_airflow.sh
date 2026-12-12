#!/bin/bash
# Dijalankan otomatis oleh Postgres saat database pertama kali dibuat.
# 1) Role READ-ONLY "report_reader" untuk Report API & Grafana (tidak bisa ubah data, tidak bisa baca schema raw)
# 2) Database terpisah "airflow" untuk metadata Airflow
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
CREATE ROLE report_reader LOGIN PASSWORD '${REPORT_DB_PASSWORD:-readerpass}';
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO report_reader;
GRANT USAGE ON SCHEMA master, processed, ops TO report_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA master, processed, ops TO report_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA master, processed, ops GRANT SELECT ON TABLES TO report_reader;
REVOKE ALL ON SCHEMA raw FROM report_reader;
ALTER ROLE report_reader SET default_transaction_read_only = on;
ALTER ROLE report_reader SET statement_timeout = '10s';
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -c "CREATE DATABASE airflow;"
