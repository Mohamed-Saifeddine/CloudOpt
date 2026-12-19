#!/usr/bin/env bash
# Create one role and one database per service. Runs once, on an empty volume.
set -euo pipefail

create_db() {
  local name="$1" password="$2"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${name}') THEN
    CREATE ROLE ${name} LOGIN PASSWORD '${password}';
  ELSE
    ALTER ROLE ${name} WITH LOGIN PASSWORD '${password}';
  END IF;
END
\$\$;
SELECT 'CREATE DATABASE ${name} OWNER ${name}'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${name}')\gexec
SQL
}

create_db airflow  "${AIRFLOW_DB_PASSWORD}"
create_db mlflow   "${MLFLOW_DB_PASSWORD}"
create_db superset "${SUPERSET_DB_PASSWORD}"
create_db cloudopt "${CLOUDOPT_DB_PASSWORD}"

# Debezium (phase 6) reads the cloudopt database through logical replication.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -c "ALTER ROLE cloudopt WITH REPLICATION;"
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname cloudopt \
  -c "CREATE SCHEMA IF NOT EXISTS live AUTHORIZATION cloudopt;"
