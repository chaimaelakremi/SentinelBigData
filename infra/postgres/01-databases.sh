#!/bin/bash
# Un seul serveur PostgreSQL, trois bases : référentiels, metastore Hive, Airflow.
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE USER hive WITH PASSWORD '${HIVE_DB_PASSWORD}';
CREATE DATABASE metastore OWNER hive;
CREATE DATABASE airflow OWNER "${POSTGRES_USER}";
SQL
