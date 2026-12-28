#!/bin/bash
set -e
airflow db migrate
airflow users create -u admin -p "$AIRFLOW_ADMIN_PASSWORD" -r Admin -f Sentinel -l Lake -e admin@example.invalid 2>/dev/null || true
airflow scheduler &
exec airflow webserver --port 8080
