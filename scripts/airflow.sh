#!/usr/bin/env bash
# Runs the local Airflow (WSL) against this project's dags/ folder.
# Usage: scripts/airflow.sh standalone | dags test <dag_id> | dags list-import-errors
#        scripts/airflow.sh stop-db
set -euo pipefail

project="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
base="$HOME/sophia-airflow"

if [ "${1:-}" = stop-db ]; then
  exec "$base/pgbin/pg_ctl" -D "$base/pgdata" -m fast -w stop
fi

# PostgreSQL, because SQLite file locking fails on WSL 1. Unix socket only, no TCP port.
"$base/pgbin/pg_ctl" -D "$base/pgdata" status >/dev/null 2>&1 ||
  "$base/pgbin/pg_ctl" -D "$base/pgdata" -l "$base/pg.log" -w start >/dev/null

export PATH="$base/.venv/bin:$PATH"
export AIRFLOW_HOME="$base/home"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://$USER@/airflow?host=$base/pgsock"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_ASYNC="postgresql+asyncpg://$USER@/airflow?host=$base/pgsock"
export AIRFLOW__CORE__DAGS_FOLDER="$project/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
# Dev project; credentials come from `gcloud auth application-default login`, not from this repo.
export GOOGLE_CLOUD_PROJECT="${GOOGLE_CLOUD_PROJECT:-sandbox-519508}"
export AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT="{\"conn_type\": \"google_cloud_platform\", \"extra\": {\"project\": \"$GOOGLE_CLOUD_PROJECT\"}}"
# Dev: the DAGs log finished tables themselves, and recheck dependencies quickly.
export SOPHIA_SIMULATE_LOG=true
export SOPHIA_POKE_SECONDS=30
export SOPHIA_EXPORT_ALLOWED=gs://dist_data/
export SOPHIA_EMAIL_DOMAINS=gmail.com
# Nothing is sent from the laptop, unless this is set to empty: SOPHIA_EMAIL_PREVIEW_DIR= bash scripts/airflow.sh standalone
export SOPHIA_EMAIL_PREVIEW_DIR="${SOPHIA_EMAIL_PREVIEW_DIR-$project/email_preview}"
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=30  # find newly generated files quickly
# Local only, and sized for a laptop with little free memory.
export AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT=120  # loading a DAG can pass the default 30s when memory is full
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__WORKERS=1
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1

exec airflow "$@"
