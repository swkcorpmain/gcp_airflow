"""Smoke test: local Airflow to BigQuery. Only creates/replaces db_sandbox.sophia_smoke_test (3 rows)."""
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.sdk import dag

PROJECT = "sandbox-519508"
LOCATION = "asia-southeast2"
TABLE = f"{PROJECT}.db_sandbox.sophia_smoke_test"


@dag(schedule=None, catchup=False, tags=["sophia", "smoke-test", "bigquery"])
def sophia_bigquery_smoke_test():
    create = BigQueryInsertJobOperator(
        task_id="create_table",
        project_id=PROJECT,
        location=LOCATION,
        configuration={
            "query": {
                # CREATE ... AS SELECT, because BigQuery sandbox mode has no DML.
                "query": f"""
                    CREATE OR REPLACE TABLE `{TABLE}` AS
                    SELECT id, CURRENT_TIMESTAMP() AS loaded_at
                    FROM UNNEST([1, 2, 3]) AS id
                """,
                "useLegacySql": False,
            }
        },
    )
    check = BigQueryCheckOperator(
        task_id="check_rows",
        sql=f"SELECT COUNT(*) = 3 AND SUM(id) = 6 FROM `{TABLE}`",
        use_legacy_sql=False,
        location=LOCATION,
    )
    create >> check


sophia_bigquery_smoke_test()
