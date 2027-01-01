"""Dev only: logs the Bronze tables as done every morning, standing in for the real Bronze process.

The DAG exists only when SOPHIA_SIMULATE_LOG=true, so it can never fake a log in Composer by accident.
"""
from datetime import timedelta

from airflow.sdk import DAG, CronTriggerTimetable, Param, get_current_context, task

from sophia import settings
from sophia.control import bronze_tables, build_jobs
from sophia.runtime import get_bussdate, open_bigquery, write_done_log


@task
def log_bronze():
    client = open_bigquery()
    rows = [dict(row) for row in client.query(f"SELECT * FROM `{settings.CONTROL_TABLE}`").result()]
    jobs, _ = build_jobs(rows)  # the generator already reports rejected jobs
    tables = bronze_tables(jobs)
    if not tables:
        raise ValueError("no Bronze table (br_*) among the dependencies in the control table")
    context = get_current_context()
    write_done_log(client, tables, get_bussdate(context["dag_run"], context["params"]))


if settings.SIMULATE_LOG:
    with DAG(
        dag_id="SOPHIA_DEV_BRONZE_LOG",
        # Before the first job at 06:00 WIB. No start_date, for the same reason as in build_dag.
        schedule=CronTriggerTimetable(
            "30 5 * * *", timezone=settings.TIMEZONE, run_immediately=timedelta(minutes=10)
        ),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=False,
        tags=["sophia", "dev"],
        params={"bussdate": Param(
            None, type=["null", "string"], format="date",
            description="Report date. Empty: the day before the run (H-1).",
        )},
        default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    ) as dag:
        log_bronze()
