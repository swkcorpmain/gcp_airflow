"""SOPHIA_DAG_GENERATOR: reads the control table and writes one DAG file per job."""
from datetime import datetime

from airflow.sdk import DAG, CronTriggerTimetable, ObjectStoragePath, Param, get_current_context, task

from sophia import settings
from sophia.control import GENERATOR_DAG_ID, build_jobs, sync_files


@task
def generate():
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    client = BigQueryHook(location=settings.LOCATION).get_client(
        project_id=settings.PROJECT, location=settings.LOCATION
    )
    rows = [dict(row) for row in client.query(f"SELECT * FROM `{settings.CONTROL_TABLE}`").result()]
    jobs, errors = build_jobs(rows)

    dry_run = get_current_context()["params"]["dry_run"]
    changes = sync_files(jobs, errors, ObjectStoragePath(settings.OUTPUT_DIR), dry_run)
    print(f"{'DRY RUN, nothing written' if dry_run else 'written'}: {len(jobs)} jobs from {len(rows)} rows")
    for action, names in changes.items():
        print(f"{action}: {names}")
    if errors:
        # The good jobs are already written. Failing here is what makes the bad ones visible.
        raise ValueError("rejected jobs: " + "; ".join(f"{n}: {e}" for n, e in sorted(errors.items())))
    return changes


with DAG(
    dag_id=GENERATOR_DAG_ID,
    schedule=CronTriggerTimetable("0 19 * * *", timezone=settings.TIMEZONE),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["sophia", "generator"],
    params={"dry_run": Param(False, type="boolean", description="Only show what would change.")},
) as dag:
    generate()
