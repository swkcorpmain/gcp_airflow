"""The DAG every generated file builds: per tag, wait for its dependencies, then run it in Dataform."""
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.dataform import DataformHook
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.sdk import DAG, CronTriggerTimetable, Param, TaskGroup, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from sophia import settings
from sophia.notification import (
    MAX_ROWS,
    parse_recipients,
    render_body,
    render_subject,
    render_table,
)

DATAFORM = {
    "project_id": settings.PROJECT,
    "region": settings.LOCATION,
    "repository_id": settings.DATAFORM_REPOSITORY,
}


def get_bussdate(dag_run, params):
    """Report date: the one typed at trigger time, else the day before the run's schedule (WIB).

    Uses the schedule, not the clock, so rerunning an old run keeps its date.
    """
    if params.get("bussdate"):
        return params["bussdate"]
    return (dag_run.run_after.astimezone(ZoneInfo(settings.TIMEZONE)).date() - timedelta(days=1)).isoformat()


def find_pending(depends_on, latest):
    """latest maps "dataset.table" to its newest process_desc. Returns what is not done yet, and why."""
    pending = {}
    for key in depends_on:
        desc = latest.get(key)
        if desc is None:
            pending[key] = "not logged yet"
        elif not desc.strip().lower().startswith("done"):
            pending[key] = desc
    return pending


def open_bigquery():
    return BigQueryHook(location=settings.LOCATION).get_client(
        project_id=settings.PROJECT, location=settings.LOCATION
    )


def _read_latest(depends_on, bussdate):
    from google.cloud import bigquery

    rows = open_bigquery().query(
        f"""
        SELECT CONCAT(dataset_name, '.', table_name) AS table_key, IFNULL(process_desc, '') AS process_desc
        FROM `{settings.LOG_TABLE}`
        WHERE bussdate = @bussdate AND CONCAT(dataset_name, '.', table_name) IN UNNEST(@keys)
        QUALIFY ROW_NUMBER() OVER (
          PARTITION BY dataset_name, table_name ORDER BY finished_at DESC, created_at DESC) = 1
        """,
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("bussdate", "DATE", bussdate),
            bigquery.ArrayQueryParameter("keys", "STRING", depends_on),
        ]),
    ).result()
    return {row.table_key: row.process_desc for row in rows}


@task.sensor(
    mode="reschedule",  # frees the worker between checks
    poke_interval=settings.POKE_SECONDS,
    timeout=settings.WAIT_TIMEOUT_SECONDS,
)
def wait_dependencies(depends_on):
    context = get_current_context()
    bussdate = get_bussdate(context["dag_run"], context["params"])
    pending = find_pending(depends_on, _read_latest(depends_on, bussdate))
    for key, reason in pending.items():
        print(f"bussdate {bussdate}: waiting for {key} ({reason})")
    return not pending


def write_done_log(client, tables, bussdate):
    """Dev only: log "dataset.table" names as done. Uses a load job, which sandbox mode allows."""
    from google.cloud import bigquery

    now = datetime.now(ZoneInfo(settings.TIMEZONE)).replace(tzinfo=None).isoformat(timespec="seconds")
    rows = []
    for key in tables:
        dataset, table = key.split(".", 1)
        rows.append({
            "id": str(uuid.uuid4()),
            "dataset_name": dataset,
            "table_name": table,
            "bussdate": bussdate,
            "process_desc": "Done Process simulated by SOPHIA",
            "created_at": now,
            "finished_at": now,
        })
    client.load_table_from_json(
        rows,
        settings.LOG_TABLE,
        job_config=bigquery.LoadJobConfig(
            schema=client.get_table(settings.LOG_TABLE).schema, write_disposition="WRITE_APPEND"
        ),
    ).result()
    print(f"bussdate {bussdate}: logged {tables}")


@task
def simulate_log(invocation):
    """Dev only, see settings.SIMULATE_LOG."""
    context = get_current_context()
    actions = DataformHook().query_workflow_invocation_actions(
        **DATAFORM, workflow_invocation_id=invocation["name"].split("/")[-1]
    )
    tables = [f"{action.target.schema}.{action.target.name}" for action in actions]
    write_done_log(open_bigquery(), tables, get_bussdate(context["dag_run"], context["params"]))


def run_summary(client, query, bussdate):
    """Run a PIC's query. It may only read, and a runaway scan is refused instead of billed."""
    from google.cloud import bigquery

    options = {
        "query_parameters": [bigquery.ScalarQueryParameter("bussdate", "DATE", bussdate)],
        "maximum_bytes_billed": 10 * 1024**3,
    }
    kind = client.query(query, job_config=bigquery.QueryJobConfig(dry_run=True, **options)).statement_type
    if kind != "SELECT":
        raise ValueError(f"email_query must be one SELECT, got {kind}")
    result = client.query(query, job_config=bigquery.QueryJobConfig(**options)).result(max_results=MAX_ROWS + 1)
    return [field.name for field in result.schema], [list(row.values()) for row in result]


def _read_email(job, tag):
    """The email columns of one control table row, or None when the row is gone."""
    from google.cloud import bigquery

    rows = open_bigquery().query(
        "SELECT email_to, email_subject, email_query, email_disclaimer_top, email_disclaimer_bottom"
        f" FROM `{settings.CONTROL_TABLE}` WHERE job = @job AND tag = @tag AND is_on_prod",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("job", "STRING", job),
            bigquery.ScalarQueryParameter("tag", "STRING", tag),
        ]),
    ).result()
    return next((dict(row) for row in rows), None)


@task
def send_email(job, tag):
    # Read at run time, so the PIC's changes need no generator run.
    email = _read_email(job, tag)
    if not email or not (email["email_to"] or "").strip():
        raise AirflowSkipException(f"email_to is empty for {tag}, no email")
    context = get_current_context()
    bussdate = get_bussdate(context["dag_run"], context["params"])
    recipients = parse_recipients(email["email_to"])
    subject = render_subject(email["email_subject"], job, tag, bussdate)
    summary = ""
    if (email["email_query"] or "").strip():
        summary = render_table(*run_summary(open_bigquery(), email["email_query"], bussdate))
    finished_at = datetime.now(ZoneInfo(settings.TIMEZONE)).strftime("%Y-%m-%d %H:%M")
    body = render_body(job, tag, bussdate, finished_at, summary,
                       email["email_disclaimer_top"], email["email_disclaimer_bottom"])

    if settings.EMAIL_PREVIEW_DIR:
        folder = Path(settings.EMAIL_PREVIEW_DIR)
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{job}_{tag}_{bussdate}.html"
        path.write_text(body, encoding="utf-8")
        print(f"PREVIEW, not sent: {subject!r} to {len(recipients)} recipients, see {path}")
        return
    from airflow.providers.smtp.hooks.smtp import SmtpHook

    with SmtpHook() as smtp:  # server, login and sender come from the smtp_default connection
        smtp.send_email_smtp(to=recipients, subject=subject, html_content=body)
    print(f"sent {subject!r} to {len(recipients)} recipients")


def build_dag(job):
    with DAG(
        dag_id=job["job"],
        # No start_date: with one, a new DAG at once runs its last missed schedule, so generating
        # hundreds of jobs would start them all together. The 10 minutes only cover a first
        # schedule that passes while Airflow is still loading the file.
        schedule=CronTriggerTimetable(
            job["cron"], timezone=settings.TIMEZONE, run_immediately=timedelta(minutes=10)
        ),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=False,  # is_on_prod already says it should run
        tags=job["labels"],
        params={"bussdate": Param(
            None, type=["null", "string"], format="date",
            description="Report date. Empty: the day before the run (H-1).",
        )},
        default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
        user_defined_macros={"get_bussdate": get_bussdate},
    ) as dag:
        for step in job["steps"]:
            tag = step["tag"]
            # One group per tag, so the UI can expand and collapse each Dataform run.
            with TaskGroup(group_id=tag):
                # Compile after waiting, so a long wait does not run outdated code.
                compiled = DataformCreateCompilationResultOperator(
                    task_id="compile",
                    compilation_result={
                        "git_commitish": settings.DATAFORM_BRANCH,
                        "code_compilation_config": {
                            "vars": {"bussdate": "{{ get_bussdate(dag_run, params) }}"}
                        },
                    },
                    **DATAFORM,
                )
                run = DataformCreateWorkflowInvocationOperator(
                    task_id="run",
                    workflow_invocation={
                        "compilation_result": f"{{{{ ti.xcom_pull(task_ids='{tag}.compile')['name'] }}}}",
                        "invocation_config": {"included_tags": [tag]},
                    },
                    **DATAFORM,
                )
                compiled >> run >> send_email.override(task_id="email")(job["job"], tag)
                if step["depends_on"]:
                    wait_dependencies.override(task_id="wait")(step["depends_on"]) >> compiled
                if settings.SIMULATE_LOG:
                    simulate_log.override(task_id="log")(run.output)
    return dag
