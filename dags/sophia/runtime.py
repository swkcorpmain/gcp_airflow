"""The DAG every generated file builds: per tag, wait for its dependencies, then run it in Dataform."""
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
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
from sophia.export import check_allowed, gcs_target, render_file_name, vm_target, write_csv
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


def run_select(client, column, query, bussdate, max_gb):
    """Start a PIC's query from a control table column. It may only read, and a runaway scan is refused."""
    from google.cloud import bigquery

    options = {
        "query_parameters": [bigquery.ScalarQueryParameter("bussdate", "DATE", bussdate)],
        "maximum_bytes_billed": max_gb * 1024**3,
    }
    kind = client.query(query, job_config=bigquery.QueryJobConfig(dry_run=True, **options)).statement_type
    if kind != "SELECT":
        raise ValueError(f"{column} must be one SELECT, got {kind}")
    return client.query(query, job_config=bigquery.QueryJobConfig(**options))


def run_summary(client, query, bussdate):
    result = run_select(client, "email_query", query, bussdate, max_gb=10).result(max_results=MAX_ROWS + 1)
    return [field.name for field in result.schema], [list(row.values()) for row in result]


def _read_options(job, tag, prefix):
    """The control table columns starting with prefix, for one tag. Blank text becomes None.

    Read at run time, so the PIC's changes need no generator run.
    """
    from google.cloud import bigquery

    rows = open_bigquery().query(
        f"SELECT * FROM `{settings.CONTROL_TABLE}` WHERE job = @job AND tag = @tag AND is_on_prod",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("job", "STRING", job),
            bigquery.ScalarQueryParameter("tag", "STRING", tag),
        ]),
    ).result()
    row = next((dict(row) for row in rows), {})
    return {key: (value or "").strip() or None for key, value in row.items() if key.startswith(prefix)}


def upload_gcs(path, bucket, name):
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    # Sent in parts, so a slow connection does not hit the time limit of one request.
    GCSHook().upload(bucket, name, filename=path, mime_type="text/csv", chunk_size=32 * 1024**2)
    print(f"exported to gs://{bucket}/{name}")


def upload_sftp(path, target):
    from airflow.providers.sftp.hooks.sftp import SFTPHook

    hook = SFTPHook(ssh_conn_id="sftp_default")
    if hook.no_host_key_check:  # Airflow's default: would hand the login and the data to a fake server
        raise ValueError("connection sftp_default needs no_host_key_check false and the VM's host_key")
    with hook.get_managed_conn() as sftp:
        # Renamed when complete, so a reader never picks up half a file.
        sftp.put(path, f"{target}.part")
        sftp.posix_rename(f"{target}.part", target)
    print(f"exported to VM {target}")


@task
def export_data(job, tag):
    options = _read_options(job, tag, "export_")
    gcs_path, vm_path = options.get("export_gcs_path"), options.get("export_vm_path")
    if not options.get("export_query") or not (gcs_path or vm_path):
        raise AirflowSkipException(f"{tag} needs export_query and at least one export path, no export")
    context = get_current_context()
    bussdate = get_bussdate(context["dag_run"], context["params"])
    # Both targets are checked before anything is queried or sent.
    name = render_file_name(options["export_file_name"], job, tag, bussdate)
    gcs = gcs_target(gcs_path, name) if gcs_path else None
    vm = vm_target(vm_path, name) if vm_path else None
    for target in filter(None, (gcs and "gs://" + "/".join(gcs), vm)):
        check_allowed(target, settings.EXPORT_ALLOWED)

    with TemporaryDirectory() as folder:
        path = str(Path(folder) / name)
        result = run_select(
            open_bigquery(), "export_query", options["export_query"], bussdate, max_gb=100
        ).result(page_size=20_000)
        print(f"{name}: {write_csv(path, result.schema, result)} rows, {Path(path).stat().st_size} bytes")
        if gcs:
            upload_gcs(path, *gcs)
        if vm:
            upload_sftp(path, vm)


@task
def send_email(job, tag):
    email = _read_options(job, tag, "email_")
    if not email.get("email_to"):
        raise AirflowSkipException(f"email_to is empty for {tag}, no email")
    context = get_current_context()
    bussdate = get_bussdate(context["dag_run"], context["params"])
    recipients = parse_recipients(email["email_to"], settings.EMAIL_DOMAINS)
    subject = render_subject(email["email_subject"], job, tag, bussdate)
    summary = ""
    if email["email_query"]:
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
        dag_id=settings.DAG_PREFIX + job["job"],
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
                exported = export_data.override(task_id="export")(job["job"], tag)
                # The email goes out once the files are there. A skipped export does not stop it.
                email = send_email.override(task_id="email", trigger_rule="none_failed")(job["job"], tag)
                compiled >> run >> exported >> email
                if step["depends_on"]:
                    wait_dependencies.override(task_id="wait")(step["depends_on"]) >> compiled
                if settings.SIMULATE_LOG:
                    simulate_log.override(task_id="log")(run.output)
    return dag
