"""Environment settings. Defaults are the dev sandbox; override with SOPHIA_* variables in Composer."""
import os
from pathlib import Path


def _env(name, default):
    return os.environ.get(f"SOPHIA_{name}", default)


TIMEZONE = "Asia/Jakarta"
PROJECT = _env("PROJECT", "sandbox-519508")
LOCATION = _env("LOCATION", "asia-southeast2")
CONTROL_TABLE = _env("CONTROL_TABLE", f"{PROJECT}.db_sandbox.dataform_tag_control")
LOG_TABLE = _env("LOG_TABLE", f"{PROJECT}.db_sandbox.log_migration_process")

DATAFORM_REPOSITORY = _env("DATAFORM_REPOSITORY", "sophia-dataform")
DATAFORM_BRANCH = _env("DATAFORM_BRANCH", "main")

# Composer syncs dags/ one way, from the bucket, so there this must be gs://<bucket>/dags/generated.
OUTPUT_DIR = _env("OUTPUT_DIR", (Path(__file__).resolve().parent.parent / "generated").as_uri())

POKE_SECONDS = int(_env("POKE_SECONDS", "300"))
WAIT_TIMEOUT_SECONDS = int(_env("WAIT_TIMEOUT_SECONDS", str(6 * 3600)))

# Dev only: log finished tables from the DAG, because BigQuery sandbox mode blocks Dataform's own INSERT.
SIMULATE_LOG = _env("SIMULATE_LOG", "false").lower() == "true"
