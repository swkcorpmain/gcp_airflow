"""Environment settings: a SOPHIA_* environment variable, else config.env, else the dev sandbox default.

deploy/deploy.py writes config.env next to this file, because changing variables updates all of Composer.
"""
import os
from pathlib import Path


def read_config(path):
    """Read KEY=VALUE lines, skipping blanks and # comments."""
    lines = (line.strip() for line in path.read_text(encoding="utf-8").splitlines())
    pairs = (line.partition("=") for line in lines if line and not line.startswith("#"))
    return {key.strip(): value.strip() for key, _, value in pairs}


_FILE = Path(__file__).with_name("config.env")
_CONFIG = read_config(_FILE) if _FILE.exists() else {}


def _env(name, default):
    return os.environ.get(f"SOPHIA_{name}", _CONFIG.get(f"SOPHIA_{name}", default))


def _list(name):
    return [item.strip() for item in _env(name, "").split(",") if item.strip()]


TIMEZONE = "Asia/Jakarta"
PROJECT = _env("PROJECT", "sandbox-519508")
LOCATION = _env("LOCATION", "asia-southeast2")
CONTROL_TABLE = _env("CONTROL_TABLE", f"{PROJECT}.db_sandbox.sophia_dataform_tag_control")
LOG_TABLE = _env("LOG_TABLE", f"{PROJECT}.db_sandbox.sophia_log_migration_process")

# Set by the administrator, not in the control table: whoever edits that table must not be able to
# send data anywhere else. Empty: nothing may be exported or mailed.
EXPORT_ALLOWED = _list("EXPORT_ALLOWED")  # gs://bucket/folder/ and /vm/folder/
EMAIL_DOMAINS = _list("EMAIL_DOMAINS")
# Put before every DAG name, so a job can never replace another team's DAG.
DAG_PREFIX = _env("DAG_PREFIX", "")

# Dev only: write each email to this folder as HTML instead of sending it.
EMAIL_PREVIEW_DIR = _env("EMAIL_PREVIEW_DIR", "")

DATAFORM_REPOSITORY = _env("DATAFORM_REPOSITORY", "sophia-dataform")
DATAFORM_BRANCH = _env("DATAFORM_BRANCH", "main")

# Composer syncs dags/ one way, from the bucket, so there this must be gs://<bucket>/dags/generated.
OUTPUT_DIR = _env("OUTPUT_DIR", (Path(__file__).resolve().parent.parent / "generated").as_uri())

POKE_SECONDS = int(_env("POKE_SECONDS", "300"))
WAIT_TIMEOUT_SECONDS = int(_env("WAIT_TIMEOUT_SECONDS", str(6 * 3600)))

# Dev only: log finished tables from the DAG, because BigQuery sandbox mode blocks Dataform's own INSERT.
SIMULATE_LOG = _env("SIMULATE_LOG", "false").lower() == "true"
