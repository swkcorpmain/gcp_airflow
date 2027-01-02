"""Checks and deploys SOPHIA to one GCP environment.

  python3 deploy/deploy.py check deploy/kantor.env    read only
  python3 deploy/deploy.py apply deploy/kantor.env    creates missing tables, uploads the DAGs

Needs only Python and a logged-in gcloud, so it also runs in Cloud Shell.
"""
import json
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

DAGS = Path(__file__).resolve().parent.parent / "dags"
sys.path.insert(0, str(DAGS))

from sophia.settings import read_config  # noqa: E402

REQUIRED = ["PROJECT", "LOCATION", "CONTROL_TABLE", "LOG_TABLE", "DATAFORM_REPOSITORY", "DATAFORM_BRANCH"]
OPTIONAL = ["COMPOSER", "DAG_PREFIX", "EMAIL_DOMAINS", "EXPORT_ALLOWED", "POKE_SECONDS", "WAIT_TIMEOUT_SECONDS"]

# Columns SOPHIA reads. An existing table may have more.
NEEDED = {
    "CONTROL_TABLE": {
        "table_level": "STRING", "job": "STRING", "cron_value": "STRING", "dataset_tag": "STRING",
        "tag": "STRING", "env": "STRING", "is_on_prod": "BOOLEAN", "table_dependencies": "STRING",
        "email_to": "STRING", "email_subject": "STRING", "email_query": "STRING",
        "email_disclaimer_top": "STRING", "email_disclaimer_bottom": "STRING",
        "export_query": "STRING", "export_file_name": "STRING",
        "export_gcs_path": "STRING", "export_vm_path": "STRING",
    },
    "LOG_TABLE": {
        "dataset_name": "STRING", "table_name": "STRING", "bussdate": "DATE", "process_desc": "STRING",
        "created_at": "DATETIME", "finished_at": "DATETIME",
    },
}
# Extra columns of the full layout, used only when a table has to be created.
EXTRA = {
    "CONTROL_TABLE": {"is_scd": "BOOLEAN"},
    "LOG_TABLE": {
        "id": "STRING", "row_count_bq": "INTEGER", "row_count_mssql": "INTEGER", "measure_type": "STRING",
        "measure_column": "STRING", "measure_value_bq": "INTEGER", "measure_value_mssql": "INTEGER",
        "measure_delta": "INTEGER",
    },
}

BIGQUERY = "https://bigquery.googleapis.com/bigquery/v2"
OK, WARN, FAIL, CREATE = "OK", "PERIKSA", "GAGAL", "AKAN DIBUAT"


class ApiError(Exception):
    def __init__(self, code, message):
        super().__init__(f"{code}: {message}")
        self.code = code


class Google:
    """Small REST client using the gcloud login."""

    def __init__(self, project):
        gcloud = shutil.which("gcloud") or str(Path.home() / "google-cloud-sdk/bin/gcloud")
        self.headers = {}
        for command, extra in (
            (["auth", "print-access-token"], {}),
            # These credentials belong to no project, so name the one that pays for the API quota.
            (["auth", "application-default", "print-access-token"], {"X-Goog-User-Project": project}),
        ):
            try:
                result = subprocess.run([gcloud, *command], capture_output=True, text=True)
            except FileNotFoundError:
                sys.exit("gcloud tidak ditemukan. Pasang Google Cloud CLI, atau pakai Cloud Shell.")
            if result.returncode == 0:
                self.headers = {"Authorization": f"Bearer {result.stdout.strip()}", **extra}
                return
        sys.exit("Belum login. Jalankan: gcloud auth login")

    def __call__(self, method, url, body=None, raw=None):
        data = raw if raw is not None else json.dumps(body).encode() if body is not None else None
        kind = "application/octet-stream" if raw is not None else "application/json"
        request = urllib.request.Request(
            url, data=data, method=method, headers={**self.headers, "Content-Type": kind}
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            text = error.read().decode(errors="replace")
            try:
                text = json.loads(text)["error"]["message"]
            except (ValueError, KeyError, TypeError):
                pass
            raise ApiError(error.code, text[:300]) from None
        except urllib.error.URLError as error:
            raise ApiError(0, f"tidak bisa menghubungi Google: {error.reason}") from None


def load(path):
    """Return the config without the SOPHIA_ prefix, or stop with every problem listed."""
    if not path.is_file():
        sys.exit(f"{path} tidak ada. Salin dulu dari deploy/kantor.env.example.")
    config = {key.removeprefix("SOPHIA_"): value for key, value in read_config(path).items()}
    problems = [f"SOPHIA_{key} belum diisi" for key in REQUIRED if not config.get(key)]
    problems += [f"SOPHIA_{key} tidak dikenal" for key in config if key not in REQUIRED + OPTIONAL]
    for key in NEEDED:
        if config.get(key) and not re.fullmatch(r"[^.\s`]+\.\w+\.[\w-]+", config[key]):
            problems.append(f"SOPHIA_{key} harus berformat project.dataset.tabel")
    if config.get("COMPOSER") and not re.fullmatch(
        r"projects/[^/\s]+/locations/[^/\s]+/environments/[^/\s]+", config["COMPOSER"]
    ):
        problems.append("SOPHIA_COMPOSER harus berformat projects/.../locations/.../environments/...")
    if problems:
        sys.exit(f"{path}:\n  " + "\n  ".join(problems))
    return config


def dataset_url(table):
    project, dataset, _ = table.split(".")
    return f"{BIGQUERY}/projects/{project}/datasets/{dataset}"


def check_table(config, key, call):
    table = config[key]
    try:
        location = call("GET", dataset_url(table))["location"]
    except ApiError as error:
        return FAIL, f"dataset untuk {table} tidak bisa dibaca ({error})"
    if location.lower() != config["LOCATION"].lower():
        return FAIL, f"dataset untuk {table} ada di {location}, bukan {config['LOCATION']}"
    try:
        found = call("GET", f"{dataset_url(table)}/tables/{table.split('.')[2]}")
    except ApiError as error:
        if error.code == 404:
            return CREATE, f"tabel {table} belum ada"
        return FAIL, f"tabel {table} tidak bisa dibaca ({error})"
    columns = {field["name"]: field["type"] for field in found.get("schema", {}).get("fields", [])}
    wrong = [
        f"{name} {columns.get(name, 'tidak ada')}, seharusnya {kind}"
        for name, kind in NEEDED[key].items()
        # Both types sort correctly, which is all the log times are used for.
        if columns.get(name) != kind and not (kind == "DATETIME" and columns.get(name) == "TIMESTAMP")
    ]
    if wrong:
        return FAIL, f"kolom {table} tidak cocok: " + "; ".join(wrong)
    return OK, f"tabel {table}, {found.get('numRows', '?')} baris"


def check_dataform(config, call):
    name = (f"projects/{config['PROJECT']}/locations/{config['LOCATION']}"
            f"/repositories/{config['DATAFORM_REPOSITORY']}")
    try:
        repository = call("GET", f"https://dataform.googleapis.com/v1/{name}")
    except ApiError as error:
        return FAIL, f"repository Dataform {config['DATAFORM_REPOSITORY']} tidak bisa dibaca ({error})"
    if not repository.get("serviceAccount"):
        return WARN, "repository Dataform belum punya service account default, run bisa ditolak"
    return OK, f"repository Dataform {config['DATAFORM_REPOSITORY']}"


def check_composer(config, call):
    """Return (status, message, DAG folder or None)."""
    if not config.get("COMPOSER"):
        return WARN, "SOPHIA_COMPOSER kosong, DAG tidak akan di-upload", None
    try:
        found = call("GET", f"https://composer.googleapis.com/v1/{config['COMPOSER']}")
    except ApiError as error:
        return FAIL, f"Composer tidak bisa dibaca ({error})", None
    image = found["config"].get("softwareConfig", {}).get("imageVersion", "")
    version = re.search(r"airflow-(\d+)\.(\d+)", image)
    folder = found["config"].get("dagGcsPrefix")
    if found.get("state") != "RUNNING" or not folder:
        return FAIL, f"Composer belum siap, status {found.get('state')}", None
    if not version or int(version[1]) < 3:
        return FAIL, f"Composer memakai {image or 'versi tidak dikenal'}, SOPHIA butuh Airflow 3", None
    if version[0] != "airflow-3.3":
        return WARN, f"Composer memakai {image}, SOPHIA baru dites di Airflow 3.3", folder
    return OK, f"Composer {image}", folder


def check(config, call):
    """Read only. Returns (results, tables to create, DAG folder or None)."""
    results = {key: check_table(config, key, call) for key in NEEDED}
    missing = [key for key, (status, _) in results.items() if status == CREATE]
    *composer, folder = check_composer(config, call)
    return [*results.values(), check_dataform(config, call), tuple(composer)], missing, folder


def create_table(config, key, call):
    """tables.insert fails when the table exists, so this can never overwrite data."""
    project, dataset, table = config[key].split(".")
    call("POST", f"{dataset_url(config[key])}/tables", {
        "tableReference": {"projectId": project, "datasetId": dataset, "tableId": table},
        "schema": {"fields": [
            {"name": name, "type": kind} for name, kind in {**NEEDED[key], **EXTRA[key]}.items()
        ]},
    })


def dag_files(config, folder):
    """Everything to upload, as {path in the DAG folder: bytes}. Dev and test DAGs stay out."""
    values = {key: value for key, value in config.items() if value and key != "COMPOSER"}
    values["OUTPUT_DIR"] = f"{folder}/sophia_generated"
    files = {"sophia/config.env": "".join(f"SOPHIA_{k}={v}\n" for k, v in values.items()).encode()}
    for path in [*sorted((DAGS / "sophia").glob("*.py")), DAGS / "sophia/.airflowignore",
                 DAGS / "sophia_dag_generator.py"]:  # last, because it needs the rest
        files[path.relative_to(DAGS).as_posix()] = path.read_bytes()
    return files


def upload(files, folder, call):
    bucket, _, prefix = folder.removeprefix("gs://").partition("/")
    for name, content in files.items():
        target = urllib.parse.quote(f"{prefix}/{name}", safe="")
        call("POST", f"https://storage.googleapis.com/upload/storage/v1/b/{bucket}/o"
                     f"?uploadType=media&name={target}", raw=content)
        print(f"  upload {name}")


def main(argv):
    if len(argv) != 2 or argv[0] not in ("check", "apply"):
        sys.exit(__doc__)
    config = load(Path(argv[1]))
    call = Google(config["PROJECT"])
    print(f"Project {config['PROJECT']}, region {config['LOCATION']}\n")
    results, missing, folder = check(config, call)
    for status, message in results:
        print(f"[{status}] {message}")
    failed = any(status == FAIL for status, _ in results)
    print("\nIzin service account tidak dicek. Daftarnya ada di README, bagian Deploy.")
    if argv[0] == "check" or failed:
        if failed:
            sys.exit("\nAda yang GAGAL, bereskan dulu sebelum apply.")
        return

    if not missing and not folder:
        print("\nTidak ada yang perlu dikerjakan.")
        return
    print("\nYang akan dikerjakan:")
    for key in missing:
        print(f"  buat tabel kosong {config[key]} (pastikan namanya tidak salah ketik)")
    files = dag_files(config, folder) if folder else {}
    if files:
        print(f"  upload {len(files)} file ke {folder}")
    if input("\nKetik ya untuk lanjut: ").strip().lower() != "ya":
        sys.exit("Dibatalkan, tidak ada yang berubah.")
    for key in missing:
        create_table(config, key, call)
        print(f"  tabel {config[key]} dibuat")
    upload(files, folder, call)
    print("Selesai.")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except ApiError as error:
        sys.exit(f"Berhenti di tengah jalan: {error}\nAman dijalankan ulang setelah penyebabnya beres.")
