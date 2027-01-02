"""Names, paths and the CSV file of a data export. No Airflow or GCP access here."""
import csv
import re

# The file passes through the worker's disk.
# shortcut: one file of at most 1 GB, use EXPORT DATA and a bucket in the dataset's region for more.
MAX_BYTES = 1024**3
# Only .csv: a .py in a DAG folder would be run, and authorized_keys on a VM would open a login.
FILE_NAME = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,195}\.csv")
GCS_PATH = re.compile(r"gs://([a-z0-9][a-z0-9._-]+)(?:/(.*))?")


def render_file_name(name, job, tag, bussdate):
    text = (name or "").strip() or "{tag}_{bussdate}.csv"
    for key, value in (("{job}", job), ("{tag}", tag), ("{bussdate}", bussdate)):
        text = text.replace(key, value)
    if not FILE_NAME.fullmatch(text):
        raise ValueError(f"export_file_name {text!r} must end in .csv and may only use letters, digits, '.', '_' and '-'")
    return text


def _folder(path):
    parts = [part for part in path.split("/") if part]
    if ".." in parts:
        raise ValueError(f"export path {path!r} may not contain '..'")
    return "".join(f"{part}/" for part in parts)


def gcs_target(path, file_name):
    """"gs://bucket/folder" -> ("bucket", "folder/file.csv")"""
    match = GCS_PATH.fullmatch(path.strip())
    if not match:
        raise ValueError(f"export_gcs_path {path!r} must look like gs://bucket/folder/")
    return match[1], _folder(match[2] or "") + file_name


def vm_target(path, file_name):
    if not path.strip().startswith("/"):
        raise ValueError(f"export_vm_path {path!r} must start with /")
    return "/" + _folder(path.strip()) + file_name


def check_allowed(target, allowed):
    """Refuse a target outside the folders the administrator listed. An empty list allows nothing."""
    if not any(target.startswith(folder.rstrip("/") + "/") for folder in allowed):
        raise ValueError(f"{target} is not in a folder listed in SOPHIA_EXPORT_ALLOWED")


def _cell(value):
    return str(value).lower() if isinstance(value, bool) else value  # true/false, as BigQuery writes it


def write_csv(path, schema, rows, max_bytes=MAX_BYTES):
    """Write a BigQuery result as UTF-8 CSV with a header. Returns the number of rows."""
    nested = [field.name for field in schema if field.field_type in ("RECORD", "STRUCT") or field.mode == "REPEATED"]
    if nested:
        raise ValueError(f"CSV cannot hold nested columns: {nested}")
    count = 0
    with open(path, "w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow([field.name for field in schema])
        for row in rows:
            writer.writerow([_cell(value) for value in row])
            count += 1
            if count % 1000 == 0 and file.tell() > max_bytes:
                raise ValueError(f"export is larger than {max_bytes / 1024**3:g} GB, narrow down export_query")
    return count
