import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "deploy"))

import deploy  # noqa: E402
from deploy import CREATE, FAIL, NEEDED, OK, WARN, ApiError  # noqa: E402

CONFIG = {
    "PROJECT": "p", "LOCATION": "asia-southeast2", "CONTROL_TABLE": "p.d.control", "LOG_TABLE": "p.d.log",
    "DATAFORM_REPOSITORY": "repo", "DATAFORM_BRANCH": "main",
    "COMPOSER": "projects/p/locations/l/environments/e",
}


class FakeGoogle:
    """Answers like a complete environment, except for the given tables and image."""

    def __init__(self, tables=None, image="composer-3-airflow-3.3.1-build.16"):
        self.tables = {"control": NEEDED["CONTROL_TABLE"], "log": NEEDED["LOG_TABLE"]} | (tables or {})
        self.image = image
        self.writes = []

    def __call__(self, method, url, body=None, raw=None):
        if method != "GET":
            self.writes.append((url, body, raw))
            return {}
        if "/tables/" in url:
            columns = self.tables[url.rsplit("/", 1)[1]]
            if columns is None:
                raise ApiError(404, "not found")
            return {"schema": {"fields": [{"name": n, "type": t} for n, t in columns.items()]}, "numRows": "1"}
        if "/datasets/" in url:
            return {"location": "asia-southeast2"}
        if "dataform" in url:
            return {"serviceAccount": "x"}
        return {"state": "RUNNING", "config": {
            "softwareConfig": {"imageVersion": self.image}, "dagGcsPrefix": "gs://bucket/dags"}}


class Deploy(unittest.TestCase):
    def run_main(self, google, answer="ya", command="apply"):
        with mock.patch.object(deploy, "load", return_value=CONFIG), \
                mock.patch.object(deploy, "Google", return_value=google), \
                mock.patch("builtins.input", return_value=answer), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.main([command, "x.env"])

    def test_statuses(self):
        def statuses(**kwargs):
            return [status for status, _ in deploy.check(CONFIG, FakeGoogle(**kwargs))[0]]

        self.assertEqual(statuses(), [OK, OK, OK, OK])
        self.assertEqual(statuses(tables={"log": None}), [OK, CREATE, OK, OK])
        self.assertEqual(statuses(tables={"log": {"table_name": "STRING"}}), [OK, FAIL, OK, OK])
        self.assertEqual(statuses(image="composer-2.9.0-airflow-2.9.3"), [OK, OK, OK, FAIL])
        self.assertEqual(statuses(image="composer-3-airflow-3.1.0"), [OK, OK, OK, WARN])

    def test_check_never_writes(self):
        google = FakeGoogle(tables={"control": None, "log": None})
        self.run_main(google, command="check")
        self.assertEqual(google.writes, [])

    def test_apply_stops_on_failure_or_without_yes(self):
        broken, unconfirmed = FakeGoogle(image="composer-2-airflow-2.9.3"), FakeGoogle()
        for google, answer in ((broken, "ya"), (unconfirmed, "")):
            with self.assertRaises(SystemExit):
                self.run_main(google, answer)
            self.assertEqual(google.writes, [])

    def test_apply_creates_only_missing_tables_and_uploads(self):
        google = FakeGoogle(tables={"log": None})
        self.run_main(google)
        created = [body["tableReference"]["tableId"] for _, body, _ in google.writes if body]
        self.assertEqual(created, ["log"])
        uploaded = [url.rsplit("name=", 1)[1] for url, _, raw in google.writes if raw is not None]
        self.assertEqual(uploaded[-1], "dags%2Fsophia_dag_generator.py")
        self.assertIn("dags%2Fsophia%2Fruntime.py", uploaded)
        self.assertFalse([name for name in uploaded if "dev" in name or "smoke" in name or "generated" in name])

    def test_load_lists_problems(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "x.env"
            path.write_text("SOPHIA_PROJECT=p\nSOPHIA_LOG_TABLE=log\nSOPHIA_TYPO=1\n")
            with self.assertRaises(SystemExit) as stopped:
                deploy.load(path)
        for text in ("SOPHIA_LOCATION belum", "SOPHIA_LOG_TABLE harus", "SOPHIA_TYPO tidak"):
            self.assertIn(text, str(stopped.exception))

    def test_uploaded_config_reaches_settings(self):
        with tempfile.TemporaryDirectory() as folder:
            for name, content in deploy.dag_files(CONFIG, "gs://bucket/dags").items():
                target = Path(folder) / name
                target.parent.mkdir(exist_ok=True)
                target.write_bytes(content)
            env = {k: v for k, v in os.environ.items() if not k.startswith("SOPHIA_")}
            code = "from sophia import settings as s; print(s.PROJECT, s.LOG_TABLE, s.OUTPUT_DIR, s.SIMULATE_LOG)"
            result = subprocess.run([sys.executable, "-c", code], cwd=folder, env=env, capture_output=True, text=True)
        self.assertEqual(result.stdout.split(), ["p", "p.d.log", "gs://bucket/dags/sophia_generated", "False"],
                         result.stderr)


if __name__ == "__main__":
    unittest.main()
