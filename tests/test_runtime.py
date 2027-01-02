import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from zoneinfo import ZoneInfo

from airflow.sdk.exceptions import AirflowSkipException
from airflow.serialization.serialized_objects import DagSerialization as SerializedDAG

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from sophia import runtime  # noqa: E402
from sophia.runtime import build_dag, find_pending, get_bussdate, run_summary  # noqa: E402


class Runtime(unittest.TestCase):
    def test_bussdate_is_day_before_in_wib(self):
        # 23:30 UTC on 31 Dec is 06:30 WIB on 1 Jan
        run = SimpleNamespace(run_after=datetime(2026, 12, 31, 23, 30, tzinfo=timezone.utc))
        self.assertEqual(get_bussdate(run, {"bussdate": None}), "2026-12-31")
        self.assertEqual(get_bussdate(run, {"bussdate": "2026-11-30"}), "2026-11-30")

    def test_find_pending(self):
        latest = {"a.ok": "Done Process daily", "a.bad": "Error Message : x", "a.empty": ""}
        self.assertEqual(find_pending(["a.ok"], latest), {})
        self.assertEqual(
            find_pending(["a.ok", "a.bad", "a.empty", "a.none"], latest),
            {"a.bad": "Error Message : x", "a.empty": "", "a.none": "not logged yet"},
        )

    def test_dag_waits_before_running(self):
        dag = build_dag({"job": "d_x", "cron": "0 8 * * *", "labels": ["sophia"], "steps": [
            {"tag": "A", "depends_on": ["br.a"]}, {"tag": "B", "depends_on": []}]})
        self.assertEqual(dag.get_task("A.compile").upstream_task_ids, {"A.wait"})
        self.assertEqual(dag.get_task("A.run").upstream_task_ids, {"A.compile"})
        self.assertEqual(dag.get_task("B.compile").upstream_task_ids, set())
        self.assertNotIn("B.wait", dag.task_ids)
        self.assertEqual(set(dag.task_group.children), {"A", "B"})

    def test_each_tag_exports_then_emails(self):
        dag = build_dag({"job": "d_x", "cron": "0 8 * * *", "labels": [], "steps": [
            {"tag": "A", "depends_on": []}, {"tag": "B", "depends_on": []}]})
        for tag in "AB":
            self.assertEqual(dag.get_task(f"{tag}.export").upstream_task_ids, {f"{tag}.run"})
            self.assertEqual(dag.get_task(f"{tag}.email").upstream_task_ids, {f"{tag}.export"})
            self.assertEqual(dag.get_task(f"{tag}.email").trigger_rule, "none_failed")

    def test_email_and_export_are_optional(self):
        query, path = {"export_query": "SELECT 1"}, {"export_gcs_path": "gs://b/"}
        for task, options in ((runtime.send_email, {}), (runtime.send_email, {"email_to": None}),
                              (runtime.export_data, {}), (runtime.export_data, query), (runtime.export_data, path)):
            with mock.patch.object(runtime, "_read_options", return_value=options), \
                    self.assertRaises(AirflowSkipException):
                task.function("d_x", "A")

    def test_wrong_target_stops_before_querying(self):
        options = {"export_query": "SELECT 1", "export_file_name": None,
                   "export_gcs_path": "gs://bucket/", "export_vm_path": "/not/listed"}
        context = {"dag_run": None, "params": {"bussdate": "2026-12-31"}}
        with mock.patch.object(runtime, "_read_options", return_value=options), \
                mock.patch.object(runtime, "get_current_context", return_value=context), \
                mock.patch.object(runtime.settings, "EXPORT_ALLOWED", ["gs://bucket/", "/data/"]), \
                mock.patch.object(runtime, "open_bigquery") as bigquery, \
                self.assertRaisesRegex(ValueError, "/not/listed/A_2026-12-31.csv is not in"):
            runtime.export_data.function("d_x", "A")
        bigquery.assert_not_called()

    def test_sftp_needs_a_host_key(self):
        with mock.patch("airflow.providers.sftp.hooks.sftp.SFTPHook") as hook:
            hook.return_value.no_host_key_check = True
            with self.assertRaises(ValueError):
                runtime.upload_sftp("a.csv", "/data/a.csv")
            hook.return_value.get_managed_conn.assert_not_called()

    def test_dag_prefix(self):
        with mock.patch.object(runtime.settings, "DAG_PREFIX", "sophia_"):
            dag = build_dag({"job": "d_x", "cron": "0 8 * * *", "labels": [], "steps": [{"tag": "A", "depends_on": []}]})
        self.assertEqual(dag.dag_id, "sophia_d_x")

    def test_summary_query_may_only_read(self):
        client = mock.Mock()
        client.query.return_value.statement_type = "DELETE"
        with self.assertRaises(ValueError):
            run_summary(client, "DELETE FROM t WHERE TRUE", "2026-12-31")
        self.assertEqual(client.query.call_count, 1)
        self.assertTrue(client.query.call_args.kwargs["job_config"].dry_run)

    def test_new_dag_does_not_run_missed_schedule(self):
        # An hour ago, every day: Airflow must plan tomorrow's run, not the one just missed.
        missed = datetime.now(ZoneInfo("Asia/Jakarta")) - timedelta(hours=1)
        dag = build_dag({"job": "d_x", "cron": f"{missed.minute} {missed.hour} * * *", "labels": [],
                         "steps": [{"tag": "A", "depends_on": []}]})
        info = SerializedDAG.deserialize_dag(SerializedDAG.serialize_dag(dag)).next_dagrun_info(
            last_automated_run_info=None)
        self.assertGreater(info.run_after, datetime.now(timezone.utc))


if __name__ == "__main__":
    unittest.main()
