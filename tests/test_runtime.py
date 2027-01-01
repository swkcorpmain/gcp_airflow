import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from airflow.serialization.serialized_objects import DagSerialization as SerializedDAG

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from sophia.runtime import build_dag, find_pending, get_bussdate  # noqa: E402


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
