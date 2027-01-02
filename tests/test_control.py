import ast
import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from sophia.control import bronze_tables, build_jobs, parse_dependencies, render, sync_files  # noqa: E402

DEPS = '[{"dataset":"br","table":"b"},{"dataset":"br","table":"a"},{"dataset":"br","table":"a"}]'


def row(job="d_one", tag="D_ONE", cron="0 8 * * *", deps="[]", prod=True, env="x, y"):
    return {"table_level": "gold", "job": job, "cron_value": cron, "dataset_tag": "DIST", "tag": tag,
            "env": env, "is_on_prod": prod, "table_dependencies": deps, "is_scd": False}


class BuildJobs(unittest.TestCase):
    def test_groups_tags_of_one_job(self):
        jobs, errors = build_jobs([row(tag="B", deps=DEPS), row(tag="A")])
        self.assertEqual(errors, {})
        self.assertEqual(jobs["d_one"]["steps"], [
            {"tag": "A", "depends_on": []}, {"tag": "B", "depends_on": ["br.a", "br.b"]}])
        self.assertEqual(jobs["d_one"]["labels"], ["DIST", "gold", "sophia", "x", "y"])

    def test_skips_rows_not_on_prod(self):
        self.assertEqual(build_jobs([row(prod=False), row(job="d_null", prod=None)]), ({}, {}))

    def test_bad_rows_reject_only_their_job(self):
        bad = [
            row(job="cron", cron="0 25 * * *"),
            row(job="six_fields", cron="0 0 8 * * *"),
            row(job="no_cron", cron=None),
            row(job="json", deps='[{"dataset":'),
            row(job="no_table", deps='[{"dataset":"br"}]'),
            row(job="template", deps='[{"dataset":"{{ conn.smtp_default.password }}","table":"t"}]'),
            row(job="not_text", deps='[{"dataset":"br","table":["t"]}]'),
            row(job="../evil"),
            row(job="SOPHIA_DAG_GENERATOR"),
            row(job="no_tag", tag=None),
        ]
        jobs, errors = build_jobs([row(), *bad])
        self.assertEqual(list(jobs), ["d_one"])
        self.assertEqual(set(errors), {r["job"] for r in bad})

    def test_rejects_conflicting_rows(self):
        _, errors = build_jobs([row(tag="A"), row(tag="B", cron="0 6 1 * *")])
        self.assertIn("different days", errors["d_one"])
        _, errors = build_jobs([row(tag="A"), row(tag="B", cron="bad")])
        self.assertIn("not valid", errors["d_one"])
        _, errors = build_jobs([row(), row()])
        self.assertIn("more than once", errors["d_one"])

    def test_different_times_use_the_earliest(self):
        # "10" sorts before "9" as text, so this also proves times are compared as times.
        for crons, want in ((("0 10 * * *", "30 9 * * *", "45 9 * * *"), "30 9 * * *"),
                            (("0 8 1 * *", "0 7 1 * *"), "0 7 1 * *")):
            with contextlib.redirect_stdout(io.StringIO()) as log:
                jobs, errors = build_jobs([row(tag=f"T{i}", cron=cron) for i, cron in enumerate(crons)])
            self.assertEqual((jobs["d_one"]["cron"], errors), (want, {}))
            self.assertEqual(len(jobs["d_one"]["steps"]), len(crons))
            self.assertIn("using the earliest", log.getvalue())

    def test_empty_dependencies(self):
        for text in (None, "", " ", "[]"):
            self.assertEqual(parse_dependencies(text), [])


class BronzeTables(unittest.TestCase):
    def test_only_bronze_without_duplicates(self):
        deps = '[{"dataset":"d","table":"br_a"},{"dataset":"d","table":"sl_a"}]'
        jobs, _ = build_jobs([row(job="a", deps=deps), row(job="b", deps=deps)])
        self.assertEqual(bronze_tables(jobs), ["d.br_a"])


class Render(unittest.TestCase):
    def test_table_text_stays_data(self):
        jobs, _ = build_jobs([row(env='"""); import os; ("""')])
        tree = ast.parse(render(jobs["d_one"]))
        self.assertEqual([type(n).__name__ for n in tree.body], ["Expr", "ImportFrom", "Assign"])


class SyncFiles(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name) / "generated"

    def sync(self, *rows, dry_run=False):
        return sync_files(*build_jobs(rows), self.folder, dry_run)

    def test_create_update_delete(self):
        self.assertEqual(self.sync(row(job="a"), row(job="b"))["create"], ["a", "b"])
        self.assertEqual(self.sync(row(job="a"), row(job="b")), {"create": [], "update": [], "delete": []})
        changes = self.sync(row(job="a", cron="0 9 * * *"), row(job="b", prod=False))
        self.assertEqual(changes, {"create": [], "update": ["a"], "delete": ["b"]})
        self.assertEqual([p.name for p in self.folder.iterdir()], ["a.py"])

    def test_dry_run_writes_nothing(self):
        self.assertEqual(self.sync(row(), dry_run=True)["create"], ["d_one"])
        self.assertFalse(self.folder.exists())

    def test_broken_job_keeps_last_good_file(self):
        self.sync(row(job="a"), row(job="b"))
        self.assertEqual(self.sync(row(job="a"), row(job="b", cron="bad"))["delete"], [])
        self.assertTrue((self.folder / "b.py").exists())

    def test_empty_table_deletes_nothing(self):
        self.sync(row())
        with self.assertRaises(ValueError):
            self.sync()
        self.assertTrue((self.folder / "d_one.py").exists())

    def test_leaves_handwritten_files(self):
        self.folder.mkdir()
        (self.folder / "mine.py").write_text("x = 1\n")
        self.assertEqual(self.sync(row())["delete"], [])
        self.assertTrue((self.folder / "mine.py").exists())


if __name__ == "__main__":
    unittest.main()
