import sys
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from sophia.export import check_allowed, gcs_target, render_file_name, vm_target, write_csv  # noqa: E402


def field(name, kind="STRING", mode="NULLABLE"):
    return SimpleNamespace(name=name, field_type=kind, mode=mode)


class Export(unittest.TestCase):
    def test_file_name(self):
        self.assertEqual(render_file_name(None, "d_x", "TAG", "2026-12-31"), "TAG_2026-12-31.csv")
        self.assertEqual(render_file_name("{job}-{bussdate}.csv", "d_x", "TAG", "2026-12-31"), "d_x-2026-12-31.csv")
        for name in ("../a.csv", "a/b.csv", ".hidden", "{unknown}.csv", "a b.csv", "evil.py", "authorized_keys"):
            with self.assertRaises(ValueError):
                render_file_name(name, "d_x", "TAG", "2026-12-31")

    def test_targets(self):
        for path in ("gs://dist_data/dist_aw/", "gs://dist_data/dist_aw"):
            self.assertEqual(gcs_target(path, "a.csv"), ("dist_data", "dist_aw/a.csv"))
        self.assertEqual(gcs_target("gs://dist_data", "a.csv"), ("dist_data", "a.csv"))
        self.assertEqual(vm_target("/data/out", "a.csv"), "/data/out/a.csv")
        for target, path in ((gcs_target, "dist_data/x"), (gcs_target, "gs://dist_data/../x"),
                             (vm_target, "data/out"), (vm_target, "/data/../etc")):
            with self.assertRaises(ValueError):
                target(path, "a.csv")

    def test_only_listed_folders(self):
        allowed = ["gs://dist_data/aw", "/data/"]
        for target in ("gs://dist_data/aw/a.csv", "gs://dist_data/aw/x/a.csv", "/data/a.csv"):
            check_allowed(target, allowed)
        for target in ("gs://dist_data/a.csv", "gs://dist_data/aw2/a.csv", "gs://dist_data2/aw/a.csv", "/database/a.csv"):
            with self.assertRaises(ValueError):
                check_allowed(target, allowed)
        with self.assertRaises(ValueError):
            check_allowed("/data/a.csv", [])

    def test_csv(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "a.csv"
            schema = [field("nama"), field("n", "NUMERIC"), field("d", "DATE"), field("b", "BOOLEAN")]
            rows = [['Budi, "B"\né', Decimal("1.50"), date(2026, 12, 31), True], [None, None, None, False]]
            self.assertEqual(write_csv(path, schema, rows), 2)
            self.assertEqual(path.read_bytes().decode("utf-8"),
                             'nama,n,d,b\n"Budi, ""B""\né",1.50,2026-12-31,true\n,,,false\n')

    def test_csv_refuses_nested_and_too_large(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "a.csv"
            for bad in (field("r", "RECORD"), field("a", mode="REPEATED")):
                with self.assertRaises(ValueError):
                    write_csv(path, [bad], [])
            with self.assertRaises(ValueError):
                write_csv(path, [field("a")], (["x" * 10] for _ in range(2000)), max_bytes=100)


if __name__ == "__main__":
    unittest.main()
