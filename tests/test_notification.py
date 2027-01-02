import sys
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dags"))

from sophia.notification import (  # noqa: E402
    MAX_ROWS, parse_recipients, render_body, render_subject, render_table,
)


class Notification(unittest.TestCase):
    def test_recipients(self):
        self.assertEqual(parse_recipients("a@x.com; b@x.co.id,c@X.com ", ["x.com", "x.co.id"]), ["a@x.com", "b@x.co.id", "c@X.com"])
        for text in (None, "", "a@x.com, budi", "a@x.com, b@evil.com", "a@sub.x.com", "a@evil.com@x.com"):
            with self.assertRaises(ValueError):
                parse_recipients(text, ["x.com"])
        with self.assertRaises(ValueError):
            parse_recipients("a@x.com", [])

    def test_subject(self):
        self.assertEqual(render_subject("{job} {tag} {bussdate}\nBcc: z@x.com", "d_x", "A", "2026-12-31"),
                         "d_x A 2026-12-31 Bcc: z@x.com")
        self.assertIn("TAG_A", render_subject(None, "d_x", "TAG_A", "2026-12-31"))

    def test_table_formats_and_escapes(self):
        html = render_table(["nama", "total"], [["<script>", 1234567.5], [None, Decimal("2")]])
        for text in ("&lt;script&gt;", "1,234,567.50", ">2.00<", ">-<"):
            self.assertIn(text, html)
        self.assertNotIn("<script>", html)
        self.assertIn("2026-12-31", render_table(["d"], [[date(2026, 12, 31)]]))

    def test_table_limits(self):
        html = render_table(["n"], [[i] for i in range(MAX_ROWS + 1)])
        self.assertEqual(html.count("<tr>"), MAX_ROWS + 1)  # header included
        self.assertIn("baris pertama", html)
        self.assertIn("tidak menghasilkan data", render_table(["n"], []))

    def test_body_without_options(self):
        html = render_body("d_x", "A", "2026-12-31", "now", top=" ", bottom=None)
        self.assertNotIn("Ringkasan", html)
        self.assertNotIn("background", html)

    def test_disclaimers_surround_the_content(self):
        html = render_body("d_x", "A", "2026-12-31", "now", "<table>", "Rahasia\n<b>", "Angka sementara")
        places = [html.index(text) for text in ("Rahasia<br>&lt;b&gt;", "<h2", "<table>", "Angka sementara")]
        self.assertEqual(places, sorted(places))


if __name__ == "__main__":
    unittest.main()
