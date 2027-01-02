"""Builds the "data is ready" email. No Airflow or GCP access here."""
import re
from datetime import date, datetime
from decimal import Decimal
from html import escape

MAX_ROWS = 50
ADDRESS = re.compile(r"[^@\s,;<>]+@[^@\s,;<>]+\.[^@\s,;<>]+")

CELL = "padding:8px 12px;border-bottom:1px solid #e3e6ea;font-size:13px;"


def parse_recipients(text, domains):
    """Split "a@x.com; b@x.com" on commas, semicolons or spaces. Only the given domains may receive data."""
    addresses = [part for part in re.split(r"[,;\s]+", text or "") if part]
    wrong = [address for address in addresses if not ADDRESS.fullmatch(address)]
    if wrong or not addresses:
        raise ValueError(f"email_to is not valid: {wrong or 'empty'}")
    known = {domain.lower() for domain in domains}
    outside = [address for address in addresses if address.rsplit("@", 1)[1].lower() not in known]
    if outside:
        raise ValueError(f"email_to has a domain not listed in SOPHIA_EMAIL_DOMAINS: {outside}")
    return addresses


def render_subject(subject, job, tag, bussdate):
    text = subject or "Data {tag} sudah selesai, bussdate {bussdate}"
    # split/join: a line break in a subject would add mail headers
    for name, value in (("{job}", job), ("{tag}", tag), ("{bussdate}", bussdate)):
        text = text.replace(name, value)
    return " ".join(text.split())


def format_cell(value):
    if value is None:
        return "-"
    if isinstance(value, (float, Decimal)):
        return f"{value:,.2f}"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return value.isoformat() if isinstance(value, date) else str(value)


def _is_number(value):
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def render_table(columns, rows):
    """HTML table of the query result. Everything is escaped, so data can never become HTML."""
    if not rows:
        return '<p style="font-size:13px;color:#5b6570;">Query ringkasan tidak menghasilkan data.</p>'
    right = [any(_is_number(row[i]) for row in rows) for i in range(len(columns))]
    align = ["text-align:right;" if flag else "text-align:left;" for flag in right]
    head = "".join(
        f'<th style="{CELL}{align[i]}background:#f3f5f7;">{escape(name)}</th>' for i, name in enumerate(columns)
    )
    body = "".join(
        "<tr>" + "".join(
            f'<td style="{CELL}{align[i]}">{escape(format_cell(value))}</td>' for i, value in enumerate(row)
        ) + "</tr>"
        for row in rows[:MAX_ROWS]
    )
    more = (f'<p style="font-size:12px;color:#5b6570;">Hanya {MAX_ROWS} baris pertama yang ditampilkan.</p>'
            if len(rows) > MAX_ROWS else "")
    return (f'<table cellspacing="0" cellpadding="0" style="border-collapse:collapse;width:100%;">'
            f"<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{more}")


def render_disclaimer(text):
    """Plain text box. Escaped, and line breaks are kept."""
    if not (text or "").strip():
        return ""
    lines = "<br>".join(escape(line) for line in text.strip().splitlines())
    return ('<div style="margin:16px 0;padding:10px 14px;background:#f3f5f7;font-size:12px;color:#5b6570;">'
            f"{lines}</div>")


def render_body(job, tag, bussdate, finished_at, summary="", top=None, bottom=None):
    """summary is the HTML of render_table, or "" without a query. top and bottom are disclaimer texts."""
    section = f'<h3 style="font-size:15px;margin:24px 0 8px;">Ringkasan</h3>{summary}' if summary else ""
    return f"""<!DOCTYPE html>
<html lang="id"><head><meta charset="utf-8"></head>
<body style="margin:0;padding:24px;font-family:Segoe UI,Arial,sans-serif;color:#1f2933;">
<div style="max-width:720px;margin:0 auto;">
{render_disclaimer(top)}
<h2 style="font-size:20px;margin:0 0 12px;">Data {escape(tag)} sudah selesai</h2>
<p style="font-size:14px;margin:0 0 4px;">Tanggal data (bussdate): <b>{escape(bussdate)}</b></p>
<p style="font-size:14px;margin:0 0 4px;">Selesai diproses: {escape(finished_at)} WIB</p>
<p style="font-size:14px;margin:0;">Job: {escape(job)}</p>
{section}
{render_disclaimer(bottom)}
<p style="font-size:12px;color:#5b6570;margin-top:28px;">Email otomatis dari SOPHIA.</p>
</div></body></html>
"""
