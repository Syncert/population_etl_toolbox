"""The household debt workbooks one scheduled run reads.

The state workbook is read every run: it has one address, the New York Fed
replaces it once a year, and a read that repeats the published copy is
recorded ``unchanged`` and stores nothing. Each quarter's report restates the
whole history, so only reports newer than the newest one published are
asked for: every registered quarter that ended ``report_lag_days`` ago or
more and is newer than the newest published report. Before any is published
that is every quarter from ``FIRST_REPORT``. A report not posted yet answers
404 and is asked for again next run. ``{"history": true}`` also re-reads the
newest published report.
"""

from __future__ import annotations

from datetime import date
from typing import Any

from .registry import STATE_WORKBOOK, HhdcFile, ReportWorkbook, reports_due

PUBLISHED_REPORTS_SQL = """
    SELECT DISTINCT release_label
    FROM control.nyfed_hhdc_file
    WHERE file_scope = 'report' AND status = 'published'
"""


def published_reports(connection: Any) -> set[ReportWorkbook]:
    with connection.cursor() as cursor:
        cursor.execute(PUBLISHED_REPORTS_SQL)
        labels = [str(row[0]) for row in cursor.fetchall()]
    return {ReportWorkbook(int(label[:4]), int(label[5])) for label in labels}


def files_to_capture(
    conf: dict[str, Any] | None,
    published: set[ReportWorkbook] | frozenset[ReportWorkbook],
    *,
    today: date,
    lag_days: int,
) -> list[HhdcFile]:
    """The state workbook, then each due report newer than the newest published."""
    due = reports_due(today, lag_days=lag_days)
    newest = max(published) if published else None
    wanted: list[HhdcFile] = [STATE_WORKBOOK]
    if newest is not None and conf and conf.get("history"):
        wanted.append(newest)
    wanted.extend(item for item in due if newest is None or item > newest)
    return wanted
