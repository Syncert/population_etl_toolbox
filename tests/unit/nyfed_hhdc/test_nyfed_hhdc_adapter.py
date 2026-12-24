"""New York Fed household debt workbooks: registry, transport, reading and planning.

Covers: ETL-146
"""

from __future__ import annotations

import io
import re
import zipfile
from datetime import date
from decimal import Decimal

import httpx
import pytest

from data_ingestion_toolbox.nyfed_hhdc.client import (
    NotPublished,
    NyfedHhdcFetchError,
    NyfedHhdcPayloadError,
    fetch_file,
)
from data_ingestion_toolbox.nyfed_hhdc.config import NyfedHhdcConfig
from data_ingestion_toolbox.nyfed_hhdc.measures import MEASURES, REPORT, STATE
from data_ingestion_toolbox.nyfed_hhdc.plan import files_to_capture
from data_ingestion_toolbox.nyfed_hhdc.registry import (
    STATE_WORKBOOK,
    ReportWorkbook,
    get_file,
    reports_due,
)
from data_ingestion_toolbox.nyfed_hhdc.silver_nyfed_hhdc.parse import (
    NOT_PUBLISHED,
    parse_file,
)
from tests.support import nyfed_hhdc as hhdc

pytestmark = pytest.mark.unit

CONFIG = NyfedHhdcConfig(min_spacing_seconds=0, max_attempts=2)


def _figures(item, payload: bytes | None = None) -> dict[tuple, object]:
    parsed = parse_file(item, payload or hhdc.fixture_bytes(item.key))
    assert parsed.quarantined is None, parsed.quarantined
    return {
        (figure.metric_key, figure.place.geo_id, figure.year, figure.quarter): figure
        for figure in parsed.figures
    }


def test_the_registry_names_each_quarter_and_the_one_state_address() -> None:
    """Covers: ETL-146 — one address per report quarter, one for the state file."""
    assert ReportWorkbook(2026, 3).url == (
        "https://www.newyorkfed.org/medialibrary/interactives/householdcredit/data/xls/"
        "hhd_c_report_2026q3.xlsx"
    )
    assert STATE_WORKBOOK.url.endswith("/area_report_by_year.xlsx")
    assert ReportWorkbook(2026, 4).following() == ReportWorkbook(2027, 1)
    assert ReportWorkbook(2026, 4).quarter_end == date(2026, 12, 31)
    assert get_file("report", "2027Q1") == ReportWorkbook(2027, 1)
    assert get_file("state", "current") is STATE_WORKBOOK
    for scope, label in (("report", "2026Q2"), ("report", "2026Q5"), ("state", "2025")):
        with pytest.raises(ValueError, match="unregistered"):
            get_file(scope, label)
    assert reports_due(date(2026, 12, 24), lag_days=30) == (ReportWorkbook(2026, 3),)
    assert reports_due(date(2027, 1, 30), lag_days=30)[-1] == ReportWorkbook(2026, 4)
    assert len({item.metric_key for item in MEASURES}) == len(MEASURES) == 44
    assert {item.file_scope for item in MEASURES} == {REPORT, STATE}


def test_the_report_reads_every_quarter_since_2003_as_the_file_stores_it() -> None:
    """Covers: ETL-146 — 95 quarters of 34 figures, the stored binary number as a decimal."""
    parsed = parse_file(hhdc.REPORT, hhdc.fixture_bytes(hhdc.REPORT.key))
    assert (
        parsed.edition == "Quarterly Report on Household Debt and Credit, November 2026"
    )
    assert parsed.edition_year == 2026
    assert len(parsed.figures) == 95 * 34
    figures = _figures(hhdc.REPORT)
    nation = "us:1"
    assert figures[("balance_mortgage", nation, 2026, 3)].value == Decimal("13.374")
    assert figures[("balance_student_loan", nation, 2026, 3)].value == Decimal("1.6557")
    # The Total column is a formula: its cached value is read as written.
    total = figures[("balance_total", nation, 2026, 3)]
    assert total.value == Decimal("19.104699999999998")
    assert figures[("pct_balance_90plus_all", nation, 2026, 3)].value == Decimal("3.26")
    assert figures[("balance_share_current", nation, 2003, 1)].value == Decimal(
        "95.07860787781252"
    )
    # Stored as 8.8800000000000008: the same binary number as 8.88.
    other = figures[("pct_balance_new_30plus_other", nation, 2003, 1)]
    assert (other.value, other.value_source) == (Decimal("8.88"), "8.8800000000000008")


def test_a_blank_cell_is_missing_never_zero() -> None:
    """Covers: ETL-146 — the flow tables state no student loans in 2003."""
    figures = _figures(hhdc.REPORT)
    blank = [figure for figure in figures.values() if figure.value is None]
    assert {(f.metric_key, f.year) for f in blank} == {
        ("pct_balance_new_30plus_student_loan", 2003),
        ("pct_balance_new_90plus_student_loan", 2003),
    }
    assert len(blank) == 8
    assert {figure.missing_reason for figure in blank} == {NOT_PUBLISHED}
    assert figures[("pct_balance_new_30plus_student_loan", "us:1", 2004, 1)].value == (
        Decimal("7.61")
    )


def test_the_state_file_reads_every_state_and_puerto_rico_where_stated() -> None:
    """Covers: ETL-146 — 23 fourth quarters, 53 places, 10 tables."""
    parsed = parse_file(STATE_WORKBOOK, hhdc.fixture_bytes(STATE_WORKBOOK.key))
    assert parsed.quarantined is None
    assert (
        parsed.edition
        == "State Level Household Debt Statistics 2003-2025, February 2026"
    )
    assert parsed.edition_year == 2026
    assert parsed.place_count == 53
    assert len(parsed.figures) == 23 * 53 * 10
    assert {figure.quarter for figure in parsed.figures} == {4}
    figures = _figures(STATE_WORKBOOK)
    assert figures[("per_capita_total", hhdc.WISCONSIN, 2025, 4)].value == Decimal(
        "49210"
    )
    assert figures[("consumers_with_credit_report", hhdc.WISCONSIN, 2025, 4)].value == (
        Decimal("5125500")
    )
    assert figures[
        ("state_pct_balance_90plus_credit_card", hhdc.WISCONSIN, 2025, 4)
    ].value == (Decimal("8.03"))
    assert figures[("per_capita_auto", "us:1", 2025, 4)].value == Decimal("5660")
    unstated = [f for f in figures.values() if f.value is None]
    assert {f.place.geo_id for f in unstated} == {hhdc.PUERTO_RICO}
    assert {f.missing_reason for f in unstated} == {NOT_PUBLISHED}
    assert figures[("per_capita_auto", hhdc.PUERTO_RICO, 2003, 4)].value is not None


def _drop_rows_after(marker: str):
    def edit(xml: str) -> str:
        start = xml.index(f'<row r="{marker}"')
        end = xml.index("</sheetData>")
        return xml[:start] + xml[end:]

    return edit


def _shared_index(key: str, text: str) -> int:
    source = zipfile.ZipFile(io.BytesIO(hhdc.fixture_bytes(key)))
    strings = re.findall(
        r"<si>(.*?)</si>", source.read("xl/sharedStrings.xml").decode(), re.S
    )
    return next(
        i for i, item in enumerate(strings) if re.sub(r"<[^>]+>", "", item) == text
    )


def _drop_place_row(code: str):
    index = _shared_index(STATE_WORKBOOK.key, code)

    def edit(xml: str) -> str:
        pattern = r'<row r="\d+"[^>]*>(?:(?!</row>).)*?<c r="A\d+"[^>]*t="s"[^>]*><v>%d</v></c>.*?</row>'
        return re.sub(pattern % index, "", xml, count=1, flags=re.S)

    return edit


def _text_in_number_cell(xml: str) -> str:
    # The first plain number cell of the sheet becomes text.
    return re.sub(
        r'<c r="([B-Z]\d+)"( s="\d+")?><v>[^<]+</v></c>',
        r'<c r="\1"\2 t="inlineStr"><is><t>n/a</t></is></c>',
        xml,
        count=1,
    )


def _rename_shared_string(key: str, old: str, new: str) -> bytes:
    source = zipfile.ZipFile(io.BytesIO(hhdc.fixture_bytes(key)))
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as target:
        for name in source.namelist():
            data = source.read(name)
            if name == "xl/sharedStrings.xml":
                assert f">{old}<".encode() in data
                data = data.replace(f">{old}<".encode(), f">{new}<".encode())
            target.writestr(name, data)
    return out.getvalue()


@pytest.mark.parametrize(
    ("item", "payload", "code"),
    [
        # The report ends a quarter short of its own name.
        (
            hhdc.REPORT,
            lambda: hhdc.rewrite_sheet(
                hhdc.REPORT.key, "Page 12 Data", _drop_rows_after("99")
            ),
            "quarter_mismatch",
        ),
        # A loan type's header is renamed.
        (
            hhdc.REPORT,
            lambda: _rename_shared_string(
                hhdc.REPORT.key, "HE Revolving", "HELOC Revolving"
            ),
            "columns_changed",
        ),
        # Text where a number belongs.
        (
            hhdc.REPORT,
            lambda: hhdc.rewrite_sheet(
                hhdc.REPORT.key, "Page 11 Data", _text_in_number_cell
            ),
            "unreadable_number",
        ),
        # Wisconsin's row is gone from one state table.
        (
            STATE_WORKBOOK,
            lambda: hhdc.rewrite_sheet(
                STATE_WORKBOOK.key, "auto", _drop_place_row("WI")
            ),
            "place_missing",
        ),
        # A place the registry does not know.
        (
            STATE_WORKBOOK,
            lambda: _rename_shared_string(STATE_WORKBOOK.key, "WI", "XX"),
            "unknown_place",
        ),
        # A year header is not the Q4_<year> the parser knows.
        (
            STATE_WORKBOOK,
            lambda: _rename_shared_string(
                STATE_WORKBOOK.key, "Q4_2010", "Q4_2010 (revised)"
            ),
            "columns_changed",
        ),
        # The state file in the report's place, and the report in the state file's.
        (
            STATE_WORKBOOK,
            lambda: hhdc.fixture_bytes(hhdc.REPORT.key),
            "edition_missing",
        ),
        (
            hhdc.REPORT,
            lambda: hhdc.fixture_bytes(STATE_WORKBOOK.key),
            "edition_missing",
        ),
        # The report a quarter later than the file is.
        (
            ReportWorkbook(2026, 4),
            lambda: hhdc.fixture_bytes(hhdc.REPORT.key),
            "quarter_mismatch",
        ),
        (hhdc.REPORT, lambda: b"PK\x03\x04 not really", "not_a_workbook"),
    ],
    ids=[
        "short_report",
        "renamed_column",
        "text_number",
        "state_row_missing",
        "unknown_place",
        "year_header",
        "report_as_state",
        "state_as_report",
        "wrong_quarter",
        "not_a_workbook",
    ],
)
def test_a_file_that_is_not_as_expected_is_refused_whole(item, payload, code) -> None:
    """Covers: ETL-146 — the reason is recorded and no figure is kept."""
    parsed = parse_file(item, payload())
    assert parsed.figures == ()
    assert parsed.quarantined is not None, "the file was read"
    assert parsed.quarantined.error_code == code, parsed.quarantined


def test_a_run_reads_the_state_file_and_each_report_newer_than_the_published_one() -> (
    None
):
    """Covers: ETL-146 — a report restates history, so older ones are never asked for."""
    today = date(2027, 6, 1)
    assert files_to_capture(None, set(), today=today, lag_days=30) == [
        STATE_WORKBOOK,
        ReportWorkbook(2026, 3),
        ReportWorkbook(2026, 4),
        ReportWorkbook(2027, 1),
    ]
    published = {ReportWorkbook(2026, 3), ReportWorkbook(2026, 4)}
    assert files_to_capture(None, published, today=today, lag_days=30) == [
        STATE_WORKBOOK,
        ReportWorkbook(2027, 1),
    ]
    assert files_to_capture({"history": True}, published, today=today, lag_days=30) == [
        STATE_WORKBOOK,
        ReportWorkbook(2026, 4),
        ReportWorkbook(2027, 1),
    ]
    assert files_to_capture(None, published, today=date(2027, 4, 10), lag_days=30) == [
        STATE_WORKBOOK
    ]


def test_an_unposted_report_is_reported_and_a_refusal_is_not_retried() -> None:
    """Covers: ETL-146 — 404 means not posted; 403 fails once; HTML is never kept."""
    with pytest.raises(NotPublished):
        fetch_file(ReportWorkbook(2026, 4), config=CONFIG, client=hhdc.FixtureClient())

    class Answer:
        def __init__(self, status: int, content: bytes) -> None:
            self.status, self.content, self.calls = status, content, 0

        def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
            self.calls += 1
            assert headers["User-Agent"].startswith("population-etl-toolbox")
            return httpx.Response(
                self.status, content=self.content, request=httpx.Request("GET", url)
            )

    refused = Answer(403, b"denied")
    with pytest.raises(NyfedHhdcFetchError) as error:
        fetch_file(hhdc.REPORT, config=CONFIG, client=refused)
    assert (error.value.code, refused.calls) == ("non_retryable_http", 1)
    # The state address never answers "not posted": a 404 there is a failure.
    missing_state = Answer(404, b"gone")
    with pytest.raises(NyfedHhdcFetchError) as error:
        fetch_file(STATE_WORKBOOK, config=CONFIG, client=missing_state)
    assert not isinstance(error.value, NotPublished)
    with pytest.raises(NyfedHhdcPayloadError):
        fetch_file(
            STATE_WORKBOOK, config=CONFIG, client=Answer(200, b"<html>moved</html>")
        )
    busy = Answer(503, b"busy")
    with pytest.raises(NyfedHhdcFetchError) as error:
        fetch_file(
            STATE_WORKBOOK, config=CONFIG, client=busy, sleep=lambda _seconds: None
        )
    assert (error.value.code, busy.calls) == ("retry_exhausted", 2)
