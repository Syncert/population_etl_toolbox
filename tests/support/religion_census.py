"""Shared seeding and cleanup for religion census database tests.

The checked-in fixtures under ``tests/fixtures/religion_census`` are ARDA's
1952-1990 files read on 2026-12-03 (see ``SOURCE_NOTES.md``): each Stata file
keeps its header and every variable, cut to Wisconsin and to Dane and Adams
counties, with its codebook as published.

ASARB does not allow its 2000, 2010 and 2020 studies to be reposted without
permission and this repository is public, so nothing of those files is
checked in. Tests register their own studies instead (``TEST_STUDIES``):
the eight served 1952-1990 studies; a stand-in held study, the 1990 state
file registered again as awaiting permission; and the 2020 workbook layout,
answered by two small workbooks built here with made-up groups and figures.
A scripted HTTP client answers each GET by its URL. Every database test
exercises the capture, replay and publication code production runs.
"""

from __future__ import annotations

import dataclasses
import io
import zipfile
from collections.abc import Callable
from pathlib import Path
from uuid import UUID
from xml.sax.saxutils import escape

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.religion_census.capture import capture_release
from data_ingestion_toolbox.religion_census.config import (
    SOURCE_CODE,
    ReligionCensusConfig,
)
from data_ingestion_toolbox.religion_census import registry
from data_ingestion_toolbox.religion_census.registry import (
    AWAITING_PERMISSION,
    SERVED,
    STUDIES,
    USRC_GROUP_SHEETS,
    USRC_SUMMARY_SHEETS,
    RegisteredFile,
    Study,
)
from data_ingestion_toolbox.religion_census.silver_religion_census.load import (
    publish_release,
    replay_release,
)
from tests.support.warehouse_scope import (
    delete_capture_graph,
    delete_harvested_glossary_rows,
    glossary_registration_exists,
    source_run_ids,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/religion_census"


HELD_STUDY_KEY = "held_cms1990_state"
_HELD_BASE = "https://fixtures.invalid/religion_census/held"


def _held_stand_in() -> Study:
    """The 1990 state file registered again as a study awaiting permission."""
    source = registry.study("cms1990_state")
    return dataclasses.replace(
        source,
        study_key=HELD_STUDY_KEY,
        publication=AWAITING_PERMISSION,
        files=(
            RegisteredFile("HELD90ST:dta", f"{_HELD_BASE}/CMS90ST.dta", "dta", None),
            RegisteredFile(
                "HELD90ST:codebook",
                f"{_HELD_BASE}/CMS90ST_codebook.txt",
                "codebook",
                None,
            ),
        ),
    )


#: The studies a test release reads: never a 2000-2020 ARDA file.
TEST_STUDIES: tuple[Study, ...] = (
    *(s for s in STUDIES if s.publication == SERVED),
    _held_stand_in(),
    registry.study("usrc2020"),
)
TEST_FILES: tuple[RegisteredFile, ...] = tuple(f for s in TEST_STUDIES for f in s.files)


def _cell(reference: str, kind: str, value: str) -> str:
    if kind == "number":
        return f'<c r="{reference}"><v>{value}</v></c>'
    return f'<c r="{reference}" t="inlineStr"><is><t>{escape(value)}</t></is></c>'


def _column_name(number: int) -> str:
    name = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        name = chr(65 + remainder) + name
    return name


def write_workbook(sheets: list[tuple[str, list[dict[int, tuple[str, str]]]]]) -> bytes:
    main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    package = "http://schemas.openxmlformats.org/package/2006/relationships"
    members: dict[str, str] = {
        "[Content_Types].xml": (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            + "".join(
                f'<Override PartName="/xl/worksheets/sheet{i}.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
                for i in range(1, len(sheets) + 1)
            )
            + "</Types>"
        ),
        "_rels/.rels": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="{package}">'
            f'<Relationship Id="rId1" Type="{rel}/officeDocument" Target="xl/workbook.xml"/>'
            "</Relationships>"
        ),
        "xl/workbook.xml": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><workbook xmlns="{main}" xmlns:r="{rel}"><sheets>'
            + "".join(
                f'<sheet name="{escape(name)}" sheetId="{i}" r:id="rId{i}"/>'
                for i, (name, _rows) in enumerate(sheets, start=1)
            )
            + "</sheets></workbook>"
        ),
        "xl/_rels/workbook.xml.rels": (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="{package}">'
            + "".join(
                f'<Relationship Id="rId{i}" Type="{rel}/worksheet" Target="worksheets/sheet{i}.xml"/>'
                for i in range(1, len(sheets) + 1)
            )
            + "</Relationships>"
        ),
    }
    for i, (_name, rows) in enumerate(sheets, start=1):
        body = "".join(
            f'<row r="{r}">'
            + "".join(
                _cell(f"{_column_name(column)}{r}", kind, value)
                for column, (kind, value) in sorted(cells.items())
            )
            + "</row>"
            for r, cells in enumerate(rows, start=1)
        )
        members[f"xl/worksheets/sheet{i}.xml"] = (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            f'<worksheet xmlns="{main}"><sheetData>{body}</sheetData></worksheet>'
        )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
        for name, text in members.items():
            bundle.writestr(
                zipfile.ZipInfo(name, date_time=(2026, 12, 3, 0, 0, 0)),
                text.encode("utf-8"),
            )
    return buffer.getvalue()


_SUMMARY_FIGURES = [
    "2020 Population",
    "Congregations",
    "Adherents",
    "Congregations per 100,000 Population",
    "Adherents as % of Population",
]
_GROUP_FIGURES = [
    "Congregations",
    "Adherents",
    "Adherents as % of Total Adherents",
    "Adherents as % of Population",
]
#: Made-up groups: 901 reports adherents, 902 congregations only.
_GROUPS = (("901", "Test Fellowship"), ("902", "Test Congregations-Only Body"))


def _text(value: str) -> tuple[str, str]:
    return ("text", value)


def _number(value: float) -> tuple[str, str]:
    return ("number", str(value))


def _row(values: list[tuple[str, str]]) -> dict[int, tuple[str, str]]:
    return dict(enumerate(values, start=1))


def _summary(area: list[tuple[str, str]], base: int) -> list[tuple[str, str]]:
    return area + [
        _number(base * 10),
        _number(base // 100),
        _number(base * 5),
        _number(123.45),
        _number(0.5),
    ]


def _group(area: list[tuple[str, str]], code: str, base: int) -> list[tuple[str, str]]:
    name = dict(_GROUPS)[code]
    if code == "902":
        figures = [_number(base // 500), _text(""), _text(""), _text("")]
    else:
        figures = [_number(base // 200), _number(base), _number(0.25), _number(0.1)]
    return [*area, _text(code), _text(name), *figures]


def usrc_test_workbooks() -> tuple[bytes, bytes]:
    """The 2020 summaries and group-detail layout, with made-up figures."""
    nation: list[tuple[str, str]] = []
    state = [_text("55"), _text("Wisconsin")]
    county = [_text("55025"), _text("Wisconsin"), _text("Dane County")]
    totals = [_text("Totals")]
    summaries = [
        (
            USRC_SUMMARY_SHEETS[0][1],
            [
                _row([_text(h) for h in _SUMMARY_FIGURES]),
                _row(_summary(nation, 100_000)),
            ],
        ),
        (
            USRC_SUMMARY_SHEETS[1][1],
            [
                _row(
                    [_text("State Code"), _text("State Name")]
                    + [_text(h) for h in _SUMMARY_FIGURES]
                ),
                _row(_summary(state, 40_000)),
                _row(_summary(totals + [_text("")], 40_000)),
            ],
        ),
        (
            USRC_SUMMARY_SHEETS[2][1],
            [
                _row(
                    [_text("FIPS"), _text("State Name"), _text("County Name")]
                    + [_text(h) for h in _SUMMARY_FIGURES]
                ),
                _row(_summary(county, 8_000)),
                _row(_summary(totals + [_text(""), _text("")], 8_000)),
            ],
        ),
    ]
    group_headers = [_text("Group Code"), _text("Group Name")] + [
        _text(h) for h in _GROUP_FIGURES
    ]
    groups = [
        (
            USRC_GROUP_SHEETS[0][1],
            [_row(group_headers)]
            + [_row(_group(nation, code, 50_000)) for code, _ in _GROUPS],
        ),
        (
            USRC_GROUP_SHEETS[1][1],
            [_row([_text("StateCode"), _text("State Name"), *group_headers])]
            + [_row(_group(state, code, 20_000)) for code, _ in _GROUPS],
        ),
        (
            USRC_GROUP_SHEETS[2][1],
            [
                _row(
                    [
                        _text("FIPS"),
                        _text("State Name"),
                        _text("County Name"),
                        *group_headers,
                    ]
                )
            ]
            + [_row(_group(county, code, 4_000)) for code, _ in _GROUPS],
        ),
    ]
    return write_workbook(summaries), write_workbook(groups)


def _fixture_name(file_key: str) -> str:
    stem, kind = file_key.split(":", 1)
    if stem == "HELD90ST":
        stem = "CMS90ST"
    return f"{stem}.dta" if kind == "dta" else f"{stem}_codebook.txt"


def _answers() -> dict[str, bytes]:
    summaries, group_detail = usrc_test_workbooks()
    answers: dict[str, bytes] = {}
    for registered in TEST_FILES:
        if registered.file_key == "usrc2020:summaries":
            answers[registered.url] = summaries
        elif registered.file_key == "usrc2020:group_detail":
            answers[registered.url] = group_detail
        else:
            answers[registered.url] = (
                FIXTURE_DIR / _fixture_name(registered.file_key)
            ).read_bytes()
    return answers


SILVER_TABLES: tuple[str, ...] = (
    "silver_religion_census.figure",
    "silver_religion_census.quarantine",
    "silver_religion_census.area",
    "silver_religion_census.study_group",
    "silver_religion_census.study",
    "silver_religion_census.dim_measure",
)


def fixture_bytes(name: str) -> bytes:
    return (FIXTURE_DIR / name).read_bytes()


def url_of(file_key: str) -> str:
    return next(f.url for f in TEST_FILES if f.file_key == file_key)


def use_test_studies(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make capture and replay read ``TEST_STUDIES``, as production reads STUDIES."""
    monkeypatch.setattr(registry, "STUDIES", TEST_STUDIES)
    monkeypatch.setattr(registry, "FILES", TEST_FILES)


class FixtureClient:
    """Answers each GET by its URL; ``overrides`` maps a URL to bytes served instead."""

    def __init__(self, overrides: dict[str, bytes] | None = None) -> None:
        self.overrides = dict(overrides or {})
        self.answers = _answers()
        self.calls: list[str] = []

    def get(self, url: str, *, headers: dict[str, str] | None = None) -> httpx.Response:
        self.calls.append(url)
        request = httpx.Request("GET", url)
        if url in self.overrides:
            return httpx.Response(200, content=self.overrides[url], request=request)
        if url in self.answers:
            return httpx.Response(200, content=self.answers[url], request=request)
        return httpx.Response(404, content=b"<html>not found</html>", request=request)

    def close(self) -> None:
        return None


def config() -> ReligionCensusConfig:
    return ReligionCensusConfig(min_spacing_seconds=0, max_attempts=1)


def load_release(
    connection_factory: Callable[[], connection],
    *,
    client: FixtureClient | None = None,
) -> tuple[UUID | None, int, int]:
    """Capture, replay and publish as the DAG does: (release, changed, published)."""
    release_id = capture_release(
        connection_factory,
        config=config(),
        client=client or FixtureClient(),
        sleep=lambda _seconds: None,
    )
    if release_id is None:
        return None, 0, 0
    changed = replay_release(connection_factory, release_id=release_id)
    published = publish_release(connection_factory, release_id=release_id)
    return release_id, changed, published


def cleanup_religion_census(cursor) -> None:  # noqa: ANN001
    """Delete every religion census row (tables in foreign-key order)."""
    for table in SILVER_TABLES:
        cursor.execute(f"DELETE FROM {table}")
    cursor.execute("DELETE FROM control.religion_census_file")
    cursor.execute("DELETE FROM control.religion_census_release")


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Register the test studies, and remove all religion census state and its
    harvested catalog after the test."""
    use_test_studies(request.getfixturevalue("monkeypatch"))
    baseline = source_run_ids(connection_factory, SOURCE_CODE)
    preexisting_glossary = glossary_registration_exists(connection_factory, SOURCE_CODE)

    def run() -> None:
        owned = sorted(source_run_ids(connection_factory, SOURCE_CODE) - baseline)
        database_connection = connection_factory()
        try:
            with database_connection.cursor() as cursor:
                delete_harvested_glossary_rows(
                    cursor, SOURCE_CODE, preexisting=preexisting_glossary
                )
                cursor.execute(
                    "DELETE FROM control.publisher_ready_event WHERE source_code = %s",
                    (SOURCE_CODE,),
                )
                cleanup_religion_census(cursor)
                delete_capture_graph(cursor, owned)
            database_connection.commit()
        except BaseException:
            database_connection.rollback()
            raise
        finally:
            database_connection.close()

    request.addfinalizer(run)
    return connection_factory


__all__ = [
    "HELD_STUDY_KEY",
    "TEST_STUDIES",
    "FixtureClient",
    "cleanup_religion_census",
    "fixture_bytes",
    "load_release",
    "reviewed_warehouse",
    "url_of",
    "use_test_studies",
    "usrc_test_workbooks",
]
