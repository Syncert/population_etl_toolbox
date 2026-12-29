"""Shared fixtures, seeding and cleanup for the MEPS employer premium tests.

The checked-in files under ``tests/fixtures/ahrq_meps_ic`` are AHRQ's own
tables (``SOURCE_NOTES.md``), played through the adapter's own capture path by
a scripted HTTP client. ``table_page`` and ``place_workbook`` write files of
the same layouts with made-up figures.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from uuid import UUID

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.ahrq_meps_ic.capture import capture_file
from data_ingestion_toolbox.ahrq_meps_ic.config import SOURCE_CODE, AhrqMepsIcConfig
from data_ingestion_toolbox.ahrq_meps_ic.measures import Measure, measures_for_year
from data_ingestion_toolbox.ahrq_meps_ic.registry import (
    PLACES,
    REGISTERED_FILES,
    STATES,
    Place,
    TablePage,
    get_file,
)
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.load import (
    publish_run,
    replay_run,
)
from data_ingestion_toolbox.ahrq_meps_ic.silver_ahrq_meps_ic.parse import COLUMNS
from tests.support.capture_seed import delete_geography, seed_geography
from tests.support.dol_childcare import build_workbook
from tests.support.warehouse_scope import (
    delete_capture_graph,
    delete_harvested_glossary_rows,
    glossary_registration_exists,
    source_run_ids,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = REPOSITORY_ROOT / "tests/fixtures/ahrq_meps_ic"

NATION = "us:1"
WISCONSIN = "state:55"
WYOMING = "state:56"
VERMONT = "state:50"

#: Every registered file with a fixture, by registry key.
FIXTURE_FILES: tuple[str, ...] = tuple(
    item.key for item in REGISTERED_FILES if (FIXTURE_DIR / item.path).is_file()
)

SILVER_TABLES: tuple[str, ...] = (
    "silver_ahrq_meps_ic.fact_figure",
    "silver_ahrq_meps_ic.figure_place",
    "silver_ahrq_meps_ic.quarantine",
)


def fixture_bytes(key: str) -> bytes:
    return (FIXTURE_DIR / get_file(key).path).read_bytes()


def _title(measure: Measure) -> str:
    return (
        f"{measure.title_start} for {measure.coverage_word} coverage at "
        "private-sector establishments"
    )


def _text(measure: Measure) -> str:
    return "20.0%" if measure.unit == "percent" else "1,000"


def table_page(
    year: int,
    measure: Measure,
    values: Mapping[str, str] | None = None,
    *,
    errors: Mapping[str, str] | None = None,
) -> bytes:
    """One table of one year: place name -> the Total column's text."""
    shown = (
        dict(values)
        if values is not None
        else {place.name: _text(measure) for place in PLACES}
    )
    error_text = "1.0%" if measure.unit == "percent" else "10.00"
    stated = errors if errors is not None else dict.fromkeys(shown, error_text)

    def table(title: str, cells: Mapping[str, str]) -> str:
        lines = [[title], ["Division and State", *COLUMNS], ["Pacific:"]]
        lines += [[name, text, *["--"] * 7] for name, text in cells.items()]
        return "".join(
            "<tr>" + "".join(f"<td>{cell}</td>" for cell in line) + "</tr>"
            for line in lines
        )

    number = f"Table {measure.table_number}({year})"
    ending = f"by firm size and State: United States, {year}"
    text = _title(measure)
    return (
        "<html><body><table>"
        + table(f"{number} {text} {ending}", shown)
        + table(f"{number} Standard error for {text} {ending}", stated)
        + "</table></body></html>"
    ).encode()


def place_workbook(
    year: int, place: Place, values: Mapping[str, str] | None = None
) -> bytes:
    """One place's tables: measure -> the Total column's text."""
    rows: list[list[object]] = [
        [f"Table II. State of {place.name}, private-sector data by firm size, {year}"],
        [
            "Table No.",
            "Table Description",
            *COLUMNS,
            *(f"Std. Err. {name}" for name in COLUMNS),
        ],
    ]
    for measure in measures_for_year(year):
        value = (values or {}).get(measure.metric_key, _text(measure))
        error = "1.0%" if measure.unit == "percent" else "10.00"
        rows.append(
            [
                measure.table_number,
                _title(measure),
                f"{value}\xa0",
                *["suppressed"] * 7,
                "suppressed" if value == "suppressed" else error,
                *["suppressed"] * 7,
            ]
        )
    return build_workbook(rows, sheet="Table II")


class FixtureClient:
    """Answers each file with an override or its fixture; 404 otherwise.

    With ``fill`` a registered file without a fixture answers with a made-up
    one of its own layout, year and place.
    """

    def __init__(
        self, overrides: dict[str, bytes] | None = None, *, fill: bool = False
    ) -> None:
        self.overrides = dict(overrides or {})
        self.fill = fill
        self._made: dict[str, bytes] = {}

    def _content(self, url: str) -> bytes | None:
        item = next(entry for entry in REGISTERED_FILES if entry.url == url)
        if item.key in self.overrides:
            return self.overrides[item.key]
        if (FIXTURE_DIR / item.path).is_file():
            return fixture_bytes(item.key)
        if not self.fill:
            return None
        if item.key not in self._made:
            # Kept, because a workbook written twice differs in its timestamps.
            self._made[item.key] = (
                table_page(item.year, item.measure)
                if isinstance(item, TablePage)
                else place_workbook(item.year, item.place)
            )
        return self._made[item.key]

    def get(self, url: str, *, headers: dict[str, str]) -> httpx.Response:
        content = self._content(url)
        return httpx.Response(
            404 if content is None else 200,
            content=content or b"not found",
            request=httpx.Request("GET", url),
        )

    def close(self) -> None:
        return None


def run_file(
    connection_factory: Callable[[], connection],
    key: str,
    *,
    client: FixtureClient | None = None,
) -> tuple[UUID, int, int]:
    """Capture, replay and publish one file; return (run, figures, published)."""
    run_id, _capture = capture_file(
        connection_factory,
        get_file(key),
        config=AhrqMepsIcConfig(min_spacing_seconds=0, max_attempts=1),
        client=client or FixtureClient(),
    )
    figures = replay_run(connection_factory, run_id=run_id)
    published = publish_run(connection_factory, run_id=run_id)
    return run_id, figures, published


def reviewed_warehouse(
    connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    """Seed the nation and every state; remove all MEPS state afterwards."""
    tracked = [place.geo_id for place in PLACES]
    reader = connection_factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(
                "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
                (tracked,),
            )
            preexisting = {row[0] for row in cursor.fetchall()}
    finally:
        reader.close()
    preexisting_glossary = glossary_registration_exists(connection_factory, SOURCE_CODE)
    baseline = source_run_ids(connection_factory, SOURCE_CODE)

    def cleanup() -> None:
        owned_runs = sorted(source_run_ids(connection_factory, SOURCE_CODE) - baseline)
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
                for table in SILVER_TABLES:
                    cursor.execute(f"DELETE FROM {table}")
                cursor.execute("DELETE FROM control.ahrq_meps_ic_file")
                delete_capture_graph(cursor, owned_runs)
                for geo_id in sorted(set(tracked) - preexisting):
                    delete_geography(cursor, geo_id)
            database_connection.commit()
        except BaseException:
            database_connection.rollback()
            raise
        finally:
            database_connection.close()

    request.addfinalizer(cleanup)
    writer = connection_factory()
    try:
        with writer.cursor() as cursor:
            if NATION not in preexisting:
                seed_geography(
                    cursor, geo_type="nation", vintage=2023, name="United States"
                )
            for place in STATES:
                if place.geo_id not in preexisting:
                    seed_geography(
                        cursor,
                        geo_type="state",
                        state_fips=place.geo_id[-2:],
                        vintage=2023,
                        name=place.name,
                    )
        writer.commit()
    except BaseException:
        writer.rollback()
        raise
    finally:
        writer.close()
    return connection_factory
