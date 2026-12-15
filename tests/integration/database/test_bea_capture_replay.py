"""Real PostgreSQL BEA regional accounts capture-to-gold contract.

Covers: ETL-058
"""

from __future__ import annotations

import dataclasses
import io
import zipfile
from collections.abc import Callable

import httpx
import pytest
from psycopg2.extensions import connection

from data_ingestion_toolbox.bea import registry
from data_ingestion_toolbox.bea.schema import REQUIRED_RELATIONS, ensure_bea_schema
from data_ingestion_toolbox.glossary.harvest import (
    Publisher,
    harvest_publisher,
    process_pending_events,
)
from data_ingestion_toolbox.quality.sources import bea_table_reconciliation
from tests.support import bea

pytestmark = [pytest.mark.integration, pytest.mark.database]


@pytest.fixture
def bea_warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return bea.reviewed_warehouse(postgres_connection_factory, request)


def _rows(
    factory: Callable[[], connection], sql: str, parameters: tuple | None = None
) -> list[tuple]:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(sql, parameters)
            return list(cursor.fetchall())
    finally:
        reader.close()


def _rezip(code: str, transform) -> bytes:
    source = zipfile.ZipFile(io.BytesIO(bea.fixture_bytes(code)))
    name = source.namelist()[0]
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as target:
        target.writestr(name, transform(source.read(name)))
    return out.getvalue()


def test_tables_reach_gold_with_release_dates_and_dollar_bases(bea_warehouse) -> None:
    """Covers: ETL-058 — income and GDP lines at three grains, by release."""
    factory = bea_warehouse
    for code in ("CAINC1", "CAGDP1", "CAGDP2"):
        _run, facts, published = bea.run_to_gold(factory, code)
        assert facts > 0 and published == 1
    kent = _rows(
        factory,
        """
        SELECT metric_key, value::TEXT, unit, dollar_basis, release_key, geo_level
        FROM gold_bea.observation_latest
        WHERE geo_id = 'state:10|county:001' AND year = 2024 AND metric_key IN ('CAINC1:3', 'CAGDP1:1', 'CAGDP1:3')
        ORDER BY metric_key
        """,
    )
    assert kent == [
        (
            "CAGDP1:1",
            "9069233",
            "Thousands of chained 2017 dollars",
            "chained_dollars",
            "2026-02-05",
            "COUNTY",
        ),
        (
            "CAGDP1:3",
            "11652246",
            "Thousands of dollars",
            "current_dollars",
            "2026-02-05",
            "COUNTY",
        ),
        (
            "CAINC1:3",
            "55474",
            "Dollars",
            "per_capita_current_dollars",
            "2026-02-05",
            "COUNTY",
        ),
    ]
    withheld = _rows(
        factory,
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE value IS NULL) FROM gold_bea.observation_latest WHERE value_status = 'withheld'",
    )
    assert withheld[0][0] > 0 and withheld[0][0] == withheld[0][1]
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM gold_bea.observation_latest WHERE geo_id LIKE 'state:51|county:9%' OR geo_id LIKE 'state:98%'",
    ) == [(0,)]


def test_the_publisher_names_each_line_with_its_unit_and_harvests(
    bea_warehouse,
) -> None:
    """Covers: ETL-058 — one metric per table and line; chained and current differ."""
    factory = bea_warehouse
    bea.run_to_gold(factory, "CAINC1")
    bea.run_to_gold(factory, "CAGDP1")
    published = dict(
        _rows(
            factory,
            "SELECT source_object_key, metric_display_name FROM gold_bea.metric_publisher",
        )
    )
    assert set(published) == {
        "CAINC1:1",
        "CAINC1:2",
        "CAINC1:3",
        "CAGDP1:1",
        "CAGDP1:3",
    }
    assert "chained 2017 dollars" in published["CAGDP1:1"]
    assert "chained" not in published["CAGDP1:3"]
    grains = _rows(
        factory, "SELECT DISTINCT valid_geo_grains FROM gold_bea.metric_publisher"
    )
    assert grains == [(["COUNTY", "NATIONAL", "STATE"],)]
    assert harvest_publisher(factory, Publisher("gold_bea")) > 0
    assert process_pending_events(factory) >= 1
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM gold_glossary.dim_metric WHERE source_code = 'BEA'",
    ) == [(5,)]


def test_a_rerun_adds_nothing_and_a_new_release_is_kept_beside_the_old(
    bea_warehouse,
) -> None:
    """Covers: ETL-058 — the same bytes are recorded unchanged and add no row; a revised release is a second row."""
    factory = bea_warehouse
    first, _f, _p = bea.run_to_gold(factory, "CAINC1")
    facts_before = _rows(factory, "SELECT COUNT(*) FROM silver_bea.fact_observation")
    second, facts, published = bea.run_to_gold(factory, "CAINC1")
    assert (facts, published) == (0, 0)
    assert _rows(
        factory,
        "SELECT status FROM control.bea_table_capture WHERE run_id = %s",
        (str(second),),
    ) == [("unchanged",)]
    assert (
        _rows(factory, "SELECT COUNT(*) FROM silver_bea.fact_observation")
        == facts_before
    )
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM silver_bea.observation_revision WHERE run_id = %s",
        (str(second),),
    ) == [(0,)]
    count = _rows(factory, "SELECT COUNT(*) FROM gold_bea.observation_latest")

    def revise(content: bytes) -> bytes:
        content = content.replace(
            b"Last updated: February 5, 2026", b"Last updated: November 19, 2026"
        )
        return content.replace(b",55474", b",55500")

    third, _f, _p = bea.run_to_gold(
        factory,
        "CAINC1",
        client=bea.FixtureClient(
            {"CAINC1": httpx.Response(200, content=_rezip("CAINC1", revise))}
        ),
    )
    history = _rows(
        factory,
        """
        SELECT revision.value::TEXT, revision.release_key, capture.payload_checksum, revision.run_id::TEXT
        FROM gold_bea.observation_revision AS revision
        JOIN raw_capture.response_capture AS capture ON capture.capture_id = revision.capture_id
        WHERE revision.metric_key = 'CAINC1:3' AND revision.geo_id = 'state:10|county:001' AND revision.year = 2024
        ORDER BY revision.retrieved_at
        """,
    )
    assert [row[3] for row in history] == [str(first), str(third)]
    assert history[0][2] != history[1][2]
    assert [row[1] for row in history] == ["2026-02-05", "2026-11-19"]
    assert _rows(
        factory,
        """
        SELECT value::TEXT, release_key FROM gold_bea.observation_latest
        WHERE metric_key = 'CAINC1:3' AND geo_id = 'state:10|county:001' AND year = 2024
        """,
    ) == [("55500", "2026-11-19")]
    assert _rows(factory, "SELECT COUNT(*) FROM gold_bea.observation_latest") == count


def test_a_malformed_file_is_quarantined_and_the_ledger_rule_runs(
    bea_warehouse,
) -> None:
    """Covers: ETL-058 — a refused file is held back; DQ-BEA-002 passes, then catches a loss."""
    factory = bea_warehouse

    def outcome():
        reader = factory()
        try:
            with reader.cursor() as cursor:
                return bea_table_reconciliation(cursor, {})[0]
        finally:
            reader.close()

    assert outcome().result == "not_applicable"
    no_release = _rezip(
        "CAINC1", lambda content: content.replace(b"Last updated:", b"Updated:")
    )
    run_id, facts, published = bea.run_to_gold(
        factory,
        "CAINC1",
        client=bea.FixtureClient({"CAINC1": httpx.Response(200, content=no_release)}),
    )
    assert (facts, published) == (0, 0)
    assert _rows(
        factory,
        "SELECT status FROM control.bea_table_capture WHERE run_id = %s",
        (str(run_id),),
    ) == [("quarantined",)]
    assert _rows(
        factory,
        "SELECT error_code FROM silver_bea.observation_quarantine WHERE run_id = %s",
        (str(run_id),),
    ) == [("release_date_missing",)]
    bea.run_to_gold(factory, "CAGDP1")
    passed = outcome()
    assert (passed.result, passed.observed_count) == ("pass", 0)
    writer = factory()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "DELETE FROM silver_bea.fact_observation WHERE geo_id = 'state:10|county:001'"
            )
            cursor.execute(
                "DELETE FROM silver_bea.observation_revision WHERE geo_id = 'state:10|county:001'"
            )
        writer.commit()
    finally:
        writer.close()
    failed = outcome()
    assert (failed.result, failed.observed_count) == ("fail", 1)

    class _Hook:
        def get_conn(self) -> connection:
            return factory()

    ensure_bea_schema(_Hook())
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM unnest(%s::TEXT[]) AS name WHERE to_regclass(name) IS NOT NULL",
        (list(REQUIRED_RELATIONS),),
    ) == [(len(REQUIRED_RELATIONS),)]


def test_a_line_registered_after_its_file_was_read_is_loaded_from_that_capture(
    bea_warehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers: ETL-058 — an unchanged file still yields a newly registered line, once, under its capture.

    OFFICE_LAB, 2026-11-06: CAINC4 line 46 (dividends, interest and rent) was
    registered after CAINC4.zip was first loaded. Every weekly read since
    matched the published bytes and replayed nothing, so the line never
    loaded and the income-sources card stayed empty.
    """
    factory = bea_warehouse
    full = registry.get_table("CAINC4")
    narrowed = dataclasses.replace(
        full, lines={line: basis for line, basis in full.lines.items() if line != "46"}
    )
    with monkeypatch.context() as patch:
        patch.setattr(
            registry,
            "TABLES",
            tuple(narrowed if t.code == "CAINC4" else t for t in registry.TABLES),
        )
        first, first_facts, _p = bea.run_to_gold(factory, "CAINC4")
    assert first_facts > 0
    line_rows = """
        SELECT line_code, COUNT(*), COUNT(DISTINCT capture_id)
        FROM silver_bea.fact_observation WHERE table_code = 'CAINC4'
        GROUP BY 1 ORDER BY 1
    """
    before = dict((line, count) for line, count, _c in _rows(factory, line_rows))
    assert "46" not in before
    # The first publication's event is harvested before the line is
    # registered, as on OFFICE_LAB: the catalog does not name it yet.
    process_pending_events(factory)
    catalog = (
        "SELECT COUNT(*) FROM gold_glossary.dim_metric "
        "WHERE metric_code = 'BEA:CAINC4:46'"
    )
    assert _rows(factory, catalog) == [(0,)]

    second, backfilled, _p = bea.run_to_gold(factory, "CAINC4")
    assert _rows(
        factory,
        "SELECT status FROM control.bea_table_capture WHERE run_id = %s",
        (str(second),),
    ) == [("unchanged",)]
    after = {
        line: (count, captures) for line, count, captures in _rows(factory, line_rows)
    }
    # Only the new line was added, under the published capture and its release.
    assert {
        line: count for line, (count, _c) in after.items() if line != "46"
    } == before
    assert after["46"][0] == backfilled > 0
    assert _rows(
        factory,
        """
        SELECT DISTINCT capture.run_id::TEXT, fact.release_date::TEXT
        FROM silver_bea.fact_observation AS fact
        JOIN control.bea_table_capture AS capture ON capture.capture_id = fact.capture_id
        WHERE fact.table_code = 'CAINC4' AND fact.line_code = '46'
        """,
    ) == [(str(first), "2026-02-05")]
    assert _rows(
        factory,
        "SELECT COUNT(*) > 0 FROM gold_bea.observation_latest WHERE metric_key = 'CAINC4:46'",
    ) == [(True,)]
    # The backfill moves no watermark, so it re-queues that watermark's event
    # rather than adding one the outbox would drop as a duplicate.
    assert process_pending_events(factory) == 1
    assert _rows(factory, catalog) == [(1,)]

    # The published capture now accounts for the new line's rows, so
    # DQ-BEA-002 still reconciles (it failed on OFFICE_LAB, 2026-11-07).
    assert _outcome(factory) == ("pass", 0)

    # Once loaded, the same bytes replay nothing again.
    _third, facts, _p = bea.run_to_gold(factory, "CAINC4")
    assert facts == 0


def _outcome(factory: Callable[[], connection]) -> tuple[str, int | None]:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            result = bea_table_reconciliation(cursor, {})[0]
            return result.result, result.observed_count
    finally:
        reader.close()


def test_a_count_left_behind_by_an_earlier_backfill_is_corrected_from_the_file(
    bea_warehouse,
) -> None:
    """Covers: ETL-058 — an unchanged run re-derives a published capture's stale in-scope count.

    OFFICE_LAB, 2026-11-08: CAINC4's published capture kept 9,471 in-scope
    rows while 12,628 were replayed under it, because the line-46 backfill
    predates the backfill raising the count. The next unchanged run re-parses
    the capture and records the registry's count; a matching count is left
    unwritten.
    """
    factory = bea_warehouse
    first, _facts, _p = bea.run_to_gold(factory, "CAINC4")
    scope = """
        SELECT in_scope_row_count, updated_at FROM control.bea_table_capture
        WHERE run_id = %s
    """
    ((true_scope, _u),) = _rows(factory, scope, (str(first),))
    writer = factory()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "UPDATE control.bea_table_capture SET in_scope_row_count = %s "
                "WHERE run_id = %s",
                (true_scope - 7, str(first)),
            )
        writer.commit()
    finally:
        writer.close()
    assert _outcome(factory) == ("fail", 1)

    _second, facts, _p = bea.run_to_gold(factory, "CAINC4")
    assert facts == 0
    ((corrected, corrected_at),) = _rows(factory, scope, (str(first),))
    assert corrected == true_scope
    assert _outcome(factory) == ("pass", 0)

    bea.run_to_gold(factory, "CAINC4")
    assert _rows(factory, scope, (str(first),)) == [(true_scope, corrected_at)]


def _revised_cainc1() -> bea.FixtureClient:
    def revise(content: bytes) -> bytes:
        content = content.replace(
            b"Last updated: February 5, 2026", b"Last updated: November 19, 2026"
        )
        return content.replace(b",55474", b",55500")

    return bea.FixtureClient(
        {"CAINC1": httpx.Response(200, content=_rezip("CAINC1", revise))}
    )


def _crash_mid_replay(
    factory: Callable[[], connection],
    client: bea.FixtureClient,
    monkeypatch: pytest.MonkeyPatch,
):
    """Capture CAINC1, then stop the process part-way through its replay.

    The capture commits before the replay starts; the replay's one
    transaction rolls back. That is what a stack restart mid-load leaves
    behind (CAINC5N on OFFICE_LAB, 2026-12-03): a run whose capture stays
    ``captured`` with nothing replayed under it.
    """
    from data_ingestion_toolbox.bea.capture import capture_table
    from data_ingestion_toolbox.bea.config import BeaConfig
    from data_ingestion_toolbox.bea.silver_bea import load

    run_id, _capture = capture_table(
        factory,
        registry.get_table("CAINC1"),
        config=BeaConfig(min_spacing_seconds=0, max_attempts=1),
        client=client,
    )

    def stopped(*_args, **_kwargs):
        raise KeyboardInterrupt("stack stopped mid-replay")

    with monkeypatch.context() as patch:
        patch.setattr(load, "parse_table", stopped)
        with pytest.raises(KeyboardInterrupt):
            load.replay_run(factory, run_id=run_id)
    return run_id


_CAPTURE_STATE = """
    SELECT status, superseded_by_run_id::TEXT FROM control.bea_table_capture
    WHERE run_id = %s
"""


def test_a_capture_a_crash_left_unreplayed_is_superseded_by_the_next_run(
    bea_warehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers: ETL-058 — a stopped replay leaves `captured`; the next published run supersedes it.

    OFFICE_LAB, 2026-12-03: the stack restarted while CAINC5N was replaying.
    Its capture stayed ``captured`` and DQ-BEA-002 failed every day after,
    although later runs loaded the table.
    """
    from data_ingestion_toolbox.bea.silver_bea.load import publish_run, replay_run

    factory = bea_warehouse
    first, _f, _p = bea.run_to_gold(factory, "CAINC1")
    orphan = _crash_mid_replay(factory, _revised_cainc1(), monkeypatch)
    assert _rows(factory, _CAPTURE_STATE, (str(orphan),)) == [("captured", None)]
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM silver_bea.observation_revision WHERE run_id = %s",
        (str(orphan),),
    ) == [(0,)]
    # Until a later run loads the table, the table owes a load.
    assert _outcome(factory) == ("fail", 1)

    # A refused file serves nothing, so it supersedes nothing.
    no_release = _rezip(
        "CAINC1", lambda content: content.replace(b"Last updated:", b"Updated:")
    )
    refused, _f, _p = bea.run_to_gold(
        factory,
        "CAINC1",
        client=bea.FixtureClient({"CAINC1": httpx.Response(200, content=no_release)}),
    )
    assert _rows(factory, _CAPTURE_STATE, (str(refused),)) == [("quarantined", None)]
    assert _rows(factory, _CAPTURE_STATE, (str(orphan),)) == [("captured", None)]
    assert _outcome(factory) == ("fail", 1)

    # The next good read of the table publishes and closes the orphan.
    third, facts, published = bea.run_to_gold(
        factory, "CAINC1", client=_revised_cainc1()
    )
    assert facts > 0 and published == 1
    assert _rows(factory, _CAPTURE_STATE, (str(orphan),)) == [
        ("superseded", str(third))
    ]
    assert _rows(factory, _CAPTURE_STATE, (str(first),)) == [("published", None)]
    assert _outcome(factory) == ("pass", 0)

    # Driving the orphan's own run again replays and publishes nothing.
    assert replay_run(factory, run_id=orphan) == 0
    assert publish_run(factory, run_id=orphan) == 0
    assert _rows(factory, _CAPTURE_STATE, (str(orphan),)) == [
        ("superseded", str(third))
    ]
    assert _rows(
        factory,
        "SELECT COUNT(*) FROM silver_bea.observation_revision WHERE run_id = %s",
        (str(orphan),),
    ) == [(0,)]

    # A superseded capture must name a later served run of its table.
    writer = factory()
    try:
        with writer.cursor() as cursor:
            cursor.execute(
                "UPDATE control.bea_table_capture SET superseded_by_run_id = %s "
                "WHERE run_id = %s",
                (str(refused), str(orphan)),
            )
        writer.commit()
    finally:
        writer.close()
    assert _outcome(factory) == ("fail", 1)


def test_an_unchanged_read_also_supersedes_a_capture_a_crash_left(
    bea_warehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers: ETL-058 — a later run that reads the served bytes closes the orphan too."""
    factory = bea_warehouse
    bea.run_to_gold(factory, "CAINC1")
    revised = _crash_mid_replay(factory, _revised_cainc1(), monkeypatch)
    assert _rows(factory, _CAPTURE_STATE, (str(revised),)) == [("captured", None)]
    assert _outcome(factory) == ("fail", 1)
    later, facts, published = bea.run_to_gold(factory, "CAINC1")
    assert (facts, published) == (0, 0)
    assert _rows(factory, _CAPTURE_STATE, (str(later),)) == [("unchanged", None)]
    assert _rows(factory, _CAPTURE_STATE, (str(revised),)) == [
        ("superseded", str(later))
    ]
    assert _outcome(factory) == ("pass", 0)
