"""Adversarial Return A fixtures for ETL-107, ETL-122 and DQ-FBI-016.

Covers: ETL-107, ETL-122

Written by an independent reviewer (Codex) against PR 446 at 8653db6 and
adapted to the branch head: ``_state_totals`` now takes the year's rows (the
``_state_totals`` helper below builds them with ``load._fact_rows``), two
lines of one agency with different figures stop the year
(``ReturnAConflictingLines``), and DQ-FBI-016 compares only whole CDE years.

These regressions use a reviewed fixture for the fictional Green Bay prefix.
"""

from __future__ import annotations

from dataclasses import replace
from uuid import uuid4
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, Mock
from uuid import UUID

import pytest

from data_ingestion_toolbox.fbi_ucr import schema
from data_ingestion_toolbox.fbi_ucr.registry import (
    STATE_CODE_CONTRACT,
    SUMMARIZED_VIOLENT_CRIME,
    FbiSubject,
)
from data_ingestion_toolbox.fbi_ucr.return_a import fetch, identity, load
from data_ingestion_toolbox.fbi_ucr.return_a.layout import (
    MONTH_LENGTH,
    ReturnARecord,
    iter_records,
)
from data_ingestion_toolbox.fbi_ucr.silver_fbi.agency import parse_agency_directory
from data_ingestion_toolbox.fbi_ucr.silver_fbi.offenses import (
    parse_summarized_observations,
)
from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up

from tests.support.return_a_identity import green_bay_owners, v2_suffix

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def reviewed_owners(monkeypatch):
    green_bay_owners(monkeypatch)


SAMPLE = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
)
CITY, CAMPUS = "WI00502", "WI00507"
DE_PERE, MADISON = "WI00501", "WI01308"
VIOLENT, PROPERTY = "return_a_violent_crime", "return_a_property_crime"


@pytest.fixture
def lines() -> dict[str, str]:
    return {
        line[3:10]: line
        for line in SAMPLE.read_text(encoding="latin-1").splitlines()
        if line
    }


def _field(line: str, start: int, value: str) -> str:
    """Replace a fixed-width field at its one-based layout position."""
    return line[: start - 1] + value + line[start - 1 + len(value) :]


def _records(year: int, *rows: str) -> list[ReturnARecord]:
    text = "\n".join(_field(row, 14, str(year)[-2:]) for row in rows)
    return list(iter_records(text))


def _shared(lines, year, *codes) -> list[ReturnARecord]:
    return _records(year, *(_field(lines[code], 4, CITY) for code in codes))


def _state_totals(records) -> dict[tuple[str, str], tuple[int, int, int, int]]:
    """(product, state) -> (lines, repeated lines, agencies, reported offenses)."""
    agencies = load._agencies(records)
    rows = load._fact_rows(
        agencies,
        {a.ori: (None, "agency_only") for a in agencies},
        year=records[0].data_year,
        release_key="2026-08-20",
        run_id=uuid4(),
        capture_id=uuid4(),
    )
    return {
        key: (t.lines, t.repeated_lines, len(t.agencies), t.reported_offenses)
        for key, t in load._state_totals(
            records, *rows, repeats=load._distinct_lines(records).repeats
        ).items()
    }


def _codes(records, directory=()) -> dict[str, str]:
    owners = identity.allocate(identity.seed(), occupied=directory)
    agencies = load._agencies(records, owners)
    assert len({a.ori for a in agencies}) == len(agencies) == len(records)
    return {a.agency_name: a.ori for a in agencies}


@pytest.mark.parametrize("population", [105521, 0], ids=["positive", "zero"])
def test_q1_reviewed_owner_wins_a_tie_in_each_file(lines, population):
    """Covers: ETL-107 — The reviewed owner keeps 00 even with no residents."""
    for code in (CITY, CAMPUS):
        lines[code] = _field(lines[code], 45, f"{population:09d}")
    for year, order in [(2022, (CITY, CAMPUS)), (2023, (CAMPUS, CITY))]:
        records = _shared(lines, year, *order)
        assert [r.population for r in records] == [population, population]
        assert _codes(records)["GREEN BAY"] == "WI0050200"


@pytest.mark.parametrize(
    "city,campus",
    [
        pytest.param(105521, 0, id="larger"),
        pytest.param(105521, 105521, id="tie"),
        pytest.param(0, 0, id="zero"),
    ],
)
def test_q1_reordering_does_not_transfer_the_keeper(lines, city, campus):
    """Covers: ETL-107 — An unchanged population and name should retain the same series next year."""
    lines[CITY] = _field(lines[CITY], 45, f"{city:09d}")
    lines[CAMPUS] = _field(lines[CAMPUS], 45, f"{campus:09d}")
    before = _codes(_shared(lines, 2022, CITY, CAMPUS))
    after = _codes(_shared(lines, 2023, CAMPUS, CITY))
    assert after["GREEN BAY"] == before["GREEN BAY"] == "WI0050200"


def test_q1_absent_keeper_does_not_transfer_its_history(lines):
    """Covers: ETL-107 — A campus still reporting alone must not inherit the city's past crimes."""
    before = _codes(_shared(lines, 2022, CITY, CAMPUS))
    after = _codes(_shared(lines, 2023, CAMPUS))
    assert after["UNIV OF WI: GREEN BAY"] == before["UNIV OF WI: GREEN BAY"]


def test_q2_clashing_names_get_distinct_codes_in_one_year(lines):
    """Covers: ETL-107 — The two real fixture names collide on ZM but both must load separately."""
    records = _shared(lines, 2022, CITY, DE_PERE, MADISON)
    assert [v2_suffix(r) for r in records[1:]] == ["ZM", "ZM"]
    codes = _codes(records)
    assert codes["GREEN BAY"] == "WI0050200"
    assert len(codes) == 3
    assert all(codes[r.agency_name].startswith("WI00502Z") for r in records[1:])


@pytest.mark.parametrize(
    "old,new",
    [
        ((DE_PERE, MADISON), (MADISON, DE_PERE)),
        ((DE_PERE, MADISON), (MADISON,)),
        ((MADISON,), (DE_PERE, MADISON)),
    ],
    ids=["reordered", "removed", "added"],
)
def test_q2_colliding_sibling_keeps_its_code_across_years(lines, old, new):
    """Covers: ETL-107 — Changing only a colliding peer's position or presence cannot renumber Madison."""
    before = _codes(_shared(lines, 2022, CITY, *old))
    after = _codes(_shared(lines, 2023, CITY, *new))
    assert after["UNIV OF WI: MADISON"] == before["UNIV OF WI: MADISON"]


def test_q2_marked_code_cannot_alias_a_directory_ori(lines, fbi_payload):
    """Covers: ETL-107 — A distinct, valid nine-character directory identity must remain separate."""
    directory = fbi_payload("agency_directory_WI")
    # Synthetic reservation, not a claim that this ORI has been issued.
    directory["BROWN"][0].update(ori="WI00502ZL", agency_name="OTHER POLICE")
    parsed = parse_agency_directory(
        directory, state_code="WI", slice_key="agency_directory:WI"
    )
    (existing,) = [row for row in parsed.agencies if row.agency_name == "OTHER POLICE"]
    assert existing.ori == "WI00502ZL"
    records = _shared(lines, 2023, CITY, CAMPUS)
    assert _codes(records)["UNIV OF WI: GREEN BAY"] == existing.ori
    codes = _codes(records, directory={row.ori for row in parsed.agencies})
    assert codes["UNIV OF WI: GREEN BAY"] != existing.ori


@pytest.mark.parametrize(
    "problem,message",
    [
        ("missing-year", "no stored Return A file for 2023"),
        ("wrong-key", "stored capture for 2023 is"),
        ("metadata", "checksum disagrees with ledger"),
        ("missing-blob", "capture not found"),
        ("corrupt-blob", "capture checksum mismatch"),
    ],
    ids=["missing-year", "wrong-key", "metadata", "missing-blob", "corrupt-blob"],
)
def test_q3_from_stored_fails_without_downloading(monkeypatch, problem, message):
    """Covers: ETL-107 — Exercise the CLI through real stored lookup and checksum verification."""
    download = Mock(side_effect=AssertionError("unexpected download"))
    monkeypatch.setattr(load, "fetch_year", download)
    monkeypatch.setattr(fetch, "fetch_year", download)
    monkeypatch.setattr(fetch, "_get", download)
    hook = MagicMock()
    monkeypatch.setattr(schema, "_get_hook", lambda: hook)
    monkeypatch.setattr(schema, "ensure_fbi_schema", Mock())
    monkeypatch.setattr(load, "CaptureControl", Mock())
    monkeypatch.setattr(load, "_ledger", Mock(return_value={}))
    monkeypatch.setattr(load, "_newest_county_added", Mock(return_value=None))
    # Added after 8653db6; its own query would take the first fetchone below.
    monkeypatch.setattr(load, "_loaded_since_published", Mock(return_value=False))
    standing = ("2026-08-20", date(2026, 8, 20), "published")
    monkeypatch.setattr(load, "_standing_release", Mock(return_value=standing))
    key = fetch.object_key(2022 if problem == "wrong-key" else 2023)
    capture = (
        UUID(int=1),
        key,
        200,
        {},
        "2026-08-20",
        "0" * 64,
        ("1" if problem == "metadata" else "0") * 64,
    )
    cursor = hook.get_conn.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [
        None if problem == "missing-year" else capture,
        None if problem == "missing-blob" else (b"damaged", "0" * 64),
    ]

    try:
        with pytest.raises(load.YearsFailed, match=message):
            load.main(["--from-stored", "--years", "2023", "--no-publish"])
    finally:
        download.assert_not_called()


def _counts(records) -> tuple[int, int, int, int]:
    totals = _state_totals(records)
    agencies = load._agencies(records)
    return (
        len(agencies),
        sum(r.population for r in agencies),
        totals[VIOLENT, "WI"][3],
        totals[PROPERTY, "WI"][3],
    )


def test_q5_nonadjacent_exact_repeat_counts_once(lines):
    """Covers: ETL-107 — An exact repeat must add no residents or crimes and spare the real sibling."""
    records = _shared(lines, 2023, CITY, CAMPUS, CITY)
    assert _counts(records) == (2, 105521, 410, 1636)
    # Three lines: two agencies and one exact repeat.
    assert _state_totals(records) == {
        (VIOLENT, "WI"): (3, 1, 2, 410),
        (PROPERTY, "WI"): (3, 1, 2, 1636),
    }


def test_q5_clearance_correction_cannot_double_offenses(lines):
    """Covers: ETL-107 — One disputed January clearance cannot establish another population or offense."""
    original = lines[CITY]
    assert original[602:607] == "00000"
    revised = _field(original, 603, "00001")
    records = _records(2023, original, revised)
    assert records[0].months[0].actual == records[1].months[0].actual
    # Two lines of one agency that disagree stop the year, so nothing doubles.
    with pytest.raises(load.ReturnAConflictingLines, match="WI00502 'GREEN BAY'"):
        _counts(records)


def test_q5_changed_month_count_is_not_an_exact_repeat(lines):
    """Covers: ETL-107 — Conflicting header evidence must survive exact deduplication for resolution."""
    records = _records(2023, lines[CITY], _field(lines[CITY], 42, "11"))
    assert [r.months_reported for r in records] == [12, 11]
    # Not dropped as a repeat: the year stops for a person to resolve.
    with pytest.raises(load.ReturnAConflictingLines):
        load._distinct_lines(records)


def _state_check(records, state, document):
    """Give DQ-FBI-016 the grouped rows returned by its published-release queries."""
    (year,) = {r.data_year for r in records}
    product = replace(
        SUMMARIZED_VIOLENT_CRIME, period_start=f"01-{year}", period_end=f"12-{year}"
    )
    subject = FbiSubject("state", state)
    parsed = parse_summarized_observations(
        document,
        product=product,
        release_key="2026-08-15",
        subject=subject,
        label=STATE_CODE_CONTRACT[state][0],
        slice_key=subject.slice_key,
    )
    assert not parsed.quarantined
    reported = {
        row.period: row.value
        for row in parsed.observations
        if row.measure_id == "V:offense:absolute_total"
        and row.value_status == "reported"
    }
    assert reported
    totals = [
        (product_id, code, year, *counts[:2], 0, *counts[2:])
        for (product_id, code), counts in _state_totals(records).items()
        if product_id == VIOLENT
    ]
    cursor = Mock()
    # The newest year's file and CDE dates (12-28): none recorded here.
    cursor.fetchone.return_value = (None,)
    # The SELECT groups reported values by state and year and keeps only
    # whole years (HAVING twelve months), so a partial year returns no row.
    # The database companion test runs that SQL against the partial
    # Wisconsin fixture itself.
    cursor.fetchall.side_effect = [
        [(VIOLENT, "2026-08-20"), (product.product_id, "2026-08-15")],
        [(year,)],
        totals,
        # The agency facts the year wrote, counted again (all there).
        [(VIOLENT, year, sum(t[6] for t in totals), sum(t[7] for t in totals))],
        [(state, year, sum(reported.values()))] if len(reported) == 12 else [],
        [],
    ]
    counts, sums, _ = fbi_return_a_agencies_add_up(cursor, {})
    assert counts.result == "pass"
    cde_query = cursor.execute.call_args_list[4].args
    assert "HAVING COUNT(DISTINCT period_start) = 12" in cde_query[0]
    assert cde_query[1][:3] == (
        "summarized_violent_crime",
        ["2026-08-15"],
        "V:offense:absolute_total",
    )
    return sums


def _summary(state, year, monthly):
    """Synthetic summarized response with distinct rate and clearance series."""
    label = STATE_CODE_CONTRACT[state][0]
    offenses = {f"{i:02d}-{year}": value for i, value in enumerate(monthly, 1)}
    return {
        "offenses": {
            "actuals": {
                f"{label} Offenses": offenses,
                f"{label} Clearances": dict.fromkeys(offenses, 1),
            },
            "rates": {
                f"{label} Offenses": dict.fromkeys(offenses, 31),
                f"{label} Clearances": dict.fromkeys(offenses, 2),
            },
        }
    }


def test_q6_six_matching_months_cannot_disagree_with_a_full_year(lines, fbi_payload):
    """Covers: ETL-107 — Every comparable month agrees, so a shorter CDE window cannot imply a gap."""
    cde = fbi_payload("summarized_state_WI_V")
    published = cde["offenses"]["actuals"]["Wisconsin Offenses"]
    half = [published[f"{month:02d}-2023"] for month in range(1, 7)]
    # Put each count in one violent component and zero the others. Repeat
    # January-June in the second half, for which the CDE fixture is silent.
    line = lines[CITY]
    for index, value in enumerate(half * 2):
        line = _field(line, 463 + index * MONTH_LENGTH, f"{value:05d}" + "0" * 135)
    records = _records(2023, line)
    assert _state_totals(records)[VIOLENT, "WI"][3] == 17484
    sums = _state_check(records, "WI", cde)
    assert sums.result in ("not_applicable", "pass"), sums.evidence


@pytest.mark.parametrize("year", [2021, 2023])
def test_q6_incident_based_year_uses_converted_summary_counts(lines, year):
    """Covers: ETL-107 — The three converted Texas agencies must agree with monthly SRS equivalents."""
    # Re-date the same NIBRS-converted fixture to exercise both years. The
    # oracle sums Travis, Austin and Manor once each, including multi-county Austin.
    records = _records(year, lines["TX22700"], lines["TX22701"], lines["TX22702"])
    monthly = [497, 487, 577, 466, 516, 506, 535, 568, 487, 475, 437, 462]
    assert _state_totals(records)[VIOLENT, "TX"] == (3, 0, 3, sum(monthly))
    sums = _state_check(records, "TX", _summary("TX", year, monthly))
    assert sums.result == "pass"


@pytest.mark.parametrize("prefix", ["NE", "NB"])
def test_q6_nebraska_discrepancy_is_not_silently_skipped(lines, prefix):
    """Covers: ETL-107 — A Nebraska ORI prefix must not hide a genuine gap against the NE state row."""
    # Synthetic Nebraska records, with the same numeric state field in both.
    line = _field(lines[CITY], 2, "26" + prefix + "00502")
    records = _records(2023, line)
    sums = _state_check(records, "NE", _summary("NE", 2023, [100] * 12))
    assert sums.result == "fail"
    # One gap; the dates line is not counted as one (PR 449 review).
    assert sums.observed_count == 1
    assert sums.evidence == [
        # 2023 is the newest loaded year here, so its dates lead (12-28).
        "newest year 2023: master file downloaded unknown, CDE refreshed"
        " unknown; reports sent after the file was cut are in the CDE only",
        "return_a_violent_crime NE 2023: agencies sum to 410, "
        "the CDE state row to 1200 (-790, 65.8%)",
    ]
