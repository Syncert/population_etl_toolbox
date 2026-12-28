"""Offline PR 446 probes. Covers: ETL-107 and ETL-122."""

from itertools import permutations
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import load
from data_ingestion_toolbox.fbi_ucr.return_a.crosswalk import CountyRef
from data_ingestion_toolbox.fbi_ucr.return_a.layout import iter_records, parse_record

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures/fbi_ucr/return_a"
STUB, ACTIVE = (
    (FIXTURES / "reta-2023-american-canyon.txt")
    .read_text(encoding="latin-1")
    .splitlines()
)
BROWN = next(
    row
    for row in (FIXTURES / "reta-2023-sample.txt")
    .read_text(encoding="latin-1")
    .splitlines()
    if row[3:10] == "WI00500"
)
SELF = "CA02809"
THIRD = "CA02811"


def _field(row, first, value):
    return row[: first - 1] + value + row[first - 1 + len(value) :]


def _cover(row, code):
    return _field(row, 24, code.ljust(7))


OPEN = _cover(STUB, "")
OTHER = _cover(STUB, THIRD)


@pytest.mark.parametrize(
    "raw",
    [
        (STUB, _field(STUB, 323, "0000{")),
        (OPEN, _field(OPEN, 323, "0000{")),
        (OTHER, OPEN),
        (OTHER, _cover(STUB, "CA02812")),
        (_field(OPEN, 42, "12"), _field(OTHER, 42, "10")),
        (_cover(ACTIVE, SELF), OPEN),
        (_field(STUB, 45, "000000123"), OPEN),
        (STUB, OPEN, OTHER),
        (OPEN, ACTIVE, STUB),
    ],
    ids=[
        "both-name-the-shared-code",
        "both-uncovered",
        "third-and-blank",
        "two-third-codes",
        "neither-self-different-months",
        "self-covered-reporting-winner",
        "self-covered-population-winner",
        "three-empty-versions",
        "three-versions-one-active",
    ],
)
def test_unsettled_or_self_covered_pair_and_all_triples_stop_in_any_order(raw):
    """Covers: ETL-107. Every distinct version must appear in the diagnostic."""
    for order in permutations(raw):
        records = list(iter_records("\n".join(order)))
        assert len({r.line_sha256 for r in records}) == len(order)
        with pytest.raises(load.ReturnAConflictingLines) as error:
            load._agencies(records)
        for r in records:
            assert f"line {r.line_number} ({r.line_sha256})" in str(error.value)


@pytest.mark.parametrize(
    ("winner", "loser", "reason"),
    [
        (OTHER, STUB, "covered_by_sibling"),
        (OPEN, STUB, "covered_by_sibling"),
        (_field(OPEN, 42, "10"), _field(STUB, 42, "12"), "covered_by_sibling"),
        (ACTIVE, OTHER, "reporting"),
        (_field(OPEN, 45, "000000123"), OTHER, "population"),
    ],
    ids=["third-code", "blank", "shorter-header", "report", "populated"],
)
def test_order_and_an_exact_copy_do_not_change_the_winner(winner, loser, reason):
    """Covers: ETL-107. Repeated bytes collapse before applying any pair rule."""
    for order in set(permutations((winner, loser, winner))):
        records = list(iter_records("\n".join(order)))
        for sequence in (records, records[::-1]):
            lines = load._distinct_lines(sequence)
            (pair,) = lines.dropped
            assert pair.reason == reason
            assert pair.kept == parse_record(winner, 3 - order[::-1].index(winner))
            assert pair.dropped == parse_record(loser, order.index(loser) + 1)
            assert lines.kept == (pair.kept,)
            assert lines.repeats == (parse_record(winner, order.index(winner) + 1),)


@pytest.mark.parametrize("copies", [1, 2], ids=["singleton", "only-exact-copies"])
def test_no_sibling_exists_to_cover_a_self_covered_reporting_keeper(copies):
    """Covers: ETL-107. An active self-covered keeper has no other agency here."""
    rows = list(iter_records("\n".join([_cover(ACTIVE, SELF)] * copies)))
    assert any(m.is_reported for m in rows[0].months)
    assert rows[0].covered_by == rows[0].ori7
    with pytest.raises(load.ReturnAConflictingLines):
        load._agencies(rows)


def _stage_year(monkeypatch, *raw):
    """Collect the real loader's COPY arguments, with only in-memory SQL doubles."""
    copied = {}

    def collect(cursor, table, columns, rows):
        copied[table] = [dict(zip(columns, row, strict=True)) for row in rows]
        return len(copied[table])

    monkeypatch.setattr(load, "_copy", collect)
    cursor = Mock(rowcount=0)
    cursor.fetchall.return_value = []
    cursor.fetchone.return_value = None
    result = load._load_year(
        cursor,
        run_id=UUID(int=1),
        release_key="2025-12-31",
        year=2023,
        capture_id=UUID(int=2),
        records=list(iter_records("\n".join(raw))),
        counties=[
            CountyRef("31", "017", "Brown County", "state:31|county:017", 17),
            CountyRef("55", "009", "Brown County", "state:55|county:009", 9),
        ],
    )
    return copied, result.state_totals


def test_mutual_coverage_on_distinct_prefixes_is_not_a_same_name_pair(monkeypatch):
    """Covers: ETL-107. Two different ORIs can point at one another."""
    first = _cover(ACTIVE, THIRD)
    second = _field(_cover(ACTIVE, SELF), 4, THIRD)
    for order in [(first, second), (second, first)]:
        staged, _ = _stage_year(monkeypatch, *order)
        assert {r["ori"] for r in staged["return_a_agency"]} == {
            SELF + "00",
            THIRD + "00",
        }
        assert {r["value_status"] for r in staged[load.OBSERVATION.stage]} == {
            "not_reported"
        }
        assert {
            (r["ori"], r["resolution_status"], r["reason_code"])
            for r in staged[load.RELATIONSHIP.stage]
            if r["relationship_type"] == "county"
        } == {
            (SELF + "00", "unsupported", "covered_by:" + THIRD),
            (THIRD + "00", "unsupported", "covered_by:" + SELF),
        }


def _sheriff(number, letters):
    return _field(BROWN, 2, number + letters)


@pytest.mark.parametrize(
    ("number", "letters", "state", "state_name", "county"),
    [
        ("26", "NB", "NE", "Nebraska", "state:31|county:017"),
        ("48", "WI", "WI", "Wisconsin", "state:55|county:009"),
        ("98", "WI", "WI", "Wisconsin", "state:55|county:009"),
        ("26", "WI", "NE", "Nebraska", "state:31|county:017"),
    ],
)
def test_state_county_and_directory_agree_when_state_is_known(
    monkeypatch, number, letters, state, state_name, county
):
    """Covers: ETL-107. Competing Brown counties expose a wrong state lookup."""
    staged, totals = _stage_year(monkeypatch, _sheriff(number, letters))
    ori = letters + "0050000"
    assert staged["return_a_agency"] == [{"ori": ori, "state_code": state}]
    (version,) = staged["return_a_agency_version"]
    assert (version["ori"], version["state_name"]) == (ori, state_name)
    (crosswalk,) = staged[load.CROSSWALK.stage]
    assert (crosswalk["state_code"], crosswalk["geo_id"]) == (state, county)
    links = staged[load.RELATIONSHIP.stage]
    assert len(links) == 4
    # Federal agencies (numeric 98) keep their state link but are totalled
    # under the CDE's federal code, outside every state's row (12-28).
    total_state = "FS" if number == "98" else state
    for product in load.PRODUCTS:
        assert totals[product.product_id, total_state].agencies == {ori}
        assert {
            (
                r["relationship_type"],
                r["source_label"],
                r["geo_id"],
                r["resolution_status"],
            )
            for r in links
            if r["product_id"] == product.product_id
        } == {
            ("state", state, county.split("|")[0], "resolved"),
            ("county", "FBI county 005", county, "resolved"),
        }
    for table in (load.OBSERVATION, load.PARTICIPATION):
        assert {r["geography_status"] for r in staged[table.stage]} == {
            "agency_county_bridged"
        }


@pytest.mark.parametrize(
    ("number", "letters", "total_state"),
    [
        ("54", "AM", "AS"),
        ("55", "GM", "GU"),
        ("69", "MK", "MK"),
        ("98", "FD", "FS"),
        ("98", "NB", "FS"),
    ],
)
def test_unsupported_state_preserves_agency_and_explains_county_gap(
    monkeypatch, number, letters, total_state
):
    """Covers: ETL-107. Numeric DQ buckets can differ from the directory letters."""
    staged, totals = _stage_year(monkeypatch, _sheriff(number, letters))
    ori = letters + "0050000"
    assert staged["return_a_agency"] == [{"ori": ori, "state_code": letters}]
    assert staged["return_a_agency_version"][0]["state_name"] is None
    (crosswalk,) = staged[load.CROSSWALK.stage]
    assert crosswalk["state_code"] == letters
    assert crosswalk["reason_code"] == "state_without_census_code"
    links = staged[load.RELATIONSHIP.stage]
    assert len(links) == 2
    assert {
        (r["relationship_type"], r["resolution_status"], r["geo_id"], r["reason_code"])
        for r in links
    } == {("county", "unresolved", None, "state_without_census_code")}
    assert set(totals) == {(p.product_id, total_state) for p in load.PRODUCTS}
    assert all(t.agencies == {ori} for t in totals.values())
    assert len(staged[load.OBSERVATION.stage]) == 48
    assert len(staged[load.PARTICIPATION.stage]) == 24


def test_state_only_version_correction_changes_the_upsert_checksum(monkeypatch):
    """Covers: ETL-122. Same ORI, year, name, group and counties. Only state changes."""
    before, _ = _stage_year(monkeypatch, _sheriff("98", "NB"))
    after, _ = _stage_year(monkeypatch, _sheriff("26", "NB"))
    (old,) = before["return_a_agency_version"]
    (new,) = after["return_a_agency_version"]
    assert old["ori"] == new["ori"]
    assert old["state_name"] is None and new["state_name"] == "Nebraska"
    assert old["attribute_checksum"] != new["attribute_checksum"]


def test_self_covered_line_beside_another_agency_loads_covered_and_warns(caplog):
    """Covers: ETL-107. The coordinator's choice: with a sibling on the code, keep it covered and name it."""
    sibling = _field(OPEN, 121, "AMERICAN CANYON FIRE    ")
    rows = list(iter_records("\n".join([_cover(ACTIVE, SELF), sibling])))
    owners = [
        load.identity.Owner(SELF, key, ori, name, (name,), 2023, "", (), 1, "0" * 64)
        for key, ori, name in [
            ("A01", SELF + "00", "AMERICAN CANYON"),
            ("A02", SELF + "ZA", "AMERICAN CANYON FIRE"),
        ]
    ]
    with caplog.at_level("WARNING", logger=load.logger.name):
        agencies = load._agencies(rows, owners)
    assert [a.ori for a in agencies] == [SELF + "00", SELF + "ZA"]
    (warning,) = [r for r in caplog.records if "names its own code" in r.getMessage()]
    assert f"line 1 ({rows[0].line_sha256})" in warning.getMessage()
    # An empty self-covered line beside a sibling is not worth a warning.
    caplog.clear()
    with caplog.at_level("WARNING", logger=load.logger.name):
        load._agencies(list(iter_records("\n".join([STUB, sibling]))), owners)
    assert not [r for r in caplog.records if "names its own code" in r.getMessage()]
