"""Covers: ETL-107 — Nebraska's ORIs begin NB; its state and counties are NE."""

from pathlib import Path

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a.crosswalk import (
    CountyRef,
    build_crosswalk,
    contract_state,
)
from data_ingestion_toolbox.fbi_ucr.return_a.layout import parse_record

pytestmark = pytest.mark.unit

SAMPLE = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
)
# Brown County, WI sheriff: a county agency whose name names its county.
SHERIFF = next(
    line
    for line in SAMPLE.read_text(encoding="latin-1").splitlines()
    if line[3:10] == "WI00500"
)


def _as(numeric: str, letters: str) -> str:
    """The sheriff's line moved to another numeric state and ORI prefix."""
    return SHERIFF[:1] + numeric + letters + SHERIFF[5:]


@pytest.mark.parametrize(
    ("numeric", "letters", "expected"),
    [
        ("26", "NB", "NE"),  # Nebraska: the record description's spelling
        ("48", "WI", "WI"),  # the ordinary case is unchanged
        ("54", "AM", "AM"),  # American Samoa: not in the contract, kept
        ("55", "GM", "GM"),  # Guam: not in the contract, kept
        ("98", "FD", "FD"),  # federal: FS is outside the state contract, kept
    ],
)
def test_contract_state_respells_only_into_the_contract(numeric, letters, expected):
    """Covers: ETL-107 — only a respelling the state contract knows changes a lookup."""
    record = parse_record(_as(numeric, letters), 1)
    assert record.ori7[:2] == letters
    assert contract_state(record) == expected


def test_a_nebraska_county_agency_resolves_its_county():
    """Covers: ETL-107 — an NB line reaches the NE county, as a WI line reaches WI."""
    record = parse_record(_as("26", "NB"), 1)
    code = record.county_slices[0].fbi_county_code
    brown = CountyRef("31", "017", "Brown County", "state:31|county:017", 7)
    (row,) = [
        r for r in build_crosswalk([record], [brown]) if r.fbi_county_code == code
    ]
    assert row.state_code == "NE"
    assert (row.status, row.geo_id) == ("resolved", "state:31|county:017")


def test_a_federal_agency_is_totalled_under_fs_but_keeps_its_state_link():
    """Covers: ETL-107 — numeric 98 (the record's "FEDERAL" agencies) is the
    CDE's ``FS``, outside every state's row; the state link keeps the ORI
    letters (DC's federal offices summed up to 24 % above the CDE's DC row)."""
    record = parse_record(_as("98", "DC"), 1)
    assert record.postal_state == "FS"
    assert contract_state(record) == "DC"
