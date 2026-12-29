"""Reading and replaying the 1980 STF 3A vehicles available (county-household-vehicles).

Covers: ETL-098
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest

from data_ingestion_toolbox.census_acs.decennial import census_metadata_rows
from data_ingestion_toolbox.census_acs.load_1980 import load_state
from data_ingestion_toolbox.census_acs.load_1990 import CapturedFile
from data_ingestion_toolbox.census_acs.stf1980 import (
    DATASET_1980,
    RECORD_LENGTH,
    Stf1980FormatError,
    member_text,
    parse_state_file,
    revision_values,
    state_zip_url,
)

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "census_1980"


def _zip(postal: str) -> bytes:
    return (FIXTURES / f"stf3ax{postal}-cut.zip").read_bytes()


def _values(rows: list[dict], geo: tuple[str, str | None]) -> dict[str, Decimal]:
    return {
        row["variable_name"]: row["value"]
        for row in rows
        if (row["state_fips_source"], row["county_fips_source"]) == geo
    }


def test_the_state_and_its_counties_are_read_and_other_levels_skipped() -> None:
    """Covers: ETL-098 -- SUMRYLVL 04 and 11 only; an MCD record is not a county."""
    geographies = parse_state_file(member_text(_zip("wi"), "wi"), "wi")
    assert [(g.geo_level, g.county_fips, g.name) for g in geographies] == [
        ("state", None, "WISCONSIN"),
        ("county", "001", "ADAMS"),
        ("county", "025", "DANE"),
    ]


def test_vehicles_available_are_stored_under_acs_b08201() -> None:
    """Covers: ETL-098 -- table 121 cell 1 and table 123 as published; the total is their sum."""
    rows = revision_values(parse_state_file(member_text(_zip("wi"), "wi"), "wi"))
    state = _values(rows, ("55", None))
    assert state == {
        "B08201_001E": Decimal(174298 + 611096 + 608055 + 258812),
        "B08201_002E": Decimal(174298),
        "B08201_003E": Decimal(611096),
        "B08201_004E": Decimal(608055),
    }
    assert state["B08201_001E"] == 1652261
    dane = _values(rows, ("55", "025"))
    assert dane["B08201_002E"] == 14230
    assert dane["B08201_003E"] == 48297
    assert dane["B08201_004E"] == 41780
    assert dane["B08201_001E"] == 14230 + 48297 + 41780 + 16294
    assert {row["dataset"] for row in rows} == {DATASET_1980}
    assert {row["year"] for row in rows} == {1980}
    total = next(row for row in rows if row["variable_name"] == "B08201_001E")
    assert total["source_header"] == "TAB121.1+TAB123.1+TAB123.2+TAB123.3"
    assert total["value_source"] == "000174298+000611096+000608055+000258812"


def test_the_district_of_columbia_adds_up_to_its_occupied_units() -> None:
    """Covers: ETL-098 -- DC 1980: 253,143 occupied units."""
    rows = revision_values(parse_state_file(member_text(_zip("dc"), "dc"), "dc"))
    assert _values(rows, ("11", "001"))["B08201_001E"] == 253143
    assert _values(rows, ("11", None))["B08201_002E"] == 95657


def test_a_withheld_record_is_a_sentinel_never_a_zero() -> None:
    """Covers: ETL-098 -- SUPFLG08 = 1 withholds both tables."""
    text = member_text(_zip("wi"), "wi")
    lines = text.split(b"\r\n")
    adams = bytearray(lines[1])
    adams[211:212] = b"1"
    lines[1] = bytes(adams)
    rows = revision_values(parse_state_file(b"\r\n".join(lines), "wi"))
    adams_rows = [row for row in rows if row["county_fips_source"] == "001"]
    assert {row["value_status"] for row in adams_rows} == {"sentinel"}
    assert {row["value"] for row in adams_rows} == {None}


def test_a_file_of_another_layout_or_state_refuses() -> None:
    """Covers: ETL-098 -- a shifted position would read another table's numbers."""
    text = member_text(_zip("wi"), "wi")
    with pytest.raises(Stf1980FormatError, match="not '11'"):
        parse_state_file(text, "dc")
    with pytest.raises(Stf1980FormatError, match=str(RECORD_LENGTH)):
        parse_state_file(text.replace(b"WISCONSIN ", b"WISCONSIN", 1), "wi")
    with pytest.raises(Stf1980FormatError, match="STF3AXDC"):
        member_text(_zip("wi"), "dc")
    with pytest.raises(Stf1980FormatError, match="not a zip"):
        member_text(b"<html>Request Rejected</html>", "wi")
    with pytest.raises(ValueError, match="not a state"):
        parse_state_file(text, "pr")


def test_a_county_the_reference_lacks_is_left_out_and_named() -> None:
    """Covers: ETL-098 -- never matched by name; the gap is stated in the result."""
    captured: list[str] = []
    inserted: list[dict] = []

    def capture(url: str, parameters: dict) -> CapturedFile:
        captured.append(url)
        assert parameters == {"dataset": DATASET_1980, "state": "wi"}
        return CapturedFile(uuid4(), _zip("wi"))

    def insert(capture_id, rows):
        inserted.extend(rows)
        return len(rows)

    result = load_state(
        "WI",
        capture=capture,
        insert=insert,
        known_geo_ids={"state:55", "state:55|county:025"},
    )
    assert captured == [state_zip_url("wi")]
    assert captured[0] == "https://www2.census.gov/census_1980/stf3a/stf3axwi.zip"
    assert result["not_in_reference"] == ["state:55|county:001"]
    assert result["counties"] == 1
    assert result["rows"] == 8
    assert {row["county_fips_source"] for row in inserted} == {None, "025"}


def test_the_1980_values_are_labelled_as_the_1980_file() -> None:
    """Covers: ETL-098 -- variable metadata names the file the value came from."""
    rows = [row for row in census_metadata_rows() if row[0] == DATASET_1980]
    assert {row[2] for row in rows} == {
        "B08201_001E",
        "B08201_002E",
        "B08201_003E",
        "B08201_004E",
    }
    assert {row[1] for row in rows} == {1980}
    assert {row[4] for row in rows} == {"1980 Census Summary Tape File 3A"}
