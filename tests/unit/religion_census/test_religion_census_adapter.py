"""Religion census adapter contracts: the Stata reader, labels and both layouts.

Covers: ETL-139
"""

from __future__ import annotations

import struct
from decimal import Decimal
from pathlib import Path

import pytest

from data_ingestion_toolbox.religion_census.client import (
    ReligionCensusPayloadError,
    check_payload,
)
from data_ingestion_toolbox.religion_census.registry import (
    AWAITING_PERMISSION,
    FILES,
    SERVED,
    STUDIES,
    study,
)
from data_ingestion_toolbox.religion_census.silver_religion_census.parse import (
    classify,
    parse_arda_study,
    parse_usrc_2020,
)
from data_ingestion_toolbox.utility.stata import StataFormatError, read_dta
from tests.support.religion_census import usrc_test_workbooks

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "religion_census"


def _bytes(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def _arda(study_key: str, stem: str, *, codebook: str | None = None):  # noqa: ANN202
    return parse_arda_study(
        study(study_key),
        dta_bytes=_bytes(f"{stem}.dta"),
        codebook_bytes=_bytes(codebook or f"{stem}_codebook.txt"),
    )


def test_the_stata_reader_reads_variables_labels_and_records() -> None:
    """Covers: ETL-139 — a format 114 file, Windows-1252 labels reported as such."""
    dataset = read_dta(_bytes("CMS90CNT.dta"))
    assert dataset.observation_count == 2
    assert "fips" in [variable.name for variable in dataset.variables]
    records = list(dataset.records())
    assert sorted(record["fips"] for record in records) == [55001, 55025]
    assert dataset.text_encoding in ("utf-8", "cp1252")


def test_the_stata_reader_refuses_what_it_cannot_read() -> None:
    """Covers: ETL-139 — newer formats and truncated files are refused by name."""
    raw = _bytes("CMS52ST.dta")
    with pytest.raises(StataFormatError) as raised:
        read_dta(b"<" + raw[1:])
    assert raised.value.code == "unsupported_format"
    with pytest.raises(StataFormatError) as raised:
        read_dta(raw[:-10])
    assert raised.value.code == "truncated_data"
    with pytest.raises(StataFormatError) as raised:
        read_dta(raw[:50])
    assert raised.value.code == "truncated_header"


def test_a_stata_missing_code_is_read_as_no_value() -> None:
    """Covers: ETL-139 — Stata's missing codes are never a published number."""
    widths = {251: 1, 252: 2, 253: 4, 254: 4, 255: 8}
    raw = bytearray(_bytes("CMS52ST.dta"))
    dataset = read_dta(bytes(raw))
    order = ">" if raw[1] == 1 else "<"
    index, variable = next(
        (i, v) for i, v in enumerate(dataset.variables) if v.type_code == 253
    )
    sizes = [widths.get(v.type_code, v.type_code) for v in dataset.variables]
    data_start = len(raw) - sum(sizes) * dataset.observation_count
    # `.`, the first of Stata's missing codes for a long.
    struct.pack_into(f"{order}l", raw, data_start + sum(sizes[:index]), 2_147_483_621)
    (record,) = read_dta(bytes(raw)).records()
    assert record[variable.name] is None


@pytest.mark.parametrize(
    ("name", "label", "measure", "group"),
    [
        (
            "MUSRT",
            "Muslim Estimate--Rates of aherence per 1000 population (2000)",
            "adherents_per_1000",
            "Muslim Estimate",
        ),
        (
            "DKBART",
            "Duck River and Kindred Baptists Associations--Rate of populations per 1000 population (2000)",
            "adherents_per_1000",
            "Duck River and Kindred Baptists Associations",
        ),
        (
            "TOTCNG",
            "All denominations/groups--Total number of congregations (2010)",
            "congregations",
            "ALL",
        ),
        (
            "EVANADH",
            "Evangelical Protestant--Total number of adherents (2010)",
            "adherents",
            "Evangelical Protestant",
        ),
    ],
)
def test_labels_name_their_figure_and_group_despite_source_typos(
    name: str, label: str, measure: str, group: str
) -> None:
    """Covers: ETL-139 — ARDA's misspelled rate labels are still rates."""
    variable = classify(name, label)
    assert variable is not None
    assert variable.measure_id == measure
    assert group in (variable.group_label, variable.group_key)


def test_the_1990_county_file_reads_dane_county_as_published() -> None:
    """Covers: ETL-139 — totals, a reporting body, and the study's own variables."""
    parsed = _arda("cms1990_county", "CMS90CNT")
    assert not parsed.set_aside
    assert parsed.row_count == 2
    assert set(parsed.areas) == {("county", "55001"), ("county", "55025")}
    totals = {
        f.measure_id: (f.value, f.source_variable)
        for f in parsed.figures
        if f.source_area == "55025" and f.group_key == "ALL"
    }
    assert totals["adherents"] == (Decimal(203300), "totadh")
    assert totals["members"] == (Decimal(73118), "totmem")
    assert totals["congregations"] == (Decimal(231), "chtotal")
    reporting = {f.group_key for f in parsed.figures if f.group_key != "ALL"}
    assert reporting and reporting <= set(parsed.groups)
    for group_key in reporting:
        values = [
            f.value
            for f in parsed.figures
            if f.group_key == group_key and f.source_area == "55025"
        ]
        assert not values or any(v for v in values)


def test_a_codebook_that_disagrees_with_its_file_sets_the_file_aside() -> None:
    """Covers: ETL-139 — a file is never read against another file's labels."""
    parsed = _arda("cms1990_state", "CMS90ST", codebook="CMS52ST_codebook.txt")
    assert parsed.whole_file_set_aside
    assert [item.error_code for item in parsed.set_aside] == ["codebook_mismatch"]
    assert not parsed.figures


def test_the_2020_workbooks_keep_an_empty_cell_as_not_reported() -> None:
    """Covers: ETL-139 — a congregations-only group has no adherents, never zero;
    a Totals row is not an area. The workbooks are made up in ASARB's layout."""
    summaries, group_detail = usrc_test_workbooks()
    parsed = parse_usrc_2020(
        study("usrc2020"), summaries=summaries, group_detail=group_detail
    )
    assert not parsed.set_aside
    assert {area.geo_id for area in parsed.areas.values()} == {
        "us:1",
        "state:55",
        "state:55|county:025",
    }
    only_congregations = [
        f
        for f in parsed.figures
        if f.group_key == "902"
        and f.geo_level == "nation"
        and f.measure_id == "adherents"
    ]
    assert [(f.value, f.value_status) for f in only_congregations] == [
        (None, "not_reported")
    ]


def test_only_the_registered_kind_of_file_is_kept() -> None:
    """Covers: ETL-139 — a maintenance page is refused before it is stored."""
    dta = next(f for f in FILES if f.kind == "dta")
    codebook = next(f for f in FILES if f.kind == "codebook")
    workbook = next(f for f in FILES if f.kind == "xlsx")
    check_payload(dta, _bytes("CMS52ST.dta"))
    check_payload(codebook, _bytes("CMS52ST_codebook.txt"))
    check_payload(workbook, usrc_test_workbooks()[0])
    for registered, code in (
        (dta, "not_a_stata_file"),
        (codebook, "not_a_codebook"),
        (workbook, "not_a_workbook"),
    ):
        with pytest.raises(ReligionCensusPayloadError) as raised:
            check_payload(registered, b"<html>maintenance</html>" + b" " * 200)
        assert raised.value.code == code


def test_only_studies_before_2000_are_served_until_permission_is_recorded() -> None:
    """Covers: ETL-139 — ASARB's 2000, 2010 and 2020 studies are held back."""
    served = {s.study_year for s in STUDIES if s.publication == SERVED}
    held = {s.study_year for s in STUDIES if s.publication == AWAITING_PERMISSION}
    assert served == {1952, 1971, 1980, 1990}
    assert held == {2000, 2010, 2020}
