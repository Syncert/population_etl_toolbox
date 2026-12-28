"""Covers: ETL-121 — physical lineage follows fact references across replays."""

from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import lineage, load

pytestmark = pytest.mark.unit


def test_rebuild_reads_only_referenced_lines_without_assigning_codes(monkeypatch):
    """Covers: ETL-121 — rebuild reads only referenced lines without assigning codes."""
    sample = (
        Path(__file__).parents[2] / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
    )
    rows = sample.read_text(encoding="latin-1").splitlines()
    rows[7] = rows[7][:3] + "WI00502" + rows[7][10:]
    rows[1] = "not referenced"
    records = lineage.referenced_lines("\n".join(rows), {3, 8}, 2023)
    assert [(r.line_number, r.ori7) for r in records] == [
        (3, "WI00502"),
        (8, "WI00502"),
    ]
    assert records[0].line_sha256 != records[1].line_sha256
    with pytest.raises(ValueError, match="99"):
        lineage.referenced_lines("\n".join(rows), {3, 99}, 2023)
    with pytest.raises(ValueError, match="2022"):
        lineage.referenced_lines("\n".join(rows), {3}, 2022)

    copy = Mock()
    monkeypatch.setattr(load, "_copy", copy)
    cursor = Mock()
    cursor.fetchone.return_value = None
    load._write_source_rows(
        cursor,
        capture_id=uuid4(),
        release_key="2026-08-01",
        year=2023,
        agencies=records,
    )
    columns, values = copy.call_args.args[-2:]
    assert "ori7" in columns
    assert "run_id" not in columns
    assert "raw_capture.response_capture" in cursor.execute.call_args_list[1].args[0]
    assert "parser_contract_version" not in columns and "ori" not in columns
    assert [tuple(row[-2:]) for row in values] == [
        (r.ori7, r.line_sha256) for r in records
    ]
    cursor.fetchone.return_value = (3,)
    with pytest.raises(ValueError, match="3"):
        load._write_source_rows(
            cursor,
            capture_id=uuid4(),
            release_key="2026-08-01",
            year=2023,
            agencies=records,
        )


def test_missing_evidence_comes_from_both_fact_tables_including_old_captures():
    """Covers: ETL-121 — missing evidence comes from both fact tables including old captures."""
    capture = uuid4()
    cursor = Mock()
    cursor.fetchall.return_value = [(capture, "2026-08-01", 2023, [3, 8])]
    assert lineage.years_missing_source_rows(cursor) == [
        (capture, "2026-08-01", 2023, {3, 8})
    ]
    query = cursor.execute.call_args.args[0]
    assert "fact_crime_observation" in query
    assert "fact_reporting_participation" in query
    assert "fbi_return_a_year" not in query
