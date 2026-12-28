"""Covers: ETL-107 — inspect all five raw cards before discarding any line."""

from pathlib import Path

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a.layout import parse_record

pytestmark = pytest.mark.unit

PAIR = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbi_ucr/return_a/reta-2023-american-canyon.txt"
)
BLANK, REPORT = PAIR.read_text(encoding="latin-1").splitlines()


def _field(line: str, first: int, value: str) -> str:
    """Overwrite a field at a one-based guide position."""
    return line[: first - 1] + value + line[first - 1 + len(value) :]


def test_american_canyon_has_only_one_discardable_line():
    """Covers: ETL-107 — the real covering-agency placeholder has no monthly evidence."""
    blank, report = parse_record(BLANK, 1700), parse_record(REPORT, 1701)
    assert blank.ori7 == report.ori7 == "CA02809"
    assert blank.agency_name == report.agency_name == "AMERICAN CANYON"
    assert (
        blank.line_sha256
        == "07ec2d813195a9f2b9e3b50a7cba576de3965220bc440e02a8e061d682a5671a"
    )
    assert (
        report.line_sha256
        == "35410857215cba14980256c35ca9a2fec1432a3852761159a30c657201394d9f"
    )
    assert (blank.months_reported, blank.covered_by, blank.can_discard) == (
        0,
        "CA02809",
        True,
    )
    assert (report.months_reported, report.population, report.can_discard) == (
        12,
        21262,
        False,
    )


@pytest.mark.parametrize(
    ("position", "value"),
    [
        (323, "0000J"),  # unfounded, negative overpunch
        (463, "00001"),  # actual, even if type 4
        (603, "0000A"),  # cleared, positive overpunch
        (743, "00001"),  # juvenile
        (878, "00001"),  # even the unused last slot
        (883, "010"),  # killed by felonious acts
        (886, "001"),  # killed by accidental/negligent acts
        (889 + 11 * 590, "0000001"),  # last byte of December
        (314, "2"),
        (315, "5"),
        (316, "2"),
        (317, "5"),
        (318, "8"),
        (306, "02"),  # included in another month
        (42, "  "),  # a missing header is not a zero-month header
        (42, "13"),
    ],
)
def test_inactive_actual_card_cannot_hide_other_evidence(position, value):
    """Covers: ETL-107 — a placeholder must pass every raw-card guard."""
    assert not parse_record(_field(BLANK, position, value), 1).can_discard
