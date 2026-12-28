"""Covers: ETL-107 — inspect all five raw cards before discarding any line."""

from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import load
from data_ingestion_toolbox.fbi_ucr.return_a.layout import iter_records, parse_record
from data_ingestion_toolbox.quality.sources import fbi_return_a_agencies_add_up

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
        (323, "00 00"),  # corrupt hidden field is not a zero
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


def _orders(*raw):
    for order in (raw, raw[::-1]):
        yield list(iter_records("\n".join(order)))


POPULATED = _field(BLANK, 45, "000019992")
NO_COVER = _field(BLANK, 24, "       ")
TWELVE = _field(NO_COVER, 42, "12")
TEN = _field(BLANK, 42, "10")


@pytest.mark.parametrize(
    ("kept", "dropped", "reason"),
    [
        (REPORT, BLANK, "reporting"),
        (REPORT, POPULATED, "reporting"),
        (TWELVE, POPULATED, "reporting"),
        (_field(NO_COVER, 45, "000019992"), BLANK, "population"),
        (TWELVE, TEN, "covered_by_sibling"),
        (NO_COVER, BLANK, "covered_by_sibling"),
        (TWELVE, _field(BLANK, 42, "12"), "covered_by_sibling"),
    ],
    ids=[
        "real",
        "reports-beat-population",
        "header-only",
        "population",
        "self-covered-months-differ",
        "self-covered-both-zero",
        "self-covered-equal-headers",
    ],
)
def test_keep_one_whole_record_in_either_order(kept, dropped, reason):
    """Covers: ETL-107 — no sums, no header transfer and no order-dependent ties."""
    for records in _orders(kept, dropped):
        lines = load._distinct_lines(records)
        (decision,) = lines.dropped
        (winner,) = lines.kept
        assert not lines.repeats
        assert decision.reason == reason
        assert decision.kept == winner == parse_record(kept, winner.line_number)
        assert decision.dropped == parse_record(dropped, 3 - winner.line_number)
        assert load._agencies(records) == [winner]


@pytest.mark.parametrize(
    "pair",
    [
        (NO_COVER, _field(NO_COVER, 323, "0000{")),
        (BLANK, _field(BLANK, 323, "0000{")),
        (POPULATED, _field(POPULATED, 45, "000000001")),
        (_field(NO_COVER, 42, "12"), _field(NO_COVER, 42, "10")),
    ],
    ids=[
        "neither-covered",
        "both-covered",
        "both-populated",
        "months-differ-uncovered",
    ],
)
def test_a_pair_no_rule_settles_stops_the_year(pair):
    """Covers: ETL-107 — no hash tie-break: two blanks that cover neither or both stop."""
    for records in _orders(*pair):
        assert records[0].line_sha256 != records[1].line_sha256
        with pytest.raises(load.ReturnAConflictingLines) as error:
            load._distinct_lines(records)
        assert all(r.line_sha256 in str(error.value) for r in records)


def test_a_kept_line_that_is_self_covered_stops_the_year():
    """Covers: ETL-107 — the line kept must never say another line reports for it."""
    reporting_but_covered = _field(REPORT, 24, "CA02809")
    for records in _orders(reporting_but_covered, NO_COVER):
        with pytest.raises(load.ReturnAConflictingLines):
            load._distinct_lines(records)


@pytest.mark.parametrize(
    "other",
    [
        _field(BLANK, 323, "00001"),
        _field(BLANK, 463, "00001"),
        _field(BLANK, 603, "0000J"),
        _field(BLANK, 743, "00001"),
        _field(BLANK, 889, "0000001"),
        _field(BLANK, 318, "5"),
        _field(BLANK, 42, "  "),
        _field(REPORT, 603, "00999"),
        _field(REPORT, 42, "10"),
        TEN,
    ],
    ids=[
        "unfounded",
        "actual",
        "cleared",
        "juvenile",
        "officer",
        "reported-zero",
        "missing-months",
        "two-figures",
        "two-figures-months-differ",
        "nonblank",
    ],
)
def test_ambiguous_pair_stops_even_when_reversed(other):
    """Covers: ETL-107 — retain both physical hashes for review on failure."""
    for records in _orders(REPORT, other):
        with pytest.raises(load.ReturnAConflictingLines, match="CA02809") as error:
            load._agencies(records)
        assert all(r.line_sha256 in str(error.value) for r in records)


def test_no_automatic_choice_for_unreviewed_shapes():
    """Covers: ETL-107 — no silent reduction of triples or equal positive headers."""
    for raw in [
        (BLANK, POPULATED, REPORT),
        (TWELVE, _field(TWELVE, 45, "000000001")),
        (BLANK, _field(BLANK, 603, "00001")),
    ]:
        for records in _orders(*raw):
            with pytest.raises(load.ReturnAConflictingLines) as error:
                load._distinct_lines(records)
            assert all(r.line_sha256 in str(error.value) for r in records)


def test_exact_copies_of_either_side_are_classified_before_the_pair():
    """Covers: ETL-107 — the last physical index wins only among byte-identical copies."""
    for records in _orders(BLANK, REPORT, BLANK, REPORT):
        lines = load._distinct_lines(records)
        assert {r.line_number for r in lines.repeats} == {1, 2}
        (decision,) = lines.dropped
        assert {decision.kept.line_number, decision.dropped.line_number} == {3, 4}
        assert decision.reason == "reporting"
        assert [r.line_number for r in lines.kept] == [decision.kept.line_number]
        assert load._distinct_lines(reversed(records)) == lines


def test_write_one_decision_per_capture_contract_and_reject_drift():
    """Covers: ETL-107, ETL-122 — keep both physical lines traceable on replay."""
    cursor, capture = Mock(), uuid4()
    lines = load._distinct_lines(iter_records(PAIR.read_text(encoding="latin-1")))
    (decision,) = lines.dropped
    row = (
        1,
        2023,
        "CA",
        "CA02809",
        "AMERICAN CANYON",
        decision.dropped.line_sha256,
        "CA02809",
        2,
        decision.kept.line_sha256,
        None,
        "reporting",
    )
    cursor.fetchall.side_effect = [[], [row], [(*row[:-1], "population")]]
    load._write_dropped_lines(cursor, capture, lines.dropped)
    assert cursor.executemany.call_args.args[1] == [
        (str(capture), load.PARSER_VERSION, *row)
    ]
    load._write_dropped_lines(cursor, capture, lines.dropped)
    with pytest.raises(ValueError, match="changed.*evidence"):
        load._write_dropped_lines(cursor, capture, lines.dropped)
    assert cursor.executemany.call_count == 1


@pytest.mark.parametrize("evidenced", [0, 1, 2])
def test_dq_counts_only_evidenced_drops_in_addition_to_repeats(evidenced):
    """Covers: ETL-107, DQ-FBI-016 — a missing or spurious dropped line fails."""
    product = "return_a_violent_crime"
    cursor = Mock()
    cursor.fetchall.side_effect = [
        [(product, "2026-08-20")],
        [(2023,)],
        [(product, "CA", 2023, 3, 1, evidenced, 1, 85)],
        [(product, 2023, 1, 85)],
        [],
    ]
    counts, _, _ = fbi_return_a_agencies_add_up(cursor, {})
    assert counts.result == ("pass" if evidenced == 1 else "fail")
    if evidenced != 1:
        assert counts.evidence == [
            f"{product} CA 2023: 3 lines, 1 agencies, 1 repeated, {evidenced} dropped"
        ]


def test_inactive_zero_and_absent_fields_are_discardable():
    """Covers: ETL-107 — signed zero and absent counts carry no hidden evidence."""
    line = _field(BLANK, 323, "0000{0000}     ")
    assert parse_record(line, 1).can_discard


def test_year_stages_only_the_reporting_agency_and_records_the_drop(monkeypatch):
    """Covers: ETL-107, DQ-FBI-016 — preserve reported figures in both products."""
    monkeypatch.setattr(load.identity, "reserve", lambda cursor: [])
    for records in _orders(BLANK, REPORT):
        cursor = Mock(rowcount=0)
        cursor.fetchall.return_value = []
        cursor.fetchone.return_value = None
        capture = uuid4()
        result = load._load_year(
            cursor,
            run_id=uuid4(),
            release_key="2026-08-20",
            year=2023,
            capture_id=capture,
            records=records,
            counties=[],
        )
        assert (result.records, result.observations, result.participation) == (
            2,
            48,
            24,
        )
        assert {
            key: (t.lines, t.repeated_lines, t.agencies, t.reported_offenses)
            for key, t in result.state_totals.items()
        } == {
            ("return_a_violent_crime", "CA"): (2, 0, {"CA0280900"}, 64),
            ("return_a_property_crime", "CA"): (2, 0, {"CA0280900"}, 322),
        }
        (row,) = cursor.executemany.call_args.args[1]
        assert row[:2] == (str(capture), load.PARSER_VERSION)
        assert row[2] == next(r.line_number for r in records if not r.months_reported)
        assert row[-1] == "reporting"
