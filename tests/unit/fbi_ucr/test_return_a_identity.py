"""Covers: ETL-107, ETL-122 — stable Return A owners and their evidence."""

from dataclasses import replace
from pathlib import Path

import pytest

from data_ingestion_toolbox.fbi_ucr.return_a import identity, load
from data_ingestion_toolbox.fbi_ucr.return_a.layout import iter_records

pytestmark = pytest.mark.unit


def record(prefix, name, line=1, year=2023):
    sample = (
        Path(__file__).parents[2] / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
    )
    first = next(iter_records(sample.read_text(encoding="latin-1")))
    return replace(
        first,
        ori7=prefix,
        agency_name=name,
        line_number=line,
        line_sha256=str(line).zfill(64),
        data_year=year,
    )


def test_national_seed_and_reset():
    """Covers: ETL-107 — national seed and reset."""
    rows = identity.seed()
    owners = identity.allocate(rows)
    assert len(owners) == 514
    assert len({o.ori7 for o in owners}) == 204
    assert sum(len(o.source_names) for o in owners) == 518
    assert sum(o.ori.endswith("00") for o in owners) == 199
    assert len({o.ori for o in owners}) == len(owners)
    assert identity.allocate(reversed(rows)) == owners
    assert identity.allocate(rows, owners) == owners


def test_real_owners_are_independent_of_year_order_and_presence():
    """Covers: ETL-107 — real owners are independent of year order and presence."""
    metro = record("NV00201", "LAS VEGAS METRO PD", year=2016)
    city = record("NV00201", "CITY OF LAS VEGAS DEPT O", 2)
    for order in ([metro, city], [city, metro]):
        assert {a.agency_name: a.ori for r in order for a in load._agencies([r])} == {
            metro.agency_name: "NV0020100",
            city.agency_name: "NV00201ZD",
        }
    assert load._agencies([record("AZ00799", "LITCHFIELD PARK")])[0].ori != "AZ0079900"


def test_alias_keeps_source_spelling_and_rejects_two_reports():
    """Covers: ETL-107 — alias keeps source spelling and rejects two reports."""
    old = record("CA04099", "HP: COSTAL DIVISION")
    new = record("CA04099", "hp:   coastal division", 2)
    (a,), (b,) = load._agencies([old]), load._agencies([new])
    assert a.ori == b.ori
    assert (a.agency_name, b.agency_name) == (old.agency_name, new.agency_name)
    with pytest.raises(load.ReturnAConflictingLines, match="CA04099"):
        load._agencies([old, new])


def test_unknown_shared_names_stop_unshared_renames_keep_00():
    """Covers: ETL-107 — unknown shared names stop unshared renames keep 00."""
    with pytest.raises(ValueError, match="NV00201"):
        load._agencies([record("NV00201", "UNREVIEWED")])
    previous = record("WI99999", "OLD")
    revised = record("WI99999", "NEW", 2)
    assert (
        load._agencies([previous])[0].ori
        == load._agencies([revised])[0].ori
        == "WI9999900"
    )
    with pytest.raises(ValueError, match="WI99999"):
        load._agencies([previous, revised])


def test_reservations_survive_directory_changes_and_exhaustion_fails():
    """Covers: ETL-107 — reservations survive directory changes and exhaustion fails."""
    seed = [r for r in identity.seed() if r.ori7 == "NV00201"]
    taken = {"NV00201Z" + c for c in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"}
    allocated = identity.allocate(seed, occupied=taken)
    assert {o.ori for o in allocated} == {"NV0020100", "NV00201Y0"}
    assert identity.allocate(seed, allocated) == allocated
    with pytest.raises(ValueError, match="NV00201"):
        identity.allocate(seed, occupied=taken | {v[:-2] + "Y" + v[-1] for v in taken})
    with pytest.raises(ValueError, match="NV00201"):
        identity.allocate(seed[:1], allocated)
    with pytest.raises(ValueError, match="NV00201"):
        identity.allocate(
            [
                seed[0],
                replace(
                    seed[1], source_names=seed[1].source_names + seed[0].source_names
                ),
            ]
        )


def test_directory_reservations_in_both_writers(monkeypatch):
    """Covers: ETL-107 — directory reservations in both writers."""
    from unittest.mock import Mock
    from tests.support.return_a_identity import green_bay_owners
    from data_ingestion_toolbox.fbi_ucr.silver_fbi.transform import _load_agencies

    green_bay_owners(monkeypatch)
    cursor = Mock()
    cursor.fetchall.side_effect = [[], [("WI00502ZL",)]]
    owners = identity.reserve(cursor)
    (campus,) = load._agencies([record("WI00502", "UNIV OF WI: GREEN BAY")], owners)
    assert campus.ori == "WI00502Z0"
    assert any(row[2] == campus.ori for row in cursor.executemany.call_args.args[1])
    cursor.fetchone.return_value = (campus.ori,)
    with pytest.raises(ValueError, match=campus.ori):
        _load_agencies(cursor, scope={"run_id": "test"})
