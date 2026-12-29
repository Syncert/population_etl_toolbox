"""Reviewed identities for the artificially shared Green Bay test prefix."""

import hashlib
from pathlib import Path

from data_ingestion_toolbox.fbi_ucr.return_a import identity
from data_ingestion_toolbox.fbi_ucr.return_a.layout import iter_records


def green_bay_owners(monkeypatch):
    """The national seed deliberately contains no fictional WI00502 sharing."""
    path = Path(__file__).parents[1] / "fixtures/fbi_ucr/return_a/reta-2023-sample.txt"
    records = {r.ori7: r for r in iter_records(path.read_text(encoding="latin-1"))}
    owners = []
    for code, suffix in (
        ("WI00502", "00"),
        ("WI00507", "ZL"),
        ("WI00501", "ZM"),
        ("WI01308", "ZN"),
    ):
        r = records[code]
        names = (r.agency_name, "OLD LABEL") if suffix == "00" else (r.agency_name,)
        owners.append(
            identity.Owner(
                "WI00502",
                code,
                "WI00502" + suffix,
                r.agency_name,
                names,
                r.data_year,
                r.population_group,
                r.county_codes,
                r.line_number,
                r.line_sha256,
            )
        )
    monkeypatch.setattr(identity, "seed", lambda: owners)


def v2_suffix(record):
    """Show that the original v2 hash really does collide on these names."""
    chars = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    index = int(hashlib.sha256(record.agency_name.encode()).hexdigest(), 16)
    return "Z" + chars[index % len(chars)]
