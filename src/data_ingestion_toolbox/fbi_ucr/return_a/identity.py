"""Permanent Return A exceptions to the ordinary seven characters plus 00."""

from __future__ import annotations

import csv
import re
from collections.abc import Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Owner:
    ori7: str
    agency_key: str
    ori: str
    canonical_name: str
    source_names: tuple[str, ...]
    first_data_year: int
    first_group: str
    first_counties: tuple[int, ...]
    first_line: int
    first_sha256: str

    @property
    def key(self) -> tuple[str, str]:
        return self.ori7, self.agency_key


def normalize(name: str) -> str:
    return " ".join(name.upper().split())


def seed() -> list[Owner]:
    """Read the reviewed exceptions at load time. Revisions require a contract bump."""
    with (
        Path(__file__)
        .with_name("agency_codes.csv")
        .open(encoding="utf-8", newline="") as f
    ):
        return [
            Owner(
                row["ori7"],
                row["agency_key"],
                row["preferred_ori"],
                row["canonical_name"],
                (row["canonical_name"], *filter(None, row["aliases"].split("|"))),
                int(row["first_data_year"]),
                row["first_group"],
                tuple(map(int, row["first_counties"].split())),
                int(row["first_line"]),
                row["first_sha256"],
            )
            for row in csv.DictReader(f)
        ]


def _free_code(prefix: str, taken: set[str]) -> str:
    for marker in "ZY":
        for digit in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ":
            candidate = prefix + marker + digit
            if candidate not in taken:
                return candidate
    raise ValueError(f"no free Return A ORI for {prefix}")


def allocate(
    proposed: Iterable[Owner],
    previous: Iterable[Owner] = (),
    occupied: Iterable[str] = (),
) -> list[Owner]:
    """Resolve the complete seed before reading any one year's membership."""
    existing = {row.key: row for row in previous}
    reserved = set(occupied) | {row.ori for row in existing.values()}
    rows = sorted(proposed, key=lambda row: row.key)
    preferred = {row.ori for row in rows}
    if (
        not rows
        or len(preferred) != len(rows)
        or len({row.key for row in rows}) != len(rows)
    ):
        raise ValueError("empty or duplicate Return A identity seed")
    result = []
    aliases: set[tuple[str, str]] = set()
    for row in rows:
        if (
            not row.agency_key
            or not row.ori.startswith(row.ori7)
            or len(row.ori7) != 7
            or not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{5}(00|[ZY][0-9A-Z])", row.ori)
            or not re.fullmatch(r"[0-9a-f]{64}", row.first_sha256)
            or row.canonical_name not in row.source_names
        ):
            raise ValueError(f"invalid Return A owner {row.key}")
        for name in row.source_names:
            alias = row.ori7, normalize(name)
            if not alias[1] or alias in aliases:
                raise ValueError(f"ambiguous Return A alias {alias}")
            aliases.add(alias)
        old = existing.pop(row.key, None)
        if old:
            # A directory collision may have changed the initial proposal.
            # A later seed cannot take that allocation back, or move 00.
            if (
                old.ori.endswith("00") != row.ori.endswith("00")
                or not set(old.source_names).issubset(row.source_names)
                or replace(
                    old,
                    ori=row.ori,
                    canonical_name=row.canonical_name,
                    source_names=row.source_names,
                )
                != row
            ):
                raise ValueError(f"changed Return A owner {row.key}")
            row = replace(row, ori=old.ori)
        elif not row.ori.endswith("00") and row.ori in reserved:
            row = replace(row, ori=_free_code(row.ori7, reserved | preferred))
        reserved.add(row.ori)
        result.append(row)
    if existing:
        raise ValueError(f"missing Return A owners {sorted(existing)}")
    return result


def lock_namespace(cursor: Any) -> None:
    """Serialize allocation with the CDE dimension writer until commit."""
    cursor.execute(
        "LOCK TABLE control.fbi_return_a_agency_code IN SHARE ROW EXCLUSIVE MODE"
    )


def reserve(cursor: Any) -> list[Owner]:
    """Apply the seed in this year's transaction. No cache survives rollback."""
    lock_namespace(cursor)
    cursor.execute("""
        SELECT ori7, agency_key, ori, canonical_name, source_names,
               first_data_year, first_group, first_counties, first_line, first_sha256
          FROM control.fbi_return_a_agency_code
    """)
    previous = [
        Owner(*row[:4], tuple(row[4]), *row[5:7], tuple(row[7]), *row[8:])
        for row in cursor.fetchall()
    ]
    proposals = seed()
    occupied = set()
    if len(previous) < len(proposals):
        cursor.execute("""
            SELECT ori FROM silver_fbi.dim_agency WHERE RIGHT(ori, 2) ~ '^[ZY]'
            UNION
            SELECT ori FROM silver_fbi.agency_revision WHERE RIGHT(ori, 2) ~ '^[ZY]'
        """)
        occupied = {ori for (ori,) in cursor.fetchall()}
    owners = allocate(proposals, previous, occupied)
    changes = set(owners) - set(previous)
    if changes:
        cursor.executemany(
            """
            INSERT INTO control.fbi_return_a_agency_code (
                ori7, agency_key, ori, canonical_name, source_names,
                first_data_year, first_group, first_counties, first_line, first_sha256
            ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (ori7, agency_key) DO UPDATE
               SET canonical_name = EXCLUDED.canonical_name,
                   source_names = EXCLUDED.source_names
        """,
            [
                (
                    o.ori7,
                    o.agency_key,
                    o.ori,
                    o.canonical_name,
                    list(o.source_names),
                    o.first_data_year,
                    o.first_group,
                    list(o.first_counties),
                    o.first_line,
                    o.first_sha256,
                )
                for o in changes
            ],
        )
    return owners


def check_directory(cursor: Any, scope: dict) -> None:
    lock_namespace(cursor)
    cursor.execute(
        """
        SELECT revision.ori
          FROM silver_fbi.agency_revision AS revision
          JOIN control.fbi_return_a_agency_code AS owner USING (ori)
         WHERE revision.run_id = %(run_id)s AND RIGHT(owner.ori, 2) <> '00'
         LIMIT 1
    """,
        scope,
    )
    if collision := cursor.fetchone():
        raise ValueError(
            f"CDE ORI {collision[0]} already allocated to Return A: the FBI's"
            " directory now holds a real agency under a code this warehouse gave a"
            " Return A agency that shares a seven-character code"
            " (control.fbi_return_a_agency_code). The CDE directory load stopped"
            " and wrote nothing for this run, so the two agencies are not merged."
            " What to do: move the Return A agency to a free marked code (its row"
            " in fbi_ucr/return_a/agency_codes.csv and in"
            " control.fbi_return_a_agency_code, with a parser-contract bump and a"
            " --from-stored rerun of its years), then run the CDE load again."
        )
