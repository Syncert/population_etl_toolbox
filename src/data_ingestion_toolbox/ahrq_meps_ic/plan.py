"""The MEPS files one scheduled run captures (see ``utility.backfill``).

The period is the survey year and its slices are the files the registry
lists for that year. A run captures the newest survey year -- AHRQ replaced
the 2024 workbooks six months after posting them -- and every registered year
a file of which has never been published, so a fresh warehouse loads every
year on its first scheduled run and later runs read one.
"""

from __future__ import annotations

from typing import Any

from data_ingestion_toolbox.ahrq_meps_ic.registry import (
    files_for_year,
    registered_years,
)
from data_ingestion_toolbox.utility.backfill import (
    answered_periods,
    fetch_answered_slices,
    plan_capture,
)

RECENT_YEARS = 1

ANSWERED_SLICES_SQL = """
    SELECT DISTINCT survey_year, file_scope
    FROM control.ahrq_meps_ic_file
    WHERE status = ANY(%s)
"""


def answered_years(connection: Any) -> set[int]:
    """The survey years every registered file of which has been published."""
    rows = fetch_answered_slices(connection, ANSWERED_SLICES_SQL, ())
    return answered_periods(
        ((int(year), str(scope)) for year, scope in rows),
        lambda year: [item.scope for item in files_for_year(year)],
    )


def years_to_capture(
    conf: dict[str, Any] | None,
    answered: set[int] | frozenset[int] = frozenset(),
) -> list[int]:
    """The revision window and each year never answered in full."""
    years = registered_years()
    return list(
        plan_capture(
            years,
            years[-RECENT_YEARS:],
            answered,
            history=bool(conf and conf.get("history")),
        )
    )
