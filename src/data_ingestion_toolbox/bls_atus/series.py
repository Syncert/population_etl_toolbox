"""The ATUS series this source reads, as BLS's series list names them.

Chosen from BLS's ``tu.series`` and ``tu.actcode`` by
``scripts/select_bls_atus_series.py``; the title is the series title BLS gave
in that list. DQ-ATUS-004 warns when the API's catalog later gives a
registered series another title, which would mean BLS redefined it.
Regenerate this file with the script rather than editing it by hand.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Series:
    series_id: str
    #: ``activity``: time in an activity; ``company``: time alone or with
    #: others.
    topic: str
    title: str


SERIES: tuple[Series, ...] = (
    Series(
        "TUU10101AA01011987",
        "activity",
        "Avg hrs per day - Working and work-related activities (includes travel)",
    ),
)
