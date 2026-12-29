"""Place a county a landscape file names on a county of the shared geography.

From plan year 2017 a file gives each county's five-digit code. Before that
it gives a name without the word County or Parish, so the name is matched to
the shared geography's names within the state. Matching is exact once case,
spaces, periods, apostrophes, hyphens, accents and the spelling of Saint are
set aside; nothing is guessed. The ten names the 2014 file misspells or
shortens are listed below one by one, each read against the 2015 file, which
names every other county of those six states and spells these ten in full. A
bare name such as ``Fairfax`` is the county,
as CMS uses it (the 2017 files give it Fairfax County's code), and the city
is ``Fairfax City``; a bare name with no such county, such as ``Norfolk``, is
the independent city.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass

from data_ingestion_toolbox.cms_ltc.registry import USPS_TO_FIPS
from data_ingestion_toolbox.cms_ltc.silver_cms_ltc.parse import compact_county_name

from .parse import CountyKey

#: Words a county carries in the shared geography and CMS leaves out. "City"
#: is not one of them: it tells an independent city from a county.
_COUNTY_WORD = re.compile(
    r"\s+(CITY AND BOROUGH|CENSUS AREA|MUNICIPALITY|BOROUGH|COUNTY|PARISH)$"
)
_CITY = "CITY"

#: (state, name as the 2014 file has it) -> the county's name.
_SOURCE_SPELLINGS = {
    ("AK", "NORTHWEST ARTIC"): "NORTHWEST ARCTIC",
    ("LA", "E. BATON ROUGE"): "EAST BATON ROUGE",
    ("LA", "ST. JOHN BAPTIST"): "ST. JOHN THE BAPTIST",
    ("LA", "W. BATON ROUGE"): "WEST BATON ROUGE",
    ("NE", "SCOTT BLUFF"): "SCOTTS BLUFF",
    ("PA", "NORTHUMBERLND"): "NORTHUMBERLAND",
    ("VA", "MANASSUS CITY"): "MANASSAS CITY",
    ("VA", "MANASSUS PARK CITY"): "MANASSAS PARK CITY",
    ("VA", "NORTHUMBERLND"): "NORTHUMBERLAND",
    ("WI", "MENOMONEE"): "MENOMINEE",
}


@dataclass(frozen=True)
class Placement:
    status: str
    geo_id: str | None = None
    geo_sk: int | None = None
    match: str | None = None


def name_key(name: str) -> str:
    words = " ".join(name.upper().split())
    words = _COUNTY_WORD.sub("", re.sub(r"\bSAINT(E?)\b", r"ST\1", words))
    return re.sub(r"[^A-Z]", "", compact_county_name(words))


def place_counties(
    named: Iterable[CountyKey],
    #: (geo_id, geo_sk, two-digit state code, name) of every county.
    reference: Iterable[tuple[str, int, str, str]],
) -> dict[CountyKey, Placement]:
    """Where each named county is, or why it could not be placed."""
    by_id: dict[str, int] = {}
    by_name: dict[tuple[str, str], set[str]] = defaultdict(set)
    for geo_id, geo_sk, state_fips, name in reference:
        by_id[geo_id] = geo_sk
        by_name[(state_fips, name_key(name))].add(geo_id)

    placed: dict[CountyKey, Placement] = {}
    for county in named:
        state = USPS_TO_FIPS[county.state_code]
        if county.county_fips is not None:
            geo_id = f"state:{state}|county:{county.county_fips[2:]}"
            placed[county] = (
                Placement("resolved", geo_id, by_id[geo_id], "code")
                if geo_id in by_id
                else Placement("unmapped", geo_id)
            )
            continue
        respelled = _SOURCE_SPELLINGS.get(
            (county.state_code, county.county_name.upper())
        )
        key = name_key(respelled or county.county_name)
        match = "source_spelling" if respelled else "name"
        found = by_name.get((state, key), set())
        if not found:
            match = "independent_city"
            found = by_name.get((state, key + _CITY), set())
        if len(found) == 1:
            (geo_id,) = found
            placed[county] = Placement("resolved", geo_id, by_id[geo_id], match)
        else:
            placed[county] = Placement("ambiguous" if found else "unmapped")

    # Two names of one file on one county: neither is certain.
    claims: dict[str, list[CountyKey]] = defaultdict(list)
    for county, placement in placed.items():
        if placement.status == "resolved":
            claims[str(placement.geo_id)].append(county)
    for claimants in claims.values():
        if len(claimants) > 1:
            for county in claimants:
                placed[county] = Placement("ambiguous")
    return placed
