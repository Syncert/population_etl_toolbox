"""The registered religion census study files and the figures read from them.

Read on 2026-12-03. ARDA's file pages (``thearda.com/data-archive?fid=<id>``,
Downloads tab) link each study's Stata file and its variable-description
codebook to OSF; the OSF ids below are those links. The ASARB 2020 workbooks
are linked from ``usreligioncensus.org/node/1639`` ("updated on June 23,
2023").

Each ARDA study file is one row per area (county or state) and one column per
figure: a group's churches or congregations, members, adherents, or (2000 and
2010) its rate of adherence per 1,000 population, plus the file's own totals
for all groups and the population the study used. The Stata file truncates
variable labels at 80 characters, so labels are read from the codebook,
which lists every variable in the same order with its full label.

The 2020 workbooks are long: one row per area (and group). ASARB writes the
shares as fractions ("Adherents as % of Population" 0.486 for the nation),
and leaves the adherent figures empty for a group that reported
congregations only.

Figures are kept as each study published them. Groups are not matched across
studies: a group's code, name and the figures it reported belong to its
study.
"""

from __future__ import annotations

from dataclasses import dataclass

PARSER_CONTRACT_VERSION = "religion_census_study:v1"

ARDA_DOWNLOAD_URL = "https://osf.io/download/{osf_id}"
USRC_BASE_URL = "https://www.usreligioncensus.org/sites/default/files/2023-06"

#: Who may see a study's figures on the site and the API. ASARB's terms
#: (usreligioncensus.org FAQ, read 2026-12-03) allow use for "studies or
#: reports or analyses" but "not ... to redistribute or repost the data"
#: without its permission; that covers the 2000, 2010 and 2020 studies. The
#: 1980 and 1990 ARDA pages say only that the data "may not be sold". A study
#: not ``served`` stays in silver for analysis and is left out of gold.
SERVED = "served"
AWAITING_PERMISSION = "awaiting_permission"


@dataclass(frozen=True)
class Measure:
    measure_id: str
    label: str
    unit: str
    basis: str


MEASURES: tuple[Measure, ...] = (
    Measure(
        "congregations",
        "Congregations",
        "congregations",
        "congregations (churches, in the 1952-1990 studies) the reporting groups counted in the area",
    ),
    Measure(
        "members",
        "Members",
        "people",
        "full or communicant members as each reporting group counted them (1952-1990 studies)",
    ),
    Measure(
        "adherents",
        "Adherents",
        "people",
        "members, their children and others who regularly attend, as each reporting group counted them",
    ),
    Measure(
        "adherents_per_1000",
        "Adherents per 1,000 residents",
        "per 1,000 residents",
        "the study's own rate of adherence per 1,000 population (2000 and 2010 studies)",
    ),
    Measure(
        "adherents_share_of_population",
        "Adherents as a share of residents",
        "fraction of residents",
        "ASARB's 'Adherents as % of Population', a fraction of the 2020 population (2020 study)",
    ),
    Measure(
        "adherents_share_of_all_adherents",
        "Share of all adherents",
        "fraction of adherents",
        "ASARB's 'Adherents as % of Total Adherents': a group's share of the adherents of every reporting group (2020 study)",
    ),
    Measure(
        "congregations_per_100k",
        "Congregations per 100,000 residents",
        "per 100,000 residents",
        "ASARB's 'Congregations per 100,000 Population' (2020 study)",
    ),
    Measure(
        "study_population",
        "Population the study used",
        "people",
        "the total population the study published beside its counts (the census nearest the study year)",
    ),
)

MEASURE_IDS = frozenset(measure.measure_id for measure in MEASURES)

#: Variable-name endings of each figure, for a codebook label that names no
#: figure (ARDA truncates a few long labels before the figure's name).
NAME_SUFFIXES: dict[str, tuple[str, ...]] = {
    "adherents_per_1000": ("rate", "rt"),
    "congregations": ("cng", "cg", "c"),
    "members": ("mem", "m"),
    "adherents": ("adh", "ad", "a"),
}


@dataclass(frozen=True)
class AreaColumns:
    """How an ARDA file names its areas."""

    level: str  # county or state
    fips: str | None = None  # full county FIPS (or state FIPS on a state file)
    state: str | None = None
    county: str | None = None
    name: str | None = None
    #: A state file that carries only the state's name.
    state_name: str | None = None


@dataclass(frozen=True)
class RegisteredFile:
    file_key: str
    url: str
    #: ``dta``, ``codebook`` or ``xlsx``.
    kind: str
    #: The ARDA file id, or None for an ASARB workbook.
    arda_fid: str | None = None


@dataclass(frozen=True)
class Study:
    study_key: str
    study_year: int
    title: str
    publisher: str
    #: ``arda_dta`` (a Stata file and its codebook) or ``usrc_xlsx``.
    layout: str
    files: tuple[RegisteredFile, ...]
    geo_levels: tuple[str, ...]
    publication: str
    #: What is known of who took part, from the file's ARDA description.
    participation_note: str
    areas: AreaColumns | None = None
    #: Variables that identify the area, never read as figures.
    id_variables: tuple[str, ...] = ()
    #: Group keys the study publishes as religious-tradition families.
    families: tuple[str, ...] = ()
    #: Variables read for nothing: the 2000 study's ADJUSTED adherents and rate
    #: are Finke and Scheitle's estimates, not the reported counts.
    skipped_variables: tuple[str, ...] = ()


def _arda(fid: str, dta: str, codebook: str) -> tuple[RegisteredFile, ...]:
    return (
        RegisteredFile(f"{fid}:dta", ARDA_DOWNLOAD_URL.format(osf_id=dta), "dta", fid),
        RegisteredFile(
            f"{fid}:codebook",
            ARDA_DOWNLOAD_URL.format(osf_id=codebook),
            "codebook",
            fid,
        ),
    )


_GLENMARY = "Glenmary Research Center (ARDA file)"
_NCC = "National Council of the Churches of Christ in the U.S.A. (ARDA file)"
_ASARB_ARDA = "Association of Statisticians of American Religious Bodies (ARDA file)"
_ASARB = "Association of Statisticians of American Religious Bodies"

_NOTE_1952 = (
    "114 of the 251 religious bodies listed in the Yearbook of American Churches "
    "took part. Totals cover only those bodies."
)
_NOTE_1971 = (
    "Bodies listed in the Yearbook of American Churches were invited; the "
    "totals cover only the bodies that took part."
)
_NOTE_1980 = (
    "Judeo-Christian bodies listed in the Yearbook of American and Canadian "
    "Churches were invited; the totals cover only the bodies that took part."
)
_NOTE_1990 = (
    "133 of 246 invited Judeo-Christian bodies took part; 15 declined and 80 did "
    "not answer. Totals cover only the bodies that took part."
)
_NOTE_2000 = (
    "149 religious bodies are included, with Jewish and Muslim estimates. Most "
    "historically African American denominations are missing, so totals are "
    "low where many residents belong to them."
)
_NOTE_2010 = (
    "236 of 296 invited groups are included; 4 declined and 49 did not answer. "
    "83 reported congregations only."
)
_NOTE_2020 = (
    "372 religious bodies are included: 217 reported congregations and "
    "adherents, 155 congregations only. Seven historically African American "
    "groups are underrepresented."
)

STUDIES: tuple[Study, ...] = (
    Study(
        "cms1952_county",
        1952,
        "Churches and Church Membership in the United States, 1952 (Counties)",
        _NCC,
        "arda_dta",
        _arda("CMS52CNT", "e68u5", "d4gyk"),
        ("county",),
        SERVED,
        _NOTE_1952,
        AreaColumns("county", state="stcode", county="ccode", name="cname"),
        ("stcode", "ccode"),
    ),
    Study(
        "cms1952_state",
        1952,
        "Churches and Church Membership in the United States, 1952 (States)",
        _NCC,
        "arda_dta",
        _arda("CMS52ST", "8sx5h", "d9ekt"),
        ("state",),
        SERVED,
        _NOTE_1952,
        AreaColumns("state", state="stcode"),
        ("stcode",),
    ),
    Study(
        "cms1971_county",
        1971,
        "Churches and Church Membership in the United States, 1971 (Counties)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS71CNT", "wk3tu", "27yu4"),
        ("county",),
        SERVED,
        _NOTE_1971,
        AreaColumns("county", fips="fips", name="name"),
        ("state", "county", "fips"),
    ),
    Study(
        "cms1971_state",
        1971,
        "Churches and Church Membership in the United States, 1971 (States)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS71ST", "9xaqt", "wumxz"),
        ("state",),
        SERVED,
        _NOTE_1971,
        AreaColumns("state", state_name="name"),
    ),
    Study(
        "cms1980_county",
        1980,
        "Churches and Church Membership in the United States, 1980 (Counties)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS80CNT", "64ycg", "tbqax"),
        ("county",),
        SERVED,
        _NOTE_1980,
        AreaColumns("county", fips="fips", name="name"),
        ("state", "county", "fips"),
    ),
    Study(
        "cms1980_state",
        1980,
        "Churches and Church Membership in the United States, 1980 (States)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS80ST", "bsugq", "sxcth"),
        ("state",),
        SERVED,
        _NOTE_1980,
        AreaColumns("state", state="state", name="statena"),
        ("state",),
    ),
    Study(
        "cms1990_county",
        1990,
        "Churches and Church Membership in the United States, 1990 (Counties)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS90CNT", "tbksv", "9gz5d"),
        ("county",),
        SERVED,
        _NOTE_1990,
        AreaColumns("county", fips="fips", name="name"),
        ("state", "county", "fips"),
    ),
    Study(
        "cms1990_state",
        1990,
        "Churches and Church Membership in the United States, 1990 (States)",
        _GLENMARY,
        "arda_dta",
        _arda("CMS90ST", "ESCJA", "SZJB4"),
        ("state",),
        SERVED,
        _NOTE_1990,
        AreaColumns("state", state="state", name="statena"),
        ("state",),
    ),
    Study(
        "rcms2000_county",
        2000,
        "Religious Congregations and Membership Study, 2000 (County File)",
        _ASARB_ARDA,
        "arda_dta",
        _arda("RCMSCY", "vf3x4", "8tx3y"),
        ("county",),
        AWAITING_PERMISSION,
        _NOTE_2000,
        AreaColumns("county", fips="fip", name="county"),
        ("fip", "stcod", "ctycod"),
        families=("MAIN", "EVAN", "ORTH", "OTHER"),
        skipped_variables=("adjad", "adjrate"),
    ),
    Study(
        "rcms2000_state",
        2000,
        "Religious Congregations and Membership Study, 2000 (State File)",
        _ASARB_ARDA,
        "arda_dta",
        _arda("RCMSST", "qacf8", "m3fyw"),
        ("state",),
        AWAITING_PERMISSION,
        _NOTE_2000,
        AreaColumns("state", state="fip", name="statenam"),
        ("fip",),
        families=("MAIN", "EVAN", "ORTH", "OTHER"),
        skipped_variables=("adjad", "adjrate"),
    ),
    Study(
        "rcms2010_county",
        2010,
        "Religious Congregations and Membership Study, 2010 (County File)",
        _ASARB_ARDA,
        "arda_dta",
        _arda("RCMSCY10", "hty2b", "neqmt"),
        ("county",),
        AWAITING_PERMISSION,
        _NOTE_2010,
        AreaColumns("county", fips="fips", name="cntyname"),
        ("fips", "stcode", "cntycode"),
        families=("EVAN", "BPRT", "MPRT", "CATH", "ORTH", "OTH"),
    ),
    Study(
        "rcms2010_state",
        2010,
        "Religious Congregations and Membership Study, 2010 (State File)",
        _ASARB_ARDA,
        "arda_dta",
        _arda("RCMSST10", "f6yz9", "tya8g"),
        ("state",),
        AWAITING_PERMISSION,
        _NOTE_2010,
        AreaColumns("state", state="stcode", name="stname"),
        ("stcode",),
        families=("EVAN", "BPRT", "MPRT", "CATH", "ORTH", "OTH"),
    ),
    Study(
        "usrc2020",
        2020,
        "2020 U.S. Religion Census: Religious Congregations & Membership Study",
        _ASARB,
        "usrc_xlsx",
        (
            RegisteredFile(
                "usrc2020:summaries",
                f"{USRC_BASE_URL}/2020_USRC_Summaries.xlsx",
                "xlsx",
            ),
            RegisteredFile(
                "usrc2020:group_detail",
                f"{USRC_BASE_URL}/2020_USRC_Group_Detail.xlsx",
                "xlsx",
            ),
        ),
        ("nation", "state", "county"),
        AWAITING_PERMISSION,
        _NOTE_2020,
    ),
)

STUDY_KEYS = frozenset(study.study_key for study in STUDIES)
FILES: tuple[RegisteredFile, ...] = tuple(f for study in STUDIES for f in study.files)

#: The 2020 workbooks: (file key, sheet, geo level, header row).
USRC_SUMMARY_SHEETS: tuple[tuple[str, str], ...] = (
    ("nation", "2020 US Summary"),
    ("state", "2020 State Summary"),
    ("county", "2020 County Summary"),
)
USRC_GROUP_SHEETS: tuple[tuple[str, str], ...] = (
    ("nation", "2020 Group by Nation"),
    ("state", "2020 Group by State"),
    ("county", "2020 Group by County"),
)
#: Workbook header text -> measure, for totals and for groups.
USRC_SUMMARY_COLUMNS: dict[str, str] = {
    "2020 Population": "study_population",
    "Congregations": "congregations",
    "Adherents": "adherents",
    "Congregations per 100,000 Population": "congregations_per_100k",
    # The county sheet capitalises "Per".
    "Congregations Per 100,000 Population": "congregations_per_100k",
    "Adherents as % of Population": "adherents_share_of_population",
}
USRC_GROUP_COLUMNS: dict[str, str] = {
    "Congregations": "congregations",
    "Adherents": "adherents",
    "Adherents as % of Total Adherents": "adherents_share_of_all_adherents",
    "Adherents as % of Population": "adherents_share_of_population",
    "Adherents as % of Total Population": "adherents_share_of_population",
}

#: State names as the 1971 state file writes them (it carries no code).
STATE_NAME_FIPS: dict[str, str] = {
    "ALABAMA": "01", "ALASKA": "02", "ARIZONA": "04", "ARKANSAS": "05",
    "CALIFORNIA": "06", "COLORADO": "08", "CONNECTICUT": "09", "DELAWARE": "10",
    "DISTRICT OF COLUMBIA": "11", "FLORIDA": "12", "GEORGIA": "13", "HAWAII": "15",
    "IDAHO": "16", "ILLINOIS": "17", "INDIANA": "18", "IOWA": "19", "KANSAS": "20",
    "KENTUCKY": "21", "LOUISIANA": "22", "MAINE": "23", "MARYLAND": "24",
    "MASSACHUSETTS": "25", "MICHIGAN": "26", "MINNESOTA": "27", "MISSISSIPPI": "28",
    "MISSOURI": "29", "MONTANA": "30", "NEBRASKA": "31", "NEVADA": "32",
    "NEW HAMPSHIRE": "33", "NEW JERSEY": "34", "NEW MEXICO": "35", "NEW YORK": "36",
    "NORTH CAROLINA": "37", "NORTH DAKOTA": "38", "OHIO": "39", "OKLAHOMA": "40",
    "OREGON": "41", "PENNSYLVANIA": "42", "RHODE ISLAND": "44",
    "SOUTH CAROLINA": "45", "SOUTH DAKOTA": "46", "TENNESSEE": "47", "TEXAS": "48",
    "UTAH": "49", "VERMONT": "50", "VIRGINIA": "51", "WASHINGTON": "53",
    "WEST VIRGINIA": "54", "WISCONSIN": "55", "WYOMING": "56",
}  # fmt: skip


def study(study_key: str) -> Study:
    for registered in STUDIES:
        if registered.study_key == study_key:
            return registered
    raise KeyError(study_key)
