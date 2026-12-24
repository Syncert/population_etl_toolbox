"""Every source's fact can name the response it came from, and say what it is.

Covers: DB-055 -- five of seven silver facts carry `capture_id` and a
        `value_status`. The two largest -- ACS and BLS -- carried neither, so
        a value the provider withheld was dropped between the revision, which
        records the withholding, and the fact, which keeps only a number. A
        consumer cannot tell a cell the provider suppressed from one it never
        published, and `AGENTS.md`'s rule against silently converting a
        suppressed value is about exactly that loss of meaning.

Every source is checked, against its own vocabulary rather than a single
spelling: FBI says `reported`/`not_reported` where the others say
`valid`/`missing`, and both are the provider's distinction rather than this
repository's preference.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
SRC = REPOSITORY_ROOT / "src/data_ingestion_toolbox"


@dataclass(frozen=True)
class FactContract:
    """One source's silver fact, and what its own vocabulary calls a value."""

    source: str
    ddl: Path
    relation: str
    #: The token that means "the provider published a number here". The check
    #: tying it to a non-null `value` is what this module grades.
    published_token: str
    #: PEP is the one source with nothing to withhold: its fact declares
    #: `value NUMERIC NOT NULL`, because an estimate the Bureau did not
    #: publish is a row it does not publish at all. A status column there
    #: would have exactly one value.
    can_withhold: bool = True
    #: The column the status is about. ACS calls its number `estimate_value`
    #: and reserves `value` for the served contract, so a guard that assumed
    #: one name would ask ACS for a constraint on a column its fact does not
    #: have.
    value_column: str = "value"


FACTS = [
    FactContract(
        "USDA_ERS",
        SRC / "usda_ers/DDL/silver_usda_ers.sql",
        "silver_usda_ers.fact_observation",
        "valid",
    ),
    FactContract(
        "NCES_CCD",
        SRC / "nces_ccd/DDL/silver_nces_ccd.sql",
        "silver_nces_ccd.school_count",
        "valid",
    ),
    FactContract(
        "FHFA_HPI",
        SRC / "fhfa_hpi/DDL/silver_fhfa_hpi.sql",
        "silver_fhfa_hpi.fact_observation",
        "valid",
    ),
    FactContract(
        "FEMA_NRI",
        SRC / "fema_nri/DDL/silver_fema_nri.sql",
        "silver_fema_nri.nri_fact",
        "valid",
    ),
    FactContract(
        "ELECTIONS",
        SRC / "elections/DDL/silver_elections.sql",
        "silver_elections.candidate_result",
        "valid",
        # A vote count MEDSL leaves as NA is quarantined, not kept: a
        # candidate row with no count is a row the warehouse does not hold.
        can_withhold=False,
        value_column="candidate_votes",
    ),
    FactContract(
        "CENSUS_GOVFIN",
        SRC / "census_govfin/DDL/silver_census_govfin.sql",
        "silver_census_govfin.fact_observation",
        "valid",
    ),
    FactContract(
        "FCC_BDC",
        SRC / "fcc_bdc/DDL/silver_fcc_bdc.sql",
        "silver_fcc_bdc.availability_row",
        "valid",
        # A row carries six shares; the 100/20 share is the one every
        # published measure's status speaks for.
        value_column="speed_100_20",
    ),
    FactContract(
        "NOAA_NORMALS",
        SRC / "noaa_normals/DDL/silver_noaa_normals.sql",
        "silver_noaa_normals.station_normal",
        "valid",
    ),
    FactContract(
        "NOAA_CLIMDIV",
        SRC / "noaa_climdiv/DDL/silver_noaa_climdiv.sql",
        "silver_noaa_climdiv.county_month",
        "valid",
    ),
    # A Table 9 heading line is printed `null`: `missing`, with no amount.
    FactContract(
        "TREASURY_MTS",
        SRC / "treasury_mts/DDL/silver_treasury_mts.sql",
        "silver_treasury_mts.statement_line",
        "valid",
        value_column="current_fytd_amount",
    ),
    # An amount USAspending writes as null is `missing`, with no amount.
    FactContract(
        "USASPENDING",
        SRC / "usaspending/DDL/silver_usaspending.sql",
        "silver_usaspending.geography_amount",
        "valid",
        value_column="amount",
    ),
    # A storm event is a record, not one number: each figure on it says
    # whether NCEI published it (`damage_property_status` and its CHECK), and
    # the counts served are derived from the events.
    FactContract(
        "NOAA_STORM_EVENTS",
        SRC / "noaa_storm_events/DDL/silver_noaa_storm_events.sql",
        "silver_noaa_storm_events.event",
        "valid",
        can_withhold=False,
    ),
    FactContract(
        "EPA_AQS",
        SRC / "epa_aqs/DDL/silver_epa_aqs.sql",
        "silver_epa_aqs.monitor_fact",
        "valid",
    ),
    FactContract(
        "CENSUS_LODES",
        SRC / "census_lodes/DDL/silver_census_lodes.sql",
        "silver_census_lodes.fact_area",
        "valid",
    ),
    FactContract(
        "CENSUS_CBP",
        SRC / "census_cbp/DDL/silver_census_cbp.sql",
        "silver_census_cbp.fact_observation",
        "valid",
    ),
    FactContract(
        "IRS_MIGRATION",
        SRC / "irs_migration/DDL/silver_irs_migration.sql",
        "silver_irs_migration.fact_flow",
        "valid",
        # Three measures share one status; returns is the one SOI deletes by.
        value_column="returns",
    ),
    FactContract(
        "IRS_SOI",
        SRC / "irs_soi/DDL/silver_irs_soi.sql",
        "silver_irs_soi.fact_observation",
        "valid",
    ),
    FactContract(
        "BEA",
        SRC / "bea/DDL/silver_bea.sql",
        "silver_bea.fact_observation",
        "valid",
    ),
    # A withheld figure is `missing` with its reason.
    FactContract(
        "AHRQ_MEPS_IC",
        SRC / "ahrq_meps_ic/DDL/silver_ahrq_meps_ic.sql",
        "silver_ahrq_meps_ic.fact_figure",
        "valid",
    ),
    # An estimate BLS does not publish is `missing` with its footnote.
    FactContract(
        "BLS_ATUS",
        SRC / "bls_atus/DDL/silver_bls_atus.sql",
        "silver_bls_atus.fact_figure",
        "valid",
    ),
    # A blank cell is `missing` with its reason.
    FactContract(
        "NYFED_HHDC",
        SRC / "nyfed_hhdc/DDL/silver_nyfed_hhdc.sql",
        "silver_nyfed_hhdc.fact_figure",
        "valid",
    ),
    # A withheld count or a modeled rate is `missing` with its reason.
    FactContract(
        "CDC_INJURY_DEATHS",
        SRC / "cdc_injury_deaths/DDL/silver_cdc_injury_deaths.sql",
        "silver_cdc_injury_deaths.fact_figure",
        "valid",
    ),
    # A county with no plan of a metal level is `missing` with its reason.
    FactContract(
        "CMS_MARKETPLACE",
        SRC / "cms_marketplace/DDL/silver_cms_marketplace.sql",
        "silver_cms_marketplace.fact_figure",
        "valid",
    ),
    FactContract(
        "DOL_CHILDCARE",
        SRC / "dol_childcare/DDL/silver_dol_childcare.sql",
        "silver_dol_childcare.fact_price",
        "valid",
    ),
    FactContract(
        "EIA",
        SRC / "eia/DDL/silver_eia.sql",
        "silver_eia.fact_retail_price",
        "valid",
    ),
    FactContract(
        "HUD_FMR_IL",
        SRC / "hud_fmr_il/DDL/silver_hud_fmr_il.sql",
        "silver_hud_fmr_il.fact_observation",
        "valid",
    ),
    FactContract(
        "BLS",
        SRC / "bls/DDL/silver_bls.sql",
        "silver_bls.fact_labor_statistics",
        "valid",
    ),
    FactContract(
        "BLS_QCEW",
        SRC / "bls_qcew/DDL/silver_bls_qcew.sql",
        "silver_bls_qcew.fact_observation",
        "valid",
    ),
    FactContract(
        "CDC",
        SRC / "cdc/DDL/silver_cdc.sql",
        "silver_cdc.fact_health_observation",
        "valid",
    ),
    FactContract(
        "CENSUS_ACS",
        SRC / "census_acs/DDL/silver_census.sql",
        "silver_census.fact_demographics",
        "valid",
        value_column="estimate_value",
    ),
    FactContract(
        "CENSUS_BPS",
        SRC / "census_bps/DDL/silver_census_bps.sql",
        "silver_census_bps.fact_observation",
        "valid",
    ),
    FactContract(
        "CENSUS_PEP",
        SRC / "census_pep/DDL/silver_pep.sql",
        "silver_pep.fact_population_estimate",
        "valid",
        can_withhold=False,
    ),
    FactContract(
        "CENSUS_SAIPE_SAHIE",
        SRC / "census_saipe_sahie/DDL/silver_census_sae.sql",
        "silver_census_sae.fact_estimate",
        "valid",
    ),
    # A count the API returns as null is `missing`, with no number.
    FactContract(
        "CENSUS_DECENNIAL",
        SRC / "census_decennial/DDL/silver_census_decennial.sql",
        "silver_census_decennial.fact_count",
        "valid",
    ),
    # A blank CMS figure is `missing`, with no number.
    FactContract(
        "CMS_LTC",
        SRC / "cms_ltc/DDL/silver_cms_ltc.sql",
        "silver_cms_ltc.facility_count",
        "valid",
    ),
    # An IPEDS figure marked not applicable or not reported has no number.
    FactContract(
        "NCES_IPEDS",
        SRC / "nces_ipeds/DDL/silver_nces_ipeds.sql",
        "silver_nces_ipeds.institution_value",
        "valid",
    ),
    # An HHS weekly figure HHS suppressed (-999999) or left blank has no number.
    FactContract(
        "HHS_HOSPITAL_CAPACITY",
        SRC / "hhs_hospital_capacity/DDL/silver_hhs_hospital_capacity.sql",
        "silver_hhs_hospital_capacity.facility_week_value",
        "valid",
    ),
    # A CDC group is a count of published case records; a combination with no
    # record is a group the API does not return, so nothing is withheld here.
    FactContract(
        "CDC_COVID_CASES",
        SRC / "cdc_covid_cases/DDL/silver_cdc_covid_cases.sql",
        "silver_cdc_covid_cases.slice_group",
        "valid",
        can_withhold=False,
    ),
    # An ILINet figure CDC marks X is `not_published` with no number.
    FactContract(
        "CDC_ILINET",
        SRC / "cdc_ilinet/DDL/silver_cdc_ilinet.sql",
        "silver_cdc_ilinet.week_value",
        "valid",
    ),
    # A blank Report 28 cell is `blank`, an MV-1 dash `not_reported`, with no
    # number either way.
    FactContract(
        "VEHICLE_REGISTRATIONS",
        SRC / "vehicle_registrations/DDL/silver_vehicle_registrations.sql",
        "silver_vehicle_registrations.wisdot_count",
        "valid",
    ),
    # A 2020 group that reported congregations only is `not_reported` for its
    # adherent figures, with no number.
    FactContract(
        "RELIGION_CENSUS",
        SRC / "religion_census/DDL/silver_religion_census.sql",
        "silver_religion_census.figure",
        "valid",
    ),
    FactContract(
        "VEHICLE_REGISTRATIONS_MV1",
        SRC / "vehicle_registrations/DDL/silver_vehicle_registrations.sql",
        "silver_vehicle_registrations.fhwa_mv1_figure",
        "valid",
    ),
    FactContract(
        "FBI_UCR",
        SRC / "fbi_ucr/DDL/silver_fbi.sql",
        "silver_fbi.fact_crime_observation",
        "reported",
    ),
    FactContract(
        "FRED",
        SRC / "fred/DDL/silver_fred.sql",
        "silver_fred.fact_economic_indicators",
        "valid",
    ),
    FactContract(
        "USDA_NASS",
        SRC / "usda_nass/DDL/silver_nass.sql",
        "silver_nass.fact_crop_observation",
        "valid",
    ),
]

IDS = [contract.source for contract in FACTS]
WITHHOLDING = [contract for contract in FACTS if contract.can_withhold]
WITHHOLDING_IDS = [contract.source for contract in WITHHOLDING]


def _create_table_body(ddl: Path, relation: str) -> str:
    """The parenthesised body of one `CREATE TABLE`, and nothing else's."""
    text = ddl.read_text(encoding="utf-8")
    start = text.index(f"CREATE TABLE IF NOT EXISTS {relation} (")
    depth = 0
    for offset in range(text.index("(", start), len(text)):
        if text[offset] == "(":
            depth += 1
        elif text[offset] == ")":
            depth -= 1
            if depth == 0:
                return re.sub(r"\s+", " ", text[start : offset + 1])
    raise AssertionError(f"{relation} in {ddl.name} has an unbalanced body")


def test_every_source_package_declares_one_fact_here() -> None:
    """Covers: DB-055 — the table below is the seven sources, not a subset.

    A parametrised guard is only as complete as its list, and a source added
    without an entry would be silently exempt from every check in this module.
    The list is compared against the packages that own a `gold_*` subpackage,
    which is the same definition `test_warehouse_manifest.py` uses.
    """
    packages = {gold.parent.name for gold in SRC.glob("*/gold_*") if gold.is_dir()}
    declared = {contract.ddl.parent.parent.name for contract in FACTS}
    assert declared == packages, (
        f"these source packages declare no fact contract here, so nothing in "
        f"this module checks them: {sorted(packages - declared)}"
    )


@pytest.mark.parametrize("contract", FACTS, ids=IDS)
def test_the_fact_names_the_capture_it_was_parsed_from(contract: FactContract) -> None:
    """Covers: DB-055 — a served row can be traced to a verifiable response.

    `DQ-SHARED-001` verifies a capture's checksum. A fact with no `capture_id`
    cannot take part in that: nothing connects the number to the bytes it was
    read from, so "this row is what the provider sent" is not a claim the
    warehouse can answer.

    The reference may be direct or through the source's own revision relation
    -- PEP keys its fact on the revision's grain and inherits the capture
    reference from it, which is the stronger of the two because the fact
    cannot name a capture the revision did not parse.
    """
    body = _create_table_body(contract.ddl, contract.relation)
    assert re.search(r"\bcapture_id\b", body), (
        f"{contract.relation} carries no capture_id, so a served row cannot "
        f"be traced to the response it was parsed from"
    )
    direct = "raw_capture.response_capture(capture_id)" in body
    through_revision = "observation_revision(capture_id" in body
    assert direct or through_revision, (
        f"{contract.relation}'s capture_id is a bare column: it references "
        f"neither raw_capture.response_capture nor the source's revision, so "
        f"it can name a capture that is not there"
    )


@pytest.mark.parametrize("contract", WITHHOLDING, ids=WITHHOLDING_IDS)
def test_the_fact_says_why_a_value_is_absent(contract: FactContract) -> None:
    """Covers: DB-055 — a missing number is a status, not an empty column."""
    body = _create_table_body(contract.ddl, contract.relation)
    assert re.search(r"\bvalue_status\b", body), (
        f"{contract.relation} carries no value_status, so a value the "
        f"provider withheld is indistinguishable from one it never published"
    )


@pytest.mark.parametrize("contract", WITHHOLDING, ids=WITHHOLDING_IDS)
def test_a_published_value_cannot_be_absent(contract: FactContract) -> None:
    """Covers: DB-055 — the status and the number cannot disagree.

    This is the half that makes the status mean anything. A nullable `value`
    beside an unconstrained status lets a row claim the provider published a
    number while carrying none, which is worse than no status at all: a
    consumer reading the status believes it.

    `silver_fred.fact_economic_indicators` had the status and not the check.
    Its `value_status` even defaults to `valid`, so a writer that set no
    status at all produced a row asserting a published value it did not have.
    """
    body = _create_table_body(contract.ddl, contract.relation)
    expected = (
        f"CHECK (value_status <> '{contract.published_token}' "
        f"OR {contract.value_column} IS NOT NULL)"
    )
    assert expected in body, (
        f"{contract.relation} does not require a '{contract.published_token}' "
        f"row to carry a value, so the status and the number can disagree: "
        f"expected {expected!r}"
    )


@pytest.mark.parametrize("contract", WITHHOLDING, ids=WITHHOLDING_IDS)
def test_the_fact_keeps_the_token_the_provider_sent(contract: FactContract) -> None:
    """Covers: DB-055 — the provider's own spelling survives typing.

    A status is this pipeline's reading of a token. Keeping the token beside
    it means a reading that turns out to be wrong can be re-derived from the
    fact rather than only from the capture. Both spellings the repository
    already uses are accepted -- FRED and ACS say `source_value`, FBI and NASS
    say `value_source` -- because which word a source chose is not what this
    checks.
    """
    body = _create_table_body(contract.ddl, contract.relation)
    assert re.search(r"\bsource_value\b|\bvalue_source\b", body), (
        f"{contract.relation} keeps no copy of the provider's own token, so a "
        f"status this pipeline assigned cannot be re-derived from the fact"
    )
