"""What is exported, and how. Anything not named here is not exported.

ADR-0016 rule 2: an entry is a decision. It names the gold relation a dataset
reads, the unit that changes together (its partition), the order rows are
written in (what queries filter on), the exact type of each numeric column,
and whether the files may be passed on.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field, replace

PUBLISHED = "published"
DERIVED = "derived"

PUBLIC_DOMAIN = "public_domain"
ATTRIBUTION = "attribution"
LOCAL_ONLY = "local_only"

#: For a `numeric` column with no declared scale and no rows to measure.
#: Where there are rows, the reader measures the scale the values need
#: (`PostgresGoldReader.columns`); a value that does not fit its column
#: fails the export's exact-sum check, it is never rounded quietly.
DEFAULT_DECIMAL = (38, 6)

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")

#: The partition key computed from a date column (`Dataset.year_of`): the
#: calendar year of that date. A new week or month then rewrites one year's
#: file, not the series' whole history; a revision reaching back rewrites
#: only the years it touched.
PERIOD_YEAR = "period_year"


@dataclass(frozen=True)
class Dataset:
    """One exported dataset: a gold relation and how its files are cut."""

    source: str
    name: str
    relation: str
    #: The schema whose `metric_publisher` says when this source last
    #: published. `None` for shared lookups, which are checked by content.
    publisher_schema: str | None
    kind: str = PUBLISHED
    sharing: str = PUBLIC_DOMAIN
    partition_by: tuple[str, ...] = ()
    sort_by: tuple[str, ...] = ()
    decimals: dict[str, tuple[int, int]] = field(default_factory=dict)
    #: `numeric` columns that hold the result of a floating-point division
    #: upstream. Their digits are a float's, of no fixed scale, so they are
    #: carried as the float they came from and not summed for the exact check.
    doubles: tuple[str, ...] = ()
    exclude_columns: tuple[str, ...] = ()
    #: A condition no exported row may meet: the second lock on a study held
    #: for its publisher's permission. Removed in the change that serves it.
    must_be_empty: str | None = None
    #: The column whose maximum is the newest period, for `meta.freshness`.
    period_column: str | None = None
    #: Cheap SQL that lists the partition keys, where `SELECT DISTINCT` over
    #: the relation itself would scan billions of rows.
    partition_query: str | None = None
    #: Where a derived dataset's method was reviewed: an ADR, or the plan
    #: Nick accepted where no ADR exists. Recorded in `meta.freshness`.
    reviewed_by: str | None = None
    #: A date column whose calendar year becomes the computed partition key
    #: `period_year`, for series with no year column. The key is written
    #: into the files too, like every partition key.
    year_of: str | None = None
    note: str | None = None

    def __post_init__(self) -> None:
        schema, _, relation = self.relation.partition(".")
        for identifier in (
            self.source,
            self.name,
            schema,
            relation,
            *self.partition_by,
            *self.sort_by,
            *self.exclude_columns,
            *self.decimals,
            *self.doubles,
            *((self.year_of,) if self.year_of else ()),
        ):
            if not _IDENTIFIER.match(identifier):
                raise ValueError(f"not a plain identifier: {identifier!r}")
        if not schema.startswith("gold"):
            raise ValueError(f"{self.key} reads {self.relation}: gold only")
        if self.kind not in (PUBLISHED, DERIVED):
            raise ValueError(f"{self.key}: unknown kind {self.kind!r}")
        if self.kind == DERIVED and not self.reviewed_by:
            raise ValueError(f"{self.key}: a derived dataset names its ADR")
        if (PERIOD_YEAR in self.partition_by) != bool(self.year_of):
            raise ValueError(
                f"{self.key}: {PERIOD_YEAR} is a partition key exactly when "
                "year_of names the date it comes from"
            )
        if self.sharing not in (PUBLIC_DOMAIN, ATTRIBUTION, LOCAL_ONLY):
            raise ValueError(f"{self.key}: unknown sharing {self.sharing!r}")

    @property
    def key(self) -> str:
        return f"{self.source}.{self.name}"

    @property
    def version(self) -> str:
        """Changes when the entry does, so an edited entry is re-checked."""
        document = json.dumps(asdict(self), sort_keys=True, default=list)
        return hashlib.sha256(document.encode()).hexdigest()[:16]


#: ACS partitions follow the serving refresh, which republishes one state at
#: a time (#306). The keys come from the small dimension and geography
#: relations; a combination with no rows writes no file.
_ACS_PARTITIONS = """
SELECT release.dataset_code, release.vintage_year, level.geo_level, area.state_fips
FROM (SELECT DISTINCT dataset_code, vintage_year FROM gold_census.dim_acs_table) AS release
CROSS JOIN (SELECT DISTINCT geo_level FROM gold_glossary.dim_geo_latest) AS level
CROSS JOIN (
    SELECT DISTINCT state_fips FROM gold_glossary.dim_geo_latest
    UNION SELECT NULL
) AS area
ORDER BY 1, 2, 3, 4
"""

#: Dataset names used across sources: `measures` is the source's own measure
#: list (`measure_export`), `measure_definitions` its `measure_definition`.
_STAMP = ("refreshed_at",)
_HELD_RELIGION = "study_year >= 2000"


def _published(source: str, name: str, relation: str, **options: object) -> Dataset:
    """A published relation of a source that has a `metric_publisher`."""
    schema = relation.partition(".")[0]
    return Dataset(source, name, relation, schema, **options)  # type: ignore[arg-type]


def _derived(
    source: str, name: str, relation: str, adr: str, **options: object
) -> Dataset:
    """A derived relation, exported only with the ADR that reviewed it."""
    schema = relation.partition(".")[0]
    return Dataset(  # type: ignore[arg-type]
        source, name, relation, schema, kind=DERIVED, reviewed_by=adr, **options
    )


def _measures(source: str, schema: str, *, definitions: bool = False) -> list[Dataset]:
    entries = [_published(source, "measures", f"{schema}.measure_export")]
    if definitions:
        entries.append(
            _published(source, "measure_definitions", f"{schema}.measure_definition")
        )
    return entries


DATASETS: tuple[Dataset, ...] = (
    Dataset(
        source="census_acs",
        name="observations",
        relation="gold_census.rpt_acs_observations",
        publisher_schema="gold_census",
        partition_by=("dataset_code", "vintage_year", "geo_level", "state_fips"),
        sort_by=("metric_code", "geo_id"),
        period_column="observation_date",
        partition_query=_ACS_PARTITIONS,
        # margin / estimate * 100, divided in floating point by the silver
        # transform and stored as the float's digits.
        doubles=("margin_of_error_pct",),
        # Declared, so a full export does not scan 2.6 billion rows first to
        # measure them. The pilot measured DECIMAL(18,4); 38 digits leaves
        # room for national aggregates. A value with more than 6 decimal
        # places fails the exact-sum check, it is never rounded quietly.
        decimals={
            "value": (38, 6),
            "estimate_value": (38, 6),
            "margin_of_error": (38, 6),
        },
        note=(
            "Pilot entry: the partition query and decimal scale are confirmed "
            "on the live warehouse before the first full export (plan, live step 2)."
        ),
    ),
    Dataset(
        source="census_acs",
        name="tables",
        relation="gold_census.dim_acs_table",
        publisher_schema="gold_census",
        sort_by=("dataset_code", "vintage_year", "table_id"),
        exclude_columns=("updated_at",),
    ),
    Dataset(
        source="census_acs",
        name="variables",
        relation="gold_census.dim_acs_variable",
        publisher_schema="gold_census",
        sort_by=("dataset_code", "vintage_year", "variable_code"),
        exclude_columns=("updated_at",),
    ),
    _published(
        "census_acs",
        "tract_relationship",
        "gold_census.tract_decade_change",
        sort_by=("later_geo_id", "earlier_geo_id"),
    ),
    _derived(
        "census_acs",
        "age_structure",
        "gold_census.age_structure_summary",
        "ADR-0013",
        sort_by=("dataset_code", "vintage_year", "geo_id"),
    ),
    Dataset(
        source="bls",
        name="observations",
        relation="gold_bls.rpt_bls_observations",
        publisher_schema="gold_bls",
        partition_by=("program_code", PERIOD_YEAR),
        sort_by=("metric_code", "geo_id", "observation_date"),
        period_column="observation_date",
        year_of="observation_date",
    ),
    Dataset(
        source="bls",
        name="series",
        relation="gold_bls.dim_bls_series",
        publisher_schema="gold_bls",
        sort_by=("series_id",),
        exclude_columns=("updated_at",),
    ),
    Dataset(
        source="bls",
        name="measure_list",
        relation="gold_bls.dim_bls_measure",
        publisher_schema="gold_bls",
        sort_by=("program_code", "measure_code"),
        exclude_columns=("updated_at",),
    ),
    Dataset(
        source="bls",
        name="surveys",
        relation="gold_bls.dim_bls_survey",
        publisher_schema="gold_bls",
        sort_by=("program_code",),
        exclude_columns=("updated_at",),
    ),
    _published(
        "bls",
        "annual_averages",
        "gold_bls.provider_annual_average",
        partition_by=("year",),
        sort_by=("series_id", "geo_id", "year"),
        period_column="year",
    ),
    _derived(
        "bls",
        "calendar_rollups",
        "gold_bls.derived_calendar_rollup",
        "ADR-0007",
        sort_by=("metric_code", "geo_id", "window_start"),
        exclude_columns=_STAMP,
    ),
    *_measures("bls", "gold_bls"),
    Dataset(
        source="religion_census",
        name="observations",
        relation="gold_religion_census.observation_latest",
        publisher_schema="gold_religion_census",
        sharing=ATTRIBUTION,
        sort_by=("measure_id", "geo_id", "study_year", "group_key"),
        period_column="period_end",
        # 2000, 2010 and 2020 are held until ASARB permits reposting.
        must_be_empty="study_year >= 2000",
    ),
    _published(
        "religion_census",
        "measures",
        "gold_religion_census.measure_export",
        sharing=ATTRIBUTION,
    ),
    Dataset(
        source="glossary",
        name="metric_catalog",
        relation="gold_glossary.dim_metric_catalog",
        publisher_schema=None,
        sort_by=("metric_code",),
        # Rewritten by every harvest whether or not the metric changed.
        exclude_columns=("harvested_at", "missing_harvest_count"),
    ),
    Dataset(
        source="glossary",
        name="source_system",
        relation="gold_glossary.dim_source_system",
        publisher_schema=None,
        sort_by=("source_code",),
        # Set to NOW() each time the DDL is applied.
        exclude_columns=("updated_at",),
    ),
    Dataset(
        source="glossary",
        name="geography",
        relation="gold_glossary.dim_geography",
        publisher_schema=None,
        sort_by=("geo_level", "geo_id"),
        exclude_columns=_STAMP,
    ),
    Dataset(
        source="glossary",
        name="geo_relationship",
        relation="gold_glossary.geo_relationship",
        publisher_schema=None,
        sort_by=("geo_id", "related_geo_id"),
    ),
    # --- Every other source: newest figures, its own fact views, definitions.
    _published(
        "bea",
        "observations",
        "gold_bea.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id", "year"),
        period_column="year",
    ),
    *_measures("bea", "gold_bea"),
    _published(
        "bls_qcew",
        "observations",
        "gold_bls_qcew.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
    ),
    *_measures("bls_qcew", "gold_bls_qcew"),
    _published(
        "cdc",
        "observations",
        "gold_cdc.latest_release_observation",
        partition_by=("asset_id",),
        sort_by=("measure_id", "geo_id", "period_start"),
        period_column="period_end",
    ),
    *_measures("cdc", "gold_cdc"),
    _published(
        "cdc_covid_cases",
        "observations",
        "gold_cdc_covid_cases.area_latest",
        partition_by=(PERIOD_YEAR,),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
        year_of="period_end",
    ),
    *_measures("cdc_covid_cases", "gold_cdc_covid_cases"),
    _published(
        "cdc_ilinet",
        "observations",
        "gold_cdc_ilinet.area_latest",
        partition_by=(PERIOD_YEAR,),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
        year_of="period_end",
    ),
    *_measures("cdc_ilinet", "gold_cdc_ilinet"),
    _published(
        "census_bps",
        "observations",
        "gold_census_bps.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
    ),
    *_measures("census_bps", "gold_census_bps"),
    _published(
        "census_cbp",
        "observations",
        "gold_census_cbp.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    _published(
        "census_cbp",
        "sectors",
        "gold_census_cbp.sector_definition",
        sort_by=("naics_key",),
    ),
    *_measures("census_cbp", "gold_census_cbp", definitions=True),
    _published(
        "census_decennial",
        "counts",
        "gold_census_decennial.count_latest",
        partition_by=("census_year", "geo_level"),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    *_measures("census_decennial", "gold_census_decennial"),
    _published(
        "census_govfin",
        "observations",
        "gold_census_govfin.observation_latest",
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
    ),
    _published(
        "census_govfin",
        "county_area_governments",
        "gold_census_govfin.county_area_government",
        sort_by=("census_year", "geo_id", "government_code"),
    ),
    _derived(
        "census_govfin",
        "tax_burden",
        "gold_census_govfin.tax_burden",
        "TAXES_AND_PUBLIC_MONEY_PLAN T-5 (Census taxes over BEA income; no ADR)",
        sort_by=("geo_id", "fiscal_year"),
    ),
    _derived(
        "census_govfin",
        "spending_mix",
        "gold_census_govfin.spending_mix",
        "ADR-0009",
        sort_by=("geo_id", "fiscal_year", "measure_id"),
    ),
    _derived(
        "census_govfin",
        "tax_mix",
        "gold_census_govfin.tax_mix",
        "ADR-0009",
        sort_by=("geo_id", "fiscal_year", "measure_id"),
    ),
    *_measures("census_govfin", "gold_census_govfin"),
    _published(
        "census_lodes",
        "observations",
        "gold_census_lodes.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    _published(
        "census_lodes",
        "coverage_gaps",
        "gold_census_lodes.coverage_gap",
        sort_by=("metric_key", "state_geo_id", "year"),
        exclude_columns=_STAMP,
    ),
    *_measures("census_lodes", "gold_census_lodes", definitions=True),
    _published(
        "census_sae",
        "estimates",
        "gold_census_sae.estimate_latest",
        sort_by=("metric_key", "geo_id", "estimate_year"),
        period_column="period_end",
    ),
    *_measures("census_sae", "gold_census_sae"),
    _published(
        "cms_ltc",
        "observations",
        "gold_cms_ltc.area_latest",
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
    ),
    _published(
        "cms_ltc", "facilities", "gold_cms_ltc.facility_latest", sort_by=("ccn",)
    ),
    *_measures("cms_ltc", "gold_cms_ltc"),
    _published(
        "bls_atus",
        "observations",
        "gold_bls_atus.observation_latest",
        sort_by=("metric_key", "year"),
        period_column="period_end",
    ),
    *_measures("bls_atus", "gold_bls_atus"),
    _published("bls_atus", "series_definitions", "gold_bls_atus.series_definition"),
    _published(
        "ahrq_meps_ic",
        "observations",
        "gold_ahrq_meps_ic.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    *_measures("ahrq_meps_ic", "gold_ahrq_meps_ic", definitions=True),
    _published(
        "nyfed_hhdc",
        "observations",
        "gold_nyfed_hhdc.observation_latest",
        sort_by=("metric_key", "geo_id", "year", "quarter"),
        period_column="period_end",
    ),
    *_measures("nyfed_hhdc", "gold_nyfed_hhdc", definitions=True),
    _published(
        "cdc_injury_deaths",
        "observations",
        "gold_cdc_injury_deaths.observation_latest",
        sort_by=("metric_key", "geo_id", "period_type", "period_start", "period_end"),
        period_column="period_end",
    ),
    *_measures("cdc_injury_deaths", "gold_cdc_injury_deaths", definitions=True),
    _published(
        "cms_marketplace",
        "observations",
        "gold_cms_marketplace.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    _published(
        "cms_marketplace",
        "county_rating_areas",
        "gold_cms_marketplace.county_rating_area",
        sort_by=("plan_year", "geo_id", "rating_area"),
    ),
    _published(
        "cms_marketplace",
        "state_coverage",
        "gold_cms_marketplace.state_coverage",
        sort_by=("plan_year", "geo_id"),
    ),
    *_measures("cms_marketplace", "gold_cms_marketplace", definitions=True),
    _published(
        "dol_childcare",
        "observations",
        "gold_dol_childcare.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    *_measures("dol_childcare", "gold_dol_childcare", definitions=True),
    _published(
        "eia",
        "observations",
        "gold_eia.observation_latest",
        partition_by=(PERIOD_YEAR,),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
        year_of="period_end",
    ),
    *_measures("eia", "gold_eia"),
    _published(
        "elections",
        "contest_results",
        "gold_elections.contest_result",
        partition_by=("election_year",),
        sort_by=("office", "geo_level", "geo_id", "stage"),
    ),
    _published(
        "elections",
        "candidate_totals",
        "gold_elections.candidate_total",
        partition_by=("election_year",),
        sort_by=("office", "geo_level", "geo_id", "candidate"),
    ),
    _published(
        "elections",
        "observations",
        "gold_elections.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    _published(
        "elections",
        "seat_terms",
        "gold_elections.seat_term",
        sort_by=("office", "state_code", "start_date"),
    ),
    _published(
        "elections",
        "governor_tenures",
        "gold_elections.governor_tenure",
        sort_by=("state_code", "tenure_number"),
    ),
    _published(
        "elections",
        "county_house_districts",
        "gold_elections.county_house_district",
        sort_by=("geo_id", "election_year", "district"),
    ),
    _published(
        "elections",
        "district_county_shares",
        "gold_elections.district_county_share",
        sort_by=("plan_key", "district", "geo_id"),
    ),
    _published(
        "elections",
        "district_plans",
        "gold_elections.district_plan_definition",
        sort_by=("plan_key",),
    ),
    _published(
        "elections",
        "house_plan_years",
        "gold_elections.house_plan_year",
        sort_by=("election_year",),
    ),
    _published(
        "elections", "offices", "gold_elections.office_definition", sort_by=("office",)
    ),
    _published(
        "elections",
        "parties",
        "gold_elections.party_definition",
        sort_by=("party_code",),
    ),
    *_measures("elections", "gold_elections", definitions=True),
    _published(
        "epa_aqs",
        "observations",
        "gold_epa_aqs.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    _published(
        "epa_aqs",
        "monitor_observations",
        "gold_epa_aqs.monitor_observation",
        partition_by=("year",),
        sort_by=("measure", "geo_id", "monitor_id"),
    ),
    *_measures("epa_aqs", "gold_epa_aqs", definitions=True),
    _published(
        "fbi",
        "observations",
        "gold_fbi.latest_release_observation",
        partition_by=("product_id", PERIOD_YEAR),
        sort_by=("measure_id", "geo_id", "period_start"),
        period_column="period_end",
        year_of="period_end",
    ),
    _published(
        "fbi",
        "reporting_coverage",
        "gold_fbi.reporting_coverage",
        sort_by=("product_id", "geo_id", "period_start"),
    ),
    _published(
        "fbi",
        "agency_geography",
        "gold_fbi.agency_geography",
        sort_by=("ori", "geo_id"),
    ),
    _derived(
        "fbi",
        "county_rollups",
        "gold_fbi.latest_county_rollup",
        "ADR-0012",
        sort_by=("measure_id", "geo_id", "period_start"),
    ),
    _derived(
        "fbi",
        "county_agency_rates",
        "gold_fbi.latest_county_agency_rate",
        "ADR-0012",
        sort_by=("measure_id", "geo_id", "period_start"),
    ),
    _derived(
        "fbi",
        "calendar_rollups",
        "gold_fbi.derived_calendar_rollup",
        "ADR-0007",
        sort_by=("metric_code", "geo_id", "window_start"),
        exclude_columns=_STAMP,
    ),
    *_measures("fbi", "gold_fbi"),
    _published(
        "fcc_bdc",
        "observations",
        "gold_fcc_bdc.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    *_measures("fcc_bdc", "gold_fcc_bdc", definitions=True),
    _published(
        "fema_nri",
        "observations",
        "gold_fema_nri.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    _published(
        "fema_nri",
        "declaration_counts",
        "gold_fema_nri.declaration_count",
        sort_by=("metric_key", "geo_id", "year"),
    ),
    _published(
        "fema_nri",
        "declaration_counts_by_incident",
        "gold_fema_nri.declaration_count_by_incident",
        sort_by=("incident_type", "geo_id", "year"),
    ),
    *_measures("fema_nri", "gold_fema_nri", definitions=True),
    _published(
        "fhfa_hpi",
        "observations",
        "gold_fhfa_hpi.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
    ),
    *_measures("fhfa_hpi", "gold_fhfa_hpi", definitions=True),
    _published(
        "fred",
        "observations",
        "gold_fred.rpt_fred_observations",
        partition_by=(PERIOD_YEAR,),
        sort_by=("series_id", "geo_id", "observation_date"),
        period_column="observation_date",
        year_of="observation_date",
    ),
    Dataset(
        source="fred",
        name="series",
        relation="gold_fred.dim_fred_series",
        publisher_schema="gold_fred",
        sort_by=("series_id",),
        exclude_columns=("updated_at",),
    ),
    _published(
        "hhs_hospital_capacity",
        "observations",
        "gold_hhs_hospital_capacity.area_latest",
        partition_by=(PERIOD_YEAR,),
        sort_by=("metric_key", "geo_id", "period_start"),
        period_column="period_end",
        year_of="period_end",
    ),
    _published(
        "hhs_hospital_capacity",
        "facilities",
        "gold_hhs_hospital_capacity.facility_latest",
        sort_by=("hospital_pk",),
    ),
    _published(
        "hhs_hospital_capacity",
        "facility_weeks",
        "gold_hhs_hospital_capacity.facility_week",
        sort_by=("hospital_pk", "period_start"),
    ),
    *_measures("hhs_hospital_capacity", "gold_hhs_hospital_capacity"),
    _published(
        "hud_fmr_il",
        "observations",
        "gold_hud_fmr_il.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    *_measures("hud_fmr_il", "gold_hud_fmr_il", definitions=True),
    _published(
        "irs_migration",
        "flows",
        "gold_irs_migration.flow_latest",
        partition_by=("year2",),
        sort_by=("direction", "subject_geo_id", "counterpart_code"),
    ),
    _published(
        "irs_migration",
        "totals",
        "gold_irs_migration.total_observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
    ),
    *_measures("irs_migration", "gold_irs_migration"),
    _published(
        "irs_soi",
        "observations",
        "gold_irs_soi.observation_latest",
        partition_by=("tax_year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    *_measures("irs_soi", "gold_irs_soi"),
    _published(
        "nass",
        "observations",
        "gold_nass.latest_release_observation",
        partition_by=("product_id",),
        sort_by=("short_desc", "geo_id"),
    ),
    _published("nass", "series", "gold_nass.crop_series", sort_by=("series_id",)),
    *_measures("nass", "gold_nass"),
    _published(
        "nces_ccd",
        "observations",
        "gold_nces_ccd.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    _published(
        "nces_ccd",
        "school_placements",
        "gold_nces_ccd.school_placement",
        sort_by=("school_year", "ncessch"),
    ),
    *_measures("nces_ccd", "gold_nces_ccd", definitions=True),
    _published(
        "nces_ipeds",
        "observations",
        "gold_nces_ipeds.area_latest",
        sort_by=("metric_key", "geo_id", "period_year"),
    ),
    _published(
        "nces_ipeds",
        "institution_years",
        "gold_nces_ipeds.institution_year",
        sort_by=("unitid", "period_year"),
    ),
    *_measures("nces_ipeds", "gold_nces_ipeds"),
    _published(
        "noaa_climdiv",
        "observations",
        "gold_noaa_climdiv.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id", "month"),
        period_column="period_end",
    ),
    *_measures("noaa_climdiv", "gold_noaa_climdiv", definitions=True),
    _published(
        "noaa_normals",
        "observations",
        "gold_noaa_normals.observation_latest",
        sort_by=("metric_key", "geo_id", "month"),
    ),
    _published(
        "noaa_normals",
        "station_observations",
        "gold_noaa_normals.station_observation",
        sort_by=("station_id", "measure"),
    ),
    _published(
        "noaa_normals",
        "station_monthly_observations",
        "gold_noaa_normals.station_monthly_observation",
        sort_by=("station_id", "measure", "month"),
    ),
    *_measures("noaa_normals", "gold_noaa_normals", definitions=True),
    _published(
        "noaa_storm_events",
        "observations",
        "gold_noaa_storm_events.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    _published(
        "noaa_storm_events",
        "events",
        "gold_noaa_storm_events.event_detail",
        partition_by=("year",),
        sort_by=("event_type", "geo_id", "begin_date"),
    ),
    _published(
        "noaa_storm_events",
        "state_coverage",
        "gold_noaa_storm_events.state_coverage",
        sort_by=("geo_id", "year"),
    ),
    _published(
        "noaa_storm_events",
        "recording_eras",
        "gold_noaa_storm_events.recording_era",
        sort_by=("first_year",),
    ),
    _published(
        "noaa_storm_events",
        "year_releases",
        "gold_noaa_storm_events.year_release",
        sort_by=("year",),
    ),
    _published(
        "noaa_storm_events",
        "place_kinds",
        "gold_noaa_storm_events.place_kind",
        sort_by=("geo_type",),
    ),
    *_measures("noaa_storm_events", "gold_noaa_storm_events", definitions=True),
    _published(
        "pep",
        "estimates",
        "gold_pep.population_estimate_latest",
        partition_by=("observation_year",),
        sort_by=("metric_code", "geo_id"),
    ),
    _published(
        "pep",
        "population_change",
        "gold_pep.population_change",
        sort_by=("metric_code", "geo_id", "observation_year"),
    ),
    *_measures("pep", "gold_pep"),
    _published(
        "treasury_mts",
        "observations",
        "gold_treasury_mts.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "period_start"),
        period_column="period_end",
    ),
    _published(
        "treasury_mts",
        "line_definitions",
        "gold_treasury_mts.line_definition",
        sort_by=("line_code",),
    ),
    _derived(
        "treasury_mts",
        "outlays_by_function",
        "gold_treasury_mts.outlays_by_function",
        "WHERE_PUBLIC_MONEY_GOES_PLAN (share of the same statement's total)",
        sort_by=("fiscal_year", "period_start", "line_code"),
    ),
    *_measures("treasury_mts", "gold_treasury_mts"),
    _published(
        "usaspending",
        "observations",
        "gold_usaspending.observation_latest",
        partition_by=("year",),
        sort_by=("metric_key", "geo_id"),
        period_column="period_end",
    ),
    _published(
        "usaspending",
        "amount_served",
        "gold_usaspending.geography_amount_served",
        partition_by=("fiscal_year",),
        sort_by=("cut_kind", "cut_key", "geo_id"),
    ),
    _derived(
        "usaspending",
        "awards_by_agency",
        "gold_usaspending.awards_by_agency",
        "WHERE_PUBLIC_MONEY_GOES_PLAN (share of the same place's total)",
        sort_by=("fiscal_year", "geo_id", "agency_code"),
    ),
    _derived(
        "usaspending",
        "awards_by_award_type",
        "gold_usaspending.awards_by_award_type",
        "WHERE_PUBLIC_MONEY_GOES_PLAN (share of the same place's total)",
        sort_by=("fiscal_year", "geo_id", "award_group"),
    ),
    *_measures("usaspending", "gold_usaspending", definitions=True),
    _published(
        "usda_ers",
        "observations",
        "gold_usda_ers.observation_latest",
        sort_by=("metric_key", "geo_id", "year"),
        period_column="period_end",
    ),
    *_measures("usda_ers", "gold_usda_ers", definitions=True),
    _published(
        "vehicle_registrations",
        "registrations",
        "gold_vehicle_registrations.registration_latest",
        sort_by=("metric_key", "geo_id", "data_year"),
    ),
    _published(
        "vehicle_registrations",
        "fhwa_mv1",
        "gold_vehicle_registrations.fhwa_mv1_latest",
        sort_by=("data_year", "geo_id", "vehicle_class"),
    ),
    _published(
        "vehicle_registrations",
        "wisdot",
        "gold_vehicle_registrations.wisdot_registration_latest",
        sort_by=("data_year", "geo_id", "line_key"),
    ),
    *_measures("vehicle_registrations", "gold_vehicle_registrations"),
)

#: History (Nick, 2026-12-12: "I'd incorporate as history as well. It's
#: intended to cover everything"). Each source's revision view holds every
#: figure as each release stated it; the every-release views hold each
#: release's rows. They are cut like the newest view they stand beside, so a
#: new release adds or replaces the files of the periods it touched.
_REVISIONS: dict[str, str] = {
    "gold_bea.observation_latest": "gold_bea.observation_revision",
    "gold_bls_qcew.observation_latest": "gold_bls_qcew.observation_revision",
    "gold_cdc_covid_cases.area_latest": "gold_cdc_covid_cases.area_revision",
    "gold_cdc_ilinet.area_latest": "gold_cdc_ilinet.area_revision",
    "gold_census_bps.observation_latest": "gold_census_bps.observation_revision",
    "gold_census_cbp.observation_latest": "gold_census_cbp.observation_revision",
    "gold_census_decennial.count_latest": "gold_census_decennial.count_revision",
    "gold_census_govfin.observation_latest": "gold_census_govfin.observation_revision",
    "gold_census_lodes.observation_latest": "gold_census_lodes.observation_revision",
    "gold_census_sae.estimate_latest": "gold_census_sae.estimate_revision",
    "gold_cms_ltc.area_latest": "gold_cms_ltc.area_revision",
    "gold_cms_ltc.facility_latest": "gold_cms_ltc.facility_history",
    "gold_ahrq_meps_ic.observation_latest": "gold_ahrq_meps_ic.observation_revision",
    "gold_bls_atus.observation_latest": "gold_bls_atus.observation_revision",
    "gold_nyfed_hhdc.observation_latest": "gold_nyfed_hhdc.observation_revision",
    "gold_cdc_injury_deaths.observation_latest": (
        "gold_cdc_injury_deaths.observation_revision"
    ),
    "gold_cms_marketplace.observation_latest": (
        "gold_cms_marketplace.observation_revision"
    ),
    "gold_cdc.latest_release_observation": "gold_cdc.health_observation",
    "gold_dol_childcare.observation_latest": "gold_dol_childcare.observation_revision",
    "gold_eia.observation_latest": "gold_eia.observation_revision",
    "gold_elections.observation_latest": "gold_elections.observation_revision",
    "gold_epa_aqs.observation_latest": "gold_epa_aqs.observation_revision",
    "gold_fbi.latest_release_observation": "gold_fbi.crime_observation",
    "gold_fbi.latest_county_rollup": "gold_fbi.county_rollup",
    "gold_fbi.latest_county_agency_rate": "gold_fbi.county_agency_rate",
    "gold_fcc_bdc.observation_latest": "gold_fcc_bdc.observation_revision",
    "gold_fema_nri.observation_latest": "gold_fema_nri.observation_revision",
    "gold_fhfa_hpi.observation_latest": "gold_fhfa_hpi.observation_revision",
    "gold_hhs_hospital_capacity.area_latest": "gold_hhs_hospital_capacity.area_revision",
    "gold_hud_fmr_il.observation_latest": "gold_hud_fmr_il.observation_revision",
    "gold_irs_migration.flow_latest": "gold_irs_migration.flow_revision",
    "gold_irs_migration.total_observation_latest": (
        "gold_irs_migration.total_observation_revision"
    ),
    "gold_irs_soi.observation_latest": "gold_irs_soi.observation_revision",
    "gold_nass.latest_release_observation": "gold_nass.crop_observation",
    "gold_nces_ccd.observation_latest": "gold_nces_ccd.observation_revision",
    "gold_nces_ipeds.area_latest": "gold_nces_ipeds.area_revision",
    "gold_noaa_climdiv.observation_latest": "gold_noaa_climdiv.observation_revision",
    "gold_noaa_normals.observation_latest": "gold_noaa_normals.observation_revision",
    "gold_noaa_storm_events.observation_latest": (
        "gold_noaa_storm_events.observation_revision"
    ),
    "gold_pep.population_estimate_latest": "gold_pep.population_estimate_revision",
    "gold_religion_census.observation_latest": "gold_religion_census.observation_revision",
    "gold_treasury_mts.observation_latest": "gold_treasury_mts.observation_revision",
    "gold_usaspending.observation_latest": "gold_usaspending.observation_revision",
    "gold_usda_ers.observation_latest": "gold_usda_ers.observation_revision",
    "gold_vehicle_registrations.registration_latest": (
        "gold_vehicle_registrations.registration_revision"
    ),
}

#: History views with no newest view to copy their cut from.
_OTHER_HISTORY: tuple[Dataset, ...] = (
    _published(
        "treasury_mts",
        "statement_lines_history",
        "gold_treasury_mts.statement_line_revision",
        sort_by=("line_code", "record_date"),
    ),
    _published(
        "fcc_bdc",
        "availability_history",
        "gold_fcc_bdc.availability_observation",
        sort_by=("geo_id", "technology", "as_of_date"),
    ),
    _published(
        "fema_nri",
        "nri_history",
        "gold_fema_nri.nri_observation",
        sort_by=("metric_key", "geo_id", "year"),
    ),
    _published(
        "nces_ccd",
        "school_observations",
        "gold_nces_ccd.school_observation",
        partition_by=("school_year",),
        sort_by=("measure", "ncessch"),
    ),
)


def _history_of(entry: Dataset) -> Dataset:
    return replace(
        entry,
        name=f"{entry.name}_history",
        relation=_REVISIONS[entry.relation],
        note="Every release's figures, beside the newest in "
        f"{entry.source}.{entry.name}.",
    )


DATASETS = (
    DATASETS
    + tuple(_history_of(entry) for entry in DATASETS if entry.relation in _REVISIONS)
    + _OTHER_HISTORY
)


#: Gold relations that are deliberately not exported, by pattern, with why.
#: A unit test fails when a gold relation is neither exported nor matched
#: here, so a new gold view is a decision and not a default (ADR-0016 rule 2).
EXCLUDED_PATTERNS: tuple[tuple[str, str], ...] = (
    (r"\.metric_publisher$", "publication state; carried in meta.freshness"),
    (r"^gold\.", "cross-source serving views over the same source data"),
    (r"\.(v_metric_\w+|mv_\w+|fact_observation)$", "serving copies of a source's rows"),
    (r"\.tile_", "map tiles"),
)

#: Single gold relations not exported, with why.
EXCLUDED: dict[str, str] = {
    "gold_cms_marketplace.file_latest": "load bookkeeping",
    "gold_religion_census.study_coverage": (
        "lists every loaded study, the held 2000-2020 ones included, with their "
        "group counts; the held lock would refuse it on every run. Exported "
        "once ASARB permits, with the lock removed"
    ),
    "gold_census.fact_acs_observation": "the same rows as rpt_acs_observations",
    "gold_census.acs_tract_comparable": "derived (apportioned to 2020 tracts) with no ADR",
    "gold_census.age_structure_summary_build": "build bookkeeping",
    "gold_bea.disposable_income_real": "derived (deflated) with no ADR",
    "gold_bls.fact_bls_observation": "the same rows as rpt_bls_observations",
    "gold_bls.calendar_window_observation": "a reading of derived_calendar_rollup",
    "gold_elections.candidate_tally": "per-file tallies that candidate_total combines",
    "gold_elections.contest_tally": "per-file tallies that contest_result combines",
    "gold_elections.contest_result_store": "the table behind contest_result",
    "gold_elections.current_read": "load bookkeeping",
    "gold_elections.precinct_county_check": "a data-quality check",
    "gold_elections.lean_refresh": "build bookkeeping",
    "gold_elections.lean_place_change": "derived; ADR-0014 is not accepted",
    "gold_elections.lean_group_change": "derived; ADR-0014 is not accepted",
    "gold_elections.lean_band_definition": "belongs to the lean groups (ADR-0014)",
    "gold_elections.lean_measure_definition": "belongs to the lean groups (ADR-0014)",
    "gold_elections.lean_peer_definition": "belongs to the lean groups (ADR-0014)",
    "gold_elections.governor_term_fiscal": "derived; ADR-0014 is not accepted",
    "gold_elections.governor_term_tax_mix": "derived; ADR-0014 is not accepted",
    "gold_elections.governor_fiscal_series": "derived; ADR-0014 is not accepted",
    "gold_elections.governor_fiscal_measure_definition": "belongs to ADR-0014",
    "gold_fbi.county_agency_rate_month": "the table behind county_agency_rate",
    "gold_fbi.county_rollup_month": "the table behind county_rollup",
    "gold_fbi.agency_observation_area_filter": "a filter helper for the site",
    "gold_fbi.latest_release_fact": "release bookkeeping",
    "gold_fbi.release_fact_count": "release bookkeeping",
    "gold_fbi.return_a_agency_usual": "the bar behind the low-report flag",
    "gold_fbi.return_a_low_report_month": "the agency months behind the flag",
    "gold_fbi.county_low_report_month": "read through county_agency_rate",
    "gold_fbi.product_refresh": "refresh bookkeeping",
    "gold_fbi.calendar_window_observation": "a reading of derived_calendar_rollup",
    "gold_fred.fact_fred_observation": "the same rows as rpt_fred_observations",
    "gold_glossary.dim_geo_latest": "carries geometry; dim_geography is exported",
    "gold_glossary.dim_metric": "the same rows as dim_metric_catalog",
    "gold_glossary.geo_boundary": "geometry",
    "gold_glossary.geo_search": "a search index for the site",
    "gold_glossary.publisher_harvest_state": "harvest bookkeeping",
    "gold_glossary.publisher_registry": "harvest bookkeeping",
    "gold_census_lodes.observation_fact": "the table behind observation_latest",
    "gold_pep.rpt_pep_observations": "the same rows as population_estimate_latest",
}


def exclusion_reason(relation: str) -> str | None:
    """Why a gold relation is not exported, or `None` if nothing says so."""
    if relation in EXCLUDED:
        return EXCLUDED[relation]
    for pattern, reason in EXCLUDED_PATTERNS:
        if re.search(pattern, relation):
            return reason
    return None


def dataset(key: str) -> Dataset:
    for entry in DATASETS:
        if entry.key == key:
            return entry
    raise KeyError(f"no exported dataset is named {key!r}")


#: Datasets the schedule does not read, with why. Each is still exported by
#: `scripts/analytics_export.py --dataset <key>`.
SCHEDULED_EXCLUSIONS: dict[str, str] = {
    "census_acs.observations": (
        "about 2.6 billion rows: any ACS publication marks the whole source "
        "as published, and reading all of it takes about 19 hours. Run it by "
        "command until the export can tell which ACS partitions a "
        "publication changed."
    ),
}
