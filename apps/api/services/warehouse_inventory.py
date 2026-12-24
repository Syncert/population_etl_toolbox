"""What each warehouse source is, as the repository declares it.

The admin warehouse page (``/admin/warehouse``) joins this declared inventory to
what the live warehouse reports: the metric catalog (grains, metric counts,
newest watermark), each source's serving relation (years per grain), and the
Postgres catalog (every table, view and key). Only the descriptive part lives
here -- names, datasets, schedules, the tables a source lands in -- because
none of it is in the warehouse to be read.

A unit test holds this list to the serving registry: every source the API
serves must be described here, so a source cannot arrive without its entry.

Grain marks: ``n`` is the publisher's own figure; ``d`` is built by the
warehouse (summed, averaged or placed from finer records); ``p`` covers some
programs or areas only. Years are inclusive observation-year ranges.
"""

from __future__ import annotations

from dataclasses import dataclass

#: (code, label) in display order. ``other`` is every other area kind a source
#: publishes: Census regions and divisions, BEA state portions, EIA PADDs and
#: cities, CPI areas, law-enforcement agencies.
GRAINS: tuple[tuple[str, str], ...] = (
    ("nation", "Nation"),
    ("state", "State"),
    ("county", "County"),
    ("metro", "Metro"),
    ("place", "Place"),
    ("tract", "Tract"),
    ("other", "Other areas"),
)

TOPICS: tuple[str, ...] = (
    "People and population",
    "Work, income and business",
    "Housing",
    "Prices and the national economy",
    "Crime and hazards",
    "Elections and government",
    "Health",
    "Environment",
    "Schools and broadband",
    "Rural and farm",
    "Reference geography",
)

#: The warehouse's served grain vocabulary (``gold_glossary.geo_grain``) folded
#: onto the page's columns.
GRAIN_OF_SERVED_LEVEL: dict[str, str] = {
    "NATIONAL": "nation",
    "STATE": "state",
    "COUNTY": "county",
    "METRO": "metro",
    "PLACE": "place",
    "TRACT": "tract",
}


@dataclass(frozen=True)
class WarehouseSource:
    code: str
    name: str
    publisher: str
    topic: str
    module: str
    dag: str
    cadence: str
    release: str
    grains: dict[str, str]
    years: list[tuple[int, int]]
    years_note: str
    datasets: list[str]
    measures: str
    raw: list[str]
    control: list[str]
    silver: list[str]
    gold: list[str]
    credential: str
    #: The ``source_code`` the metric catalog publishes this source under, or
    #: ``None`` for the reference geography, which publishes no metrics.
    catalog_source_code: str | None


WAREHOUSE_SOURCES: tuple[WarehouseSource, ...] = (
    WarehouseSource(
        code="CENSUS_ACS",
        name="American Community Survey",
        publisher="U.S. Census Bureau",
        topic="People and population",
        module="census_acs",
        dag="acs_ingest",
        cadence="Monthly check, 1st 06:00 UTC",
        release="1-year each September, 5-year each December",
        grains={
            "nation": "n",
            "state": "n",
            "county": "n",
            "metro": "n",
            "place": "n",
            "tract": "n",
        },
        years=[(2005, 2024)],
        years_note="1-year from 2005 (no 2020 release); 5-year from 2009; tracts 5-year only",
        datasets=["acs1 (1-year estimates)", "acs5 (5-year estimates)"],
        measures=(
            "59 curated detailed tables (age, sex, race, origin, language, mobility, commute, education, "
            "disability, veterans, poverty, employment, income, earnings, industry, occupation, housing "
            "stock, tenure, rent, value, costs, health insurance, internet). 22 of them at tract grain."
        ),
        raw=[
            "raw_census.acs_datasets",
            "raw_census.acs_tables",
            "raw_census.acs_variables",
        ],
        control=["control.acs_ingestion_slices"],
        silver=[
            "silver_census.observation_revision",
            "silver_census.fact_demographics",
        ],
        gold=[
            "gold_census.rpt_acs_observations (partitioned by year)",
            "gold_census.mv_acs_latest",
            "gold_census.fact_acs_observation",
            "gold_census.acs_tract_comparable",
            "gold_census.tract_decade_change",
            "gold_census.dim_acs_table",
            "gold_census.dim_acs_variable",
        ],
        credential="CENSUS_API_KEY",
        catalog_source_code="CENSUS_ACS",
    ),
    WarehouseSource(
        code="CENSUS_ACS_DECENNIAL",
        name="Census 2000 and 1990",
        publisher="U.S. Census Bureau",
        topic="People and population",
        module="census_acs (decennial.py, load_1990.py)",
        dag="acs_ingest (2000); operator load (1990 discs, 1980 STF 3A)",
        cadence="One-time history load",
        release="Fixed historical releases",
        grains={"nation": "n", "state": "n", "county": "n", "place": "n", "tract": "n"},
        years=[(1980, 1980), (1990, 1990), (2000, 2000)],
        years_note=(
            "2000 SF1 and SF3 from the Data API; 1990 STF1A and STF3A from the Bureau's "
            "archived discs; 1980 STF 3A (vehicles available, states and counties) from "
            "the Bureau's archive"
        ),
        datasets=[
            "dec2000sf1 (100-percent counts)",
            "dec2000sf3 (long-form sample)",
            "dec1990stf1",
            "dec1990stf3",
            "dec1980stf3 (vehicles available)",
        ],
        measures=(
            "The ACS curated tables, crosswalked to the 2000 and 1990 tables (decennial_crosswalk.json, "
            "decennial_1990_crosswalk.json); 1980 vehicles available as ACS B08201 (stf1980.py). "
            "No margins of error."
        ),
        raw=["raw_census.acs_variables"],
        control=["control.acs_ingestion_slices"],
        silver=[
            "silver_census.observation_revision",
            "silver_census.fact_demographics",
        ],
        gold=["gold_census.rpt_acs_observations (2000, 1990 partitions)"],
        credential="CENSUS_API_KEY (2000 only)",
        catalog_source_code="CENSUS_ACS",
    ),
    WarehouseSource(
        code="CENSUS_PEP",
        name="Population Estimates Program",
        publisher="U.S. Census Bureau",
        topic="People and population",
        module="census_pep",
        dag="pep_ingest",
        cadence="Monthly check, 1st 06:00 UTC",
        release="New vintage each year (states Dec, counties Mar, cities May)",
        grains={"nation": "n", "state": "n", "county": "n", "place": "n", "other": "n"},
        years=[(1970, 2025)],
        years_note=(
            "Postcensal vintages 2024 and 2025 (2020-2025); 2010s, 2000s intercensal, and 1990s, 1980s, "
            "1970s county totals"
        ),
        datasets=[
            "pep_nst_alldata",
            "pep_county_alldata",
            "pep_subcounty",
            "pep_county_alldata_2010s",
            "pep_nst_alldata_2010s",
            "pep_county_alldata_2000s",
            "pep_county_intercensal_2000s",
            "pep_county_totals_1990s / 1980s / 1970s",
        ],
        measures=(
            "Population estimate; components of change from 2000 (births, deaths, natural change, "
            "international and domestic migration, net migration, and their rates). Before 2000, totals "
            "only."
        ),
        raw=[],
        control=["silver_pep.release_load"],
        silver=[
            "silver_pep.pep_dataset",
            "silver_pep.pep_release",
            "silver_pep.observation_revision",
            "silver_pep.fact_population_estimate",
            "silver_pep.dim_measure",
        ],
        gold=[
            "gold_pep.rpt_pep_observations",
            "gold_pep.population_estimate_revision",
            "gold_pep.population_estimate_latest",
            "gold_pep.population_change",
            "gold_pep.mv_pep_latest (view)",
        ],
        credential="none",
        catalog_source_code="CENSUS_PEP",
    ),
    WarehouseSource(
        code="IRS_MIGRATION",
        name="SOI county-to-county migration",
        publisher="IRS Statistics of Income",
        topic="People and population",
        module="irs_migration",
        dag="irs_migration_ingest",
        cadence="Monthly, 5th 15:00 UTC",
        release="One new year pair a year",
        grains={"county": "n"},
        years=[(1991, 2023)],
        years_note=(
            "Filing-year pairs 1990-1991 to 2022-2023; before 2018-2019 the individuals "
            "count is exemptions claimed, before 2011-2012 returns processed by late "
            "September, and before 1995-1996 no AGI"
        ),
        datasets=[
            "countyinflowYYYY.csv",
            "countyoutflowYYYY.csv",
            "countyYYYY.zip",
            "YYYYtoYYYYcountymigration.zip",
        ],
        measures=(
            "Returns, individuals and adjusted gross income for each county pair, plus non-migrants and "
            "SOI's totals (same state, other state, foreign). Small flows are in SOI's Other flows rows."
        ),
        raw=[],
        control=["control.irs_migration_file"],
        silver=[
            "silver_irs_migration.flow_revision",
            "silver_irs_migration.fact_flow",
            "silver_irs_migration.flow_quarantine",
        ],
        gold=[
            "gold_irs_migration.flow_revision",
            "gold_irs_migration.flow_latest",
            "gold_irs_migration.total_observation_revision",
            "gold_irs_migration.total_observation_latest",
        ],
        credential="none",
        catalog_source_code="IRS_MIGRATION",
    ),
    WarehouseSource(
        code="IRS_SOI",
        name="SOI individual income tax statistics by county and state",
        publisher="IRS Statistics of Income",
        topic="Work, income and business",
        module="irs_soi",
        dag="irs_soi_ingest",
        cadence="Monthly, 7th 15:00 UTC",
        release="One new tax year a year, about three years after it ends",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(1989, 2023)],
        years_note=(
            "County files for tax years 1989-2023, each state's total included "
            "(1989-2009 carry six items with no bands or tax; by AGI size from "
            "2010); Historic Table 2 state files, with the nation, for 2020-2023"
        ),
        datasets=[
            "YYYYcountyincome.zip",
            "2010countydata.zip",
            "YYincyallnoagi.csv",
            "YYincyallagi.csv",
            "YYin55cmcsv.csv",
        ],
        measures=(
            "Returns, individuals, adjusted gross income, wages, interest, dividends, business "
            "income, capital gains, pensions, Social Security, unemployment compensation, taxable "
            "income, income tax, total tax liability, earned income tax credit, additional child "
            "tax credit, and itemized state and local income and real estate taxes, for all returns "
            "and by size of adjusted gross income."
        ),
        raw=[],
        control=["control.irs_soi_file"],
        silver=[
            "silver_irs_soi.observation_revision",
            "silver_irs_soi.fact_observation",
            "silver_irs_soi.observation_quarantine",
        ],
        gold=[
            "gold_irs_soi.observation_revision",
            "gold_irs_soi.observation_latest",
        ],
        credential="none",
        catalog_source_code="IRS_SOI",
    ),
    WarehouseSource(
        code="BLS",
        name="BLS labor and prices (LAUS, CPS, CES, CPI, JOLTS, average prices)",
        publisher="Bureau of Labor Statistics",
        topic="Work, income and business",
        module="bls",
        dag="bls_ingest",
        cadence="Monthly, 1st 07:00 UTC",
        release="Monthly",
        grains={
            "nation": "n",
            "state": "n",
            "county": "n",
            "metro": "n",
            "place": "p",
            "other": "p",
        },
        years=[(1990, 2026)],
        years_note="History band from 1990 plus a rolling two-year window",
        datasets=[
            "LAUS (state, county, metro, city)",
            "CPS / LN (national)",
            "CES (national payroll)",
            "CPI-U (national)",
            "JOLTS (national)",
            "Average prices (nation, 4 regions, 9 divisions, 23 metros)",
        ],
        measures=(
            "Unemployment rate and level, employment, labor force, participation, employment-population "
            "ratio; 17 national CPS series; 17 CES series; 9 CPI-U series; 13 JOLTS series; grocery and "
            "fuel average prices."
        ),
        raw=["raw_bls.bls_datasets", "raw_bls.bls_series"],
        control=["control.bls_ingestion_slices"],
        silver=["silver_bls.observation_revision", "silver_bls.fact_labor_statistics"],
        gold=[
            "gold_bls.rpt_bls_observations",
            "gold_bls.mv_bls_latest",
            "gold_bls.fact_bls_observation",
            "gold_bls.provider_annual_average",
            "gold_bls.calendar_window_observation",
            "gold_bls.derived_calendar_rollup",
            "gold_bls.dim_bls_series / measure / survey",
        ],
        credential="BLS_API_KEY",
        catalog_source_code="BLS",
    ),
    WarehouseSource(
        code="BLS_QCEW",
        name="Quarterly Census of Employment and Wages",
        publisher="Bureau of Labor Statistics",
        topic="Work, income and business",
        module="bls_qcew",
        dag="bls_qcew_ingest",
        cadence="Monthly, 20th 12:00 UTC",
        release="Quarterly, about five months after quarter end",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2014, 2025)],
        years_note="Quarters and annual averages from 2014 (the open-data interface's first year)",
        datasets=["Industry slices: total (all and private) + 21 NAICS sectors"],
        measures=(
            "Establishments, monthly employment, total quarterly wages, average weekly wage (jobs located "
            "in an area)."
        ),
        raw=[],
        control=["control.bls_qcew_slice"],
        silver=[
            "silver_bls_qcew.observation_revision",
            "silver_bls_qcew.fact_observation",
            "silver_bls_qcew.dim_industry",
            "silver_bls_qcew.dim_measure",
        ],
        gold=["gold_bls_qcew.observation_revision", "gold_bls_qcew.observation_latest"],
        credential="none",
        catalog_source_code="BLS_QCEW",
    ),
    WarehouseSource(
        code="CENSUS_CBP",
        name="County Business Patterns",
        publisher="U.S. Census Bureau",
        topic="Work, income and business",
        module="census_cbp",
        dag="census_cbp_ingest",
        cadence="Monthly, 15th 13:00 UTC",
        release="One year a year (2023 came out June 2025)",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2016, 2023)],
        years_note="2016-2023 registered",
        datasets=["cbpYYco (counties)", "cbpYYst (states)", "cbpYYus (nation)"],
        measures=(
            "Employer establishments, March employment, first-quarter payroll, annual payroll; total and "
            "two-digit NAICS sectors."
        ),
        raw=[],
        control=["control.census_cbp_file"],
        silver=[
            "silver_census_cbp.observation_revision",
            "silver_census_cbp.fact_observation",
        ],
        gold=[
            "gold_census_cbp.observation_revision",
            "gold_census_cbp.observation_latest",
            "gold_census_cbp.sector_definition",
        ],
        credential="none",
        catalog_source_code="CENSUS_CBP",
    ),
    WarehouseSource(
        code="BEA",
        name="Regional economic accounts",
        publisher="Bureau of Economic Analysis",
        topic="Work, income and business",
        module="bea",
        dag="bea_regional_ingest",
        cadence="Weekly, Wednesday 14:00 UTC",
        release="County income each November, county GDP each December",
        grains={"nation": "n", "state": "n", "county": "n", "metro": "d", "other": "n"},
        years=[(1969, 2024)],
        years_note="Personal income from 1969; earnings by industry and GDP from 2001; price parities from 2008",
        datasets=[
            "CAINC1",
            "CAINC4",
            "CAINC5N",
            "CAGDP1",
            "CAGDP2",
            "SARPP",
            "MARPP",
            "PARPP",
            "MAIRPD",
        ],
        measures=(
            "Personal income, population, per capita income, earnings, transfer receipts, wages; earnings "
            "and GDP by industry; real and current GDP; regional price parities and deflators."
        ),
        raw=[],
        control=["control.bea_table_capture"],
        silver=[
            "silver_bea.observation_revision",
            "silver_bea.fact_observation",
            "silver_bea.dim_line",
        ],
        gold=["gold_bea.observation_revision", "gold_bea.observation_latest"],
        credential="none (bulk zips)",
        catalog_source_code="BEA",
    ),
    WarehouseSource(
        code="CENSUS_SAIPE_SAHIE",
        name="SAIPE and SAHIE",
        publisher="U.S. Census Bureau",
        topic="Work, income and business",
        module="census_saipe_sahie",
        dag="census_saipe_sahie_ingest",
        cadence="Monthly, 15th 06:00 UTC",
        release="SAIPE each December, SAHIE each spring",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(1989, 2024)],
        years_note="SAIPE 1989-2024; SAHIE 2006-2023",
        datasets=[
            "saipe (/timeseries/poverty/saipe)",
            "sahie (/timeseries/healthins/sahie)",
        ],
        measures=(
            "Poverty rate and count (all ages, under 18), median household income; uninsured share and "
            "count under 65. All with 90% intervals."
        ),
        raw=[],
        control=["control.census_sae_slice"],
        silver=[
            "silver_census_sae.observation_revision",
            "silver_census_sae.fact_estimate",
            "silver_census_sae.dim_measure",
        ],
        gold=["gold_census_sae.estimate_revision", "gold_census_sae.estimate_latest"],
        credential="CENSUS_API_KEY",
        catalog_source_code="CENSUS_SAIPE_SAHIE",
    ),
    WarehouseSource(
        code="CENSUS_DECENNIAL",
        name="2020 Census counts",
        publisher="U.S. Census Bureau",
        topic="People and population",
        module="census_decennial",
        dag="census_decennial_ingest",
        cadence="On demand (published once a decade)",
        release="2020 redistricting data (P.L. 94-171), August 2021",
        grains={"nation": "n", "state": "n", "county": "n", "tract": "n"},
        years=[(2020, 2020)],
        years_note="Census Day, 2020-04-01",
        datasets=["pl (/2020/dec/pl)"],
        measures=(
            "Total population; group quarters population by type (correctional, "
            "nursing homes, college housing, military and others); housing units, "
            "occupied and vacant. As published, no estimate."
        ),
        raw=[],
        control=["control.census_decennial_slice"],
        silver=[
            "silver_census_decennial.observation_revision",
            "silver_census_decennial.fact_count",
            "silver_census_decennial.dim_variable",
        ],
        gold=[
            "gold_census_decennial.count_revision",
            "gold_census_decennial.count_latest",
        ],
        credential="CENSUS_API_KEY",
        catalog_source_code="CENSUS_DECENNIAL",
    ),
    WarehouseSource(
        code="CMS_LTC",
        name="Nursing homes (CMS Form 671 and cost reports)",
        publisher="Centers for Medicare & Medicaid Services",
        topic="Health",
        module="cms_ltc",
        dag="cms_ltc_ingest",
        cadence="Monthly, 20th 18:00 UTC",
        release="CMS-671 each quarter; cost reports each year",
        grains={"nation": "d", "state": "d", "county": "d"},
        years=[(2011, 2026)],
        years_note="CMS-671 quarters from 2023-10; cost reports 2011-2024",
        datasets=[
            "characteristics (Long-Term Care Facility Characteristics, CMS Form 671)",
            "cost_report (Skilled Nursing Facility Cost Report)",
        ],
        measures=(
            "Per facility: residents on its last survey (total, Medicare, Medicaid, other), "
            "beds, bed days and patient days on its cost report; summed by county (placed by "
            "the cost report's county name), state and nation. No coordinates."
        ),
        raw=[],
        control=["control.cms_ltc_file"],
        silver=[
            "silver_cms_ltc.facility_report",
            "silver_cms_ltc.facility_count",
            "silver_cms_ltc.area_total",
        ],
        gold=[
            "gold_cms_ltc.area_revision",
            "gold_cms_ltc.area_latest",
            "gold_cms_ltc.facility_latest",
        ],
        credential="none",
        catalog_source_code="CMS_LTC",
    ),
    WarehouseSource(
        code="NCES_IPEDS",
        name="College housing capacity and enrolment (IPEDS)",
        publisher="National Center for Education Statistics",
        topic="Schools and broadband",
        module="nces_ipeds",
        dag="nces_ipeds_ingest",
        cadence="Monthly, 25th 17:00 UTC",
        release="Each IPEDS collection year, as NCES posts its files",
        grains={"nation": "d", "state": "d", "county": "d"},
        years=[(2012, 2024)],
        years_note="Housing capacity 2012-2023 (no 2024 file located); enrolment from 2012",
        datasets=[
            "HD (Institutional Characteristics: Directory information)",
            "IC (Institutional Characteristics: housing)",
            "EFA (Fall Enrollment by level and attendance)",
        ],
        measures=(
            "Per institution: housing capacity and fall headcount (all, full-time, part-time) "
            "as reported to IPEDS; summed by county (the directory's published county code), "
            "state and nation. Race, ethnicity and gender columns are not read."
        ),
        raw=[],
        control=["control.nces_ipeds_file"],
        silver=[
            "silver_nces_ipeds.institution",
            "silver_nces_ipeds.institution_value",
            "silver_nces_ipeds.area_total",
        ],
        gold=[
            "gold_nces_ipeds.area_revision",
            "gold_nces_ipeds.area_latest",
            "gold_nces_ipeds.institution_year",
        ],
        credential="none",
        catalog_source_code="NCES_IPEDS",
    ),
    WarehouseSource(
        code="HHS_HOSPITAL_CAPACITY",
        name="Hospital beds and occupancy by week (HHS)",
        publisher="U.S. Department of Health and Human Services",
        topic="Health",
        module="hhs_hospital_capacity",
        dag="hhs_hospital_capacity_ingest",
        cadence="Operator-triggered (the dataset is frozen)",
        release="One frozen file, 2020-03-29 to 2024-04-21, last updated 2024-05-03",
        grains={"nation": "d", "state": "d", "county": "d"},
        years=[(2020, 2024)],
        years_note="Weekly from the week of 2020-03-29 to the week of 2024-04-21",
        datasets=[
            "anag-cw7u (COVID-19 Reported Patient Impact and Hospital Capacity by Facility)",
        ],
        measures=(
            "Per hospital and week: inpatient and ICU beds, beds occupied, staffed adult ICU "
            "beds and occupancy, beds occupied by COVID-19 patients and patients with "
            "influenza, each HHS's weekly average of daily reports; summed by county (HHS's "
            "published county FIPS code), state and nation with reporting, suppressed and "
            "missing counts."
        ),
        raw=[],
        control=[
            "control.hhs_hospital_capacity_snapshot",
            "control.hhs_hospital_capacity_page",
        ],
        silver=[
            "silver_hhs_hospital_capacity.facility",
            "silver_hhs_hospital_capacity.facility_week_value",
            "silver_hhs_hospital_capacity.area_week",
        ],
        gold=[
            "gold_hhs_hospital_capacity.area_revision",
            "gold_hhs_hospital_capacity.area_latest",
            "gold_hhs_hospital_capacity.facility_latest",
            "gold_hhs_hospital_capacity.facility_week",
        ],
        credential="none",
        catalog_source_code="HHS_HOSPITAL_CAPACITY",
    ),
    WarehouseSource(
        code="CDC_COVID_CASES",
        name="COVID-19 case records by county, month and age (CDC)",
        publisher="Centers for Disease Control and Prevention",
        topic="Health",
        module="cdc_covid_cases",
        dag="cdc_covid_cases_ingest",
        cadence="Operator-triggered (the dataset is frozen)",
        release="One frozen dataset, case months 2020-01 to 2024-07",
        grains={"nation": "d", "state": "d", "county": "d"},
        years=[(2020, 2024)],
        years_note="Monthly by case month, 2020-01 to 2024-07",
        datasets=[
            "n8mc-b4w4 (COVID-19 Case Surveillance Public Use Data with Geography)",
        ],
        measures=(
            "Per county, state and nation of residence, case month and age group: CDC's "
            "published case records, those hospitalised, those who died, and those whose "
            "hospitalisation or death is not known; counts of published records, not of all "
            "cases. Race and ethnicity are not loaded."
        ),
        raw=[],
        control=[
            "control.cdc_covid_cases_snapshot",
            "control.cdc_covid_cases_slice",
        ],
        silver=[
            "silver_cdc_covid_cases.slice_group",
            "silver_cdc_covid_cases.area_month",
        ],
        gold=[
            "gold_cdc_covid_cases.area_revision",
            "gold_cdc_covid_cases.area_latest",
        ],
        credential="none",
        catalog_source_code="CDC_COVID_CASES",
    ),
    WarehouseSource(
        code="CDC_ILINET",
        name="Influenza-like illness by week (CDC ILINet)",
        publisher="Centers for Disease Control and Prevention",
        topic="Health",
        module="cdc_ilinet",
        dag="cdc_ilinet_ingest",
        cadence="Weekly (Fridays 20:00 UTC)",
        release="FluView Interactive, revised weekly",
        grains={"nation": "d", "state": "d"},
        years=[(1997, 2026)],
        years_note="National weekly from 1997 week 40; states from the 2010-11 season",
        datasets=["FluView Interactive ILINet download (gis.cdc.gov/flu2/)"],
        measures=(
            "Per nation and state and MMWR week: weighted and unweighted percentage of "
            "outpatient visits for influenza-like illness, ILI visits by age group, ILI "
            "visits, reporting providers and patient visits, as CDC published them; "
            "CDC's X (not published) kept as such, never zero."
        ),
        raw=[],
        control=["control.cdc_ilinet_release", "control.cdc_ilinet_download"],
        silver=["silver_cdc_ilinet.region", "silver_cdc_ilinet.week_value"],
        gold=["gold_cdc_ilinet.area_revision", "gold_cdc_ilinet.area_latest"],
        credential="none",
        catalog_source_code="CDC_ILINET",
    ),
    WarehouseSource(
        code="VEHICLE_REGISTRATIONS",
        name="Registered vehicles by type (WisDOT Report 28, FHWA MV-1)",
        publisher="Wisconsin Department of Transportation; Federal Highway Administration",
        topic="Housing",
        module="vehicle_registrations",
        dag="vehicle_registrations_ingest",
        cadence="Monthly, 5th 15:00 UTC",
        release=(
            "WisDOT Report 28 once a year for the calendar year; FHWA Highway "
            "Statistics MV-1 once a year"
        ),
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2015, 2025)],
        years_note=(
            "Wisconsin counties and municipalities for the calendar years WisDOT links; "
            "states and the nation from FHWA MV-1 2015 onward"
        ),
        datasets=[
            "WisDOT Report 28 registrations by county and municipality (PDF)",
            "FHWA Highway Statistics table MV-1 (Excel)",
        ],
        measures=(
            "Per Wisconsin county and municipality: registered autocycles, automobiles, "
            "motorcycles, trailers and trucks and their sum, as WisDOT printed them. Per "
            "state and the nation: automobiles, buses, trucks, motorcycles and all motor "
            "vehicles by private, public and total ownership, as FHWA published them, "
            "estimates kept with their decimals; blanks and dashes kept as not reported."
        ),
        raw=[],
        control=[
            "control.vehicle_registrations_release",
            "control.vehicle_registrations_document",
        ],
        silver=[
            "silver_vehicle_registrations.wisdot_count",
            "silver_vehicle_registrations.fhwa_mv1_figure",
        ],
        gold=[
            "gold_vehicle_registrations.registration_revision",
            "gold_vehicle_registrations.registration_latest",
        ],
        credential="none",
        catalog_source_code="VEHICLE_REGISTRATIONS",
    ),
    WarehouseSource(
        code="RELIGION_CENSUS",
        name="Religious congregations and membership studies",
        publisher=(
            "Association of Statisticians of American Religious Bodies; files "
            "1952-2010 from the Association of Religion Data Archives"
        ),
        topic="People and population",
        module="religion_census",
        dag="religion_census_ingest",
        cadence="Operator-triggered (a study once a decade)",
        release="A study once a decade: 1952, 1971, 1980, 1990, 2000, 2010, 2020",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[
            (1952, 1952),
            (1971, 1971),
            (1980, 1980),
            (1990, 1990),
            (2000, 2000),
            (2010, 2010),
            (2020, 2020),
        ],
        years_note=(
            "1952-1990 served; 2000, 2010 and 2020 loaded but not served until "
            "ASARB grants permission to repost them"
        ),
        datasets=[
            "ARDA Stata files and codebooks, Churches and Church Membership 1952-1990 and RCMS 2000-2010 (OSF)",
            "U.S. Religion Census 2020 summary and group detail workbooks (ASARB)",
        ],
        measures=(
            "Per county and state (and the nation in 2020), for every reporting "
            "religious body and the study's families: congregations, members, "
            "adherents, adherents per 1,000 population and as shares, as each study "
            "published them; only the groups that took part in each study, with "
            "that study's participation note."
        ),
        raw=[],
        control=["control.religion_census_release", "control.religion_census_file"],
        silver=[
            "silver_religion_census.figure",
            "silver_religion_census.area",
            "silver_religion_census.study_group",
        ],
        gold=[
            "gold_religion_census.observation_revision",
            "gold_religion_census.observation_latest",
        ],
        credential="none",
        catalog_source_code="RELIGION_CENSUS",
    ),
    WarehouseSource(
        code="CENSUS_GOVFIN",
        name="State and local government finances",
        publisher="U.S. Census Bureau",
        topic="Elections and government",
        module="census_govfin",
        dag="census_govfin_ingest",
        cadence="Monthly, 18th 07:00 UTC",
        release=(
            "Annual finances each autumn; Census of Governments unit files every five years; "
            "quarterly state tax about three months after each quarter"
        ),
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(1994, 2026)],
        years_note=(
            "Annual state and local finances 2017-2024; county areas from the Census of "
            "Governments 2002, 2012, 2017 and 2022 (2007 not published as a unit file); "
            "quarterly state tax 1994 on"
        ),
        datasets=[
            "asslgf (/timeseries/govslocalfin)",
            "qtax (/timeseries/eits/qtax)",
            "cog_units (Census of Governments individual unit files)",
        ],
        measures=(
            "Taxes by type (property, general sales, selective sales, individual and corporate "
            "income), current charges, own-source revenue, aid from federal, state and local "
            "governments, and debt outstanding; tax mix shares; taxes as a share of personal "
            "income and per person."
        ),
        raw=[],
        control=["control.census_govfin_slice"],
        silver=[
            "silver_census_govfin.fact_observation",
            "silver_census_govfin.unit_amount",
            "silver_census_govfin.unit_government",
            "silver_census_govfin.state_type_total",
            "silver_census_govfin.api_revision",
            "silver_census_govfin.dim_measure",
        ],
        gold=[
            "gold_census_govfin.observation_revision",
            "gold_census_govfin.observation_latest",
            "gold_census_govfin.tax_mix",
            "gold_census_govfin.tax_burden",
        ],
        credential="CENSUS_API_KEY",
        catalog_source_code="CENSUS_GOVFIN",
    ),
    WarehouseSource(
        code="CENSUS_LODES",
        name="LEHD Origin-Destination Employment Statistics",
        publisher="U.S. Census Bureau",
        topic="Work, income and business",
        module="census_lodes",
        dag="census_lodes_ingest",
        cadence="Monthly, 20th 14:00 UTC (newest year)",
        release="Yearly vintage",
        grains={"state": "d", "county": "d"},
        years=[(2002, 2023)],
        years_note="LODES8, 2002-2023 registered; the DAG keeps the newest, census_lodes.history loads the rest",
        datasets=["rac (residence)", "wac (workplace)", "od_main", "od_aux"],
        measures=(
            "Resident workers, jobs, live-and-work, inbound and in-state outbound commuters. Summed from "
            "census blocks."
        ),
        raw=[],
        control=["control.census_lodes_slice", "control.census_lodes_file"],
        silver=["silver_census_lodes.fact_area", "silver_census_lodes.fact_flow"],
        gold=[
            "gold_census_lodes.observation_fact",
            "gold_census_lodes.coverage_gap",
            "gold_census_lodes.observation_revision",
            "gold_census_lodes.observation_latest",
        ],
        credential="none",
        catalog_source_code="CENSUS_LODES",
    ),
    WarehouseSource(
        code="CENSUS_BPS",
        name="Building Permits Survey",
        publisher="U.S. Census Bureau",
        topic="Housing",
        module="census_bps",
        dag="census_building_permits_ingest",
        cadence="Monthly, 25th 13:00 UTC",
        release="Monthly",
        grains={"nation": "n", "state": "n", "county": "n", "place": "n"},
        years=[(2000, 2026)],
        years_note="Monthly from January 2000; places annual from 2007",
        datasets=[
            "County monthly and annual",
            "State monthly and annual",
            "Place annual by region",
        ],
        measures=(
            "Housing units, buildings and valuation authorized, by structure type (1, 2, 3-4, 5+ units); "
            "estimate and reported value."
        ),
        raw=[],
        control=["control.census_bps_slice"],
        silver=[
            "silver_census_bps.observation_revision",
            "silver_census_bps.fact_observation",
            "silver_census_bps.dim_measure",
        ],
        gold=[
            "gold_census_bps.observation_revision",
            "gold_census_bps.observation_latest",
        ],
        credential="none",
        catalog_source_code="CENSUS_BPS",
    ),
    WarehouseSource(
        code="FHFA_HPI",
        name="House Price Index (annual, all transactions)",
        publisher="Federal Housing Finance Agency",
        topic="Housing",
        module="fhfa_hpi",
        dag="fhfa_hpi_ingest",
        cadence="Monthly, 25th 15:00 UTC",
        release="Annual file, revised in full",
        grains={"county": "n"},
        years=[(1975, 2025)],
        years_note="Each county from its first recorded year in FHFA's file",
        datasets=["hpi_at_county.xlsx"],
        measures="Annual change (%), HPI with 2000 base.",
        raw=[],
        control=["control.fhfa_hpi_file"],
        silver=[
            "silver_fhfa_hpi.observation_revision",
            "silver_fhfa_hpi.fact_observation",
        ],
        gold=["gold_fhfa_hpi.observation_revision", "gold_fhfa_hpi.observation_latest"],
        credential="none",
        catalog_source_code="FHFA_HPI",
    ),
    WarehouseSource(
        code="HUD_FMR_IL",
        name="Fair Market Rents and income limits",
        publisher="HUD",
        topic="Housing",
        module="hud_fmr_il",
        dag="hud_fmr_il_ingest",
        cadence="Monthly, 25th 16:00 UTC",
        release="Each fiscal year, with reissues",
        grains={"county": "n"},
        years=[(2026, 2027)],
        years_note="FMR FY2026 (and May 2026 reissue), FY2027; income limits FY2026",
        datasets=[
            "HUD User API fmr/statedata",
            "HUD User API il/data",
            "Workbooks (manual)",
        ],
        measures=(
            "Fair market rent 0-4 bedrooms; median family income; 30/50/80% income limits for 4 people. "
            "Values are set per HUD area and repeated per county."
        ),
        raw=[],
        control=["control.hud_fmr_il_api_capture", "control.hud_fmr_il_file"],
        silver=[
            "silver_hud_fmr_il.observation_revision",
            "silver_hud_fmr_il.fact_observation",
        ],
        gold=[
            "gold_hud_fmr_il.observation_revision",
            "gold_hud_fmr_il.observation_latest",
        ],
        credential="HUD_USER_API_TOKEN",
        catalog_source_code="HUD_FMR_IL",
    ),
    WarehouseSource(
        code="EIA",
        name="Gasoline, diesel and home energy prices",
        publisher="Energy Information Administration",
        topic="Prices and the national economy",
        module="eia",
        dag="eia_retail_gasoline_ingest",
        cadence="Weekly, Tuesday 15:00 UTC",
        release="Every Monday",
        grains={"nation": "n", "state": "p", "other": "n"},
        years=[(2015, 2026)],
        years_note=(
            "Gasoline and diesel every week from 2015-01-05; residential electricity "
            "monthly from 2001, natural gas monthly from 1973; heating oil and propane "
            "weekly October to March from 1990"
        ),
        datasets=[
            "petroleum/pri/gnd (EPMR, EPMM, EPMP, EPM0, EPD2D)",
            "electricity/retail-sales (RES)",
            "natural-gas/pri/sum (PRS)",
            "petroleum/pri/wfr (EPD2F, EPLLPA)",
        ],
        measures=(
            "Regular, midgrade, premium and all-grades gasoline and diesel, dollars per "
            "gallon; residential electricity, cents per kilowatt-hour; residential "
            "natural gas, dollars per thousand cubic feet; residential heating oil and "
            "propane, dollars per gallon."
        ),
        raw=[],
        control=["control.eia_read", "control.eia_page"],
        silver=[
            "silver_eia.price_revision",
            "silver_eia.fact_retail_price",
            "silver_eia.energy_price_revision",
            "silver_eia.fact_energy_price",
        ],
        gold=["gold_eia.observation_revision", "gold_eia.observation_latest"],
        credential="EIA_API_KEY",
        catalog_source_code="EIA",
    ),
    WarehouseSource(
        code="BLS_ATUS",
        name="How people spend the day",
        publisher="Bureau of Labor Statistics",
        topic="People and population",
        module="bls_atus",
        dag="bls_atus_ingest",
        cadence="Monthly, 15th 14:00 UTC",
        release="Once a year, in late June, for the year before",
        grains={"nation": "n"},
        years=[(2003, 2019), (2021, 2025)],
        years_note=(
            "2003-2025; BLS publishes no annual figure for 2020, when collection "
            "stopped for two months. National only: the survey publishes no state figures"
        ),
        datasets=["American Time Use Survey series (LABSTAT tu database, api.bls.gov)"],
        measures=(
            "People aged 15 and over: average hours per day in each main activity "
            "and the share who did it, by sex, age, work status and children, and "
            "waking hours spent alone or with others, as BLS publishes them."
        ),
        raw=[],
        control=["control.bls_atus_request"],
        silver=[
            "silver_bls_atus.fact_figure",
            "silver_bls_atus.series_catalog",
            "silver_bls_atus.quarantine",
        ],
        gold=[
            "gold_bls_atus.series_definition",
            "gold_bls_atus.observation_revision",
            "gold_bls_atus.observation_latest",
        ],
        credential="BLS_API_KEY",
        catalog_source_code="BLS_ATUS",
    ),
    WarehouseSource(
        code="AHRQ_MEPS_IC",
        name="Employer health premiums and deductibles",
        publisher="Agency for Healthcare Research and Quality",
        topic="Prices and the national economy",
        module="ahrq_meps_ic",
        dag="ahrq_meps_ic_ingest",
        cadence="Monthly, 13th 16:00 UTC",
        release="Once a year, in summer, for the survey year before; replaced now and then",
        grains={"nation": "n", "state": "n"},
        years=[(1996, 2006), (2008, 2025)],
        years_note=(
            "1996-2006 and 2008-2025; no survey was held for 2007. Every state from "
            "2003; before that 40 to 43 states each year. Deductibles from 2002"
        ),
        datasets=[
            "Medical Expenditure Panel Survey, Insurance Component, state tables "
            "II.C.1-3, II.D.1-3 and II.F.2-3 (180 pages and 260 workbooks)",
        ],
        measures=(
            "Private-sector employers of every size: the average yearly premium for "
            "single and family coverage, what the employee pays of it in dollars and "
            "in percent, and the average deductible of plans that have one, each "
            "with its standard error."
        ),
        raw=[],
        control=["control.ahrq_meps_ic_file"],
        silver=[
            "silver_ahrq_meps_ic.fact_figure",
            "silver_ahrq_meps_ic.figure_place",
            "silver_ahrq_meps_ic.quarantine",
        ],
        gold=[
            "gold_ahrq_meps_ic.observation_revision",
            "gold_ahrq_meps_ic.observation_latest",
        ],
        credential="none",
        catalog_source_code="AHRQ_MEPS_IC",
    ),
    WarehouseSource(
        code="NYFED_HHDC",
        name="Household debt and delinquency",
        publisher="Federal Reserve Bank of New York",
        topic="Prices and the national economy",
        module="nyfed_hhdc",
        dag="nyfed_hhdc_ingest",
        cadence="Monthly, 15th 15:00 UTC",
        release=(
            "Quarterly report five to seven weeks after each quarter; state workbook "
            "once a year, in February"
        ),
        grains={"nation": "n", "state": "n"},
        years=[(2003, 2026)],
        years_note=(
            "The nation every quarter from 2003 Q1; every state, the District of "
            "Columbia and Puerto Rico at the fourth quarter of each year from 2003 "
            "(Puerto Rico's rows stop part way)"
        ),
        datasets=[
            "Quarterly Report on Household Debt and Credit, data workbook (pages 3, "
            "11, 12, 13 and 14)",
            "State Level Household Debt Statistics workbook",
        ],
        measures=(
            "What households owe on mortgages, home equity lines, auto loans, credit "
            "cards, student loans and other debt; the share of it in each stage of "
            "delinquency; the share 90 or more days late; and the shares newly 30 and "
            "90 days late. By state: debt per consumer with a credit report by loan "
            "type and the share 90 or more days late. Source: New York Fed Consumer "
            "Credit Panel / Equifax."
        ),
        raw=[],
        control=["control.nyfed_hhdc_file"],
        silver=[
            "silver_nyfed_hhdc.fact_figure",
            "silver_nyfed_hhdc.figure_place",
            "silver_nyfed_hhdc.quarantine",
        ],
        gold=[
            "gold_nyfed_hhdc.observation_revision",
            "gold_nyfed_hhdc.observation_latest",
        ],
        credential="none",
        catalog_source_code="NYFED_HHDC",
    ),
    WarehouseSource(
        code="CDC_INJURY_DEATHS",
        name="Suicide, homicide and firearm injury deaths",
        publisher="Centers for Disease Control and Prevention",
        topic="Health",
        module="cdc_injury_deaths",
        dag="cdc_injury_deaths_ingest",
        cadence="Monthly, 22nd 16:00 UTC",
        release="Monthly: the trailing twelve months each month, the years now and then",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2019, 2026)],
        years_note=(
            "Calendar years 2019-2024 for counties and states (2019-2025 for the "
            "nation), the latest trailing twelve months, and national months from "
            "January 2019. Recent periods are provisional"
        ),
        datasets=[
            "Mapping Injury, Overdose, and Violence - County (psx4-wq38), State "
            "(fpsi-y8tj) and National (t6u2-f84c)",
        ],
        measures=(
            "Deaths and deaths per 100,000 people from suicide, homicide, any "
            "firearm injury, firearm suicide and firearm homicide. Counts of 1 to 9 "
            "are withheld by CDC; modeled county rates are not shown."
        ),
        raw=[],
        control=[
            "control.cdc_injury_deaths_snapshot",
            "control.cdc_injury_deaths_page",
        ],
        silver=[
            "silver_cdc_injury_deaths.fact_figure",
            "silver_cdc_injury_deaths.figure_place",
            "silver_cdc_injury_deaths.quarantine",
        ],
        gold=[
            "gold_cdc_injury_deaths.observation_revision",
            "gold_cdc_injury_deaths.observation_latest",
        ],
        credential="none",
        catalog_source_code="CDC_INJURY_DEATHS",
    ),
    WarehouseSource(
        code="CMS_MARKETPLACE",
        name="Marketplace health plan premiums and enrollment",
        publisher="Centers for Medicare & Medicaid Services",
        topic="Prices and the national economy",
        module="cms_marketplace",
        dag="cms_marketplace_ingest",
        cadence="Monthly, 11th 15:00 UTC",
        release=(
            "Plans: a new plan year each autumn, corrected through the following "
            "summer. Open enrollment: once a year, after it closes"
        ),
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2014, 2027)],
        years_note=(
            "Plan years 2014-2027, for the states that sold plans through "
            "HealthCare.gov that year (36 in 2014, 29 in 2027); states with their "
            "own exchange are not in the files. Open enrollment 2015-2026 by county "
            "for HealthCare.gov states and 2017-2026 for every state and the nation"
        ),
        datasets=[
            "Individual market medical plan landscape files (19 workbooks)",
            "Open Enrollment Period Public Use Files, county and state (22 files)",
        ],
        measures=(
            "Listed monthly premium of the lowest-cost bronze, silver and gold plan "
            "and of the second-lowest-cost silver plan at ages 21, 27, 30, 40, 50 "
            "and 60, before any tax credit; that silver plan's deductible and "
            "out-of-pocket maximum; the numbers of insurers and plans; the "
            "county's rating area. From open enrollment: people who selected a plan, "
            "those with a premium tax credit, the average premium per person before "
            "and after credits, and the average credit."
        ),
        raw=[],
        control=["control.cms_marketplace_file"],
        silver=[
            "silver_cms_marketplace.enrollment_place",
            "silver_cms_marketplace.county_listing",
            "silver_cms_marketplace.fact_figure",
            "silver_cms_marketplace.quarantine",
        ],
        gold=[
            "gold_cms_marketplace.observation_revision",
            "gold_cms_marketplace.observation_latest",
            "gold_cms_marketplace.county_rating_area",
            "gold_cms_marketplace.state_coverage",
        ],
        credential="none",
        catalog_source_code="CMS_MARKETPLACE",
    ),
    WarehouseSource(
        code="DOL_CHILDCARE",
        name="Childcare prices by county",
        publisher="U.S. Department of Labor, Women's Bureau",
        topic="Prices and the national economy",
        module="dol_childcare",
        dag="dol_childcare_ingest",
        cadence="Monthly, 9th 16:00 UTC",
        release="A new National Database of Childcare Prices every year or two",
        grains={"county": "n"},
        years=[(2008, 2022)],
        years_note=(
            "Study years 2008-2022 from the NDCP2022 workbook, which restates the "
            "earlier 2008-2018 release; some county values are imputed by the "
            "Women's Bureau and flagged"
        ),
        datasets=["NDCP2022.xlsx"],
        measures=(
            "Median weekly full-time price of center-based and home-based (family) "
            "childcare for infants, toddlers, preschoolers and school-age children."
        ),
        raw=[],
        control=["control.dol_childcare_file", "control.dol_childcare_page"],
        silver=[
            "silver_dol_childcare.price_revision",
            "silver_dol_childcare.fact_price",
            "silver_dol_childcare.observation_quarantine",
        ],
        gold=[
            "gold_dol_childcare.observation_revision",
            "gold_dol_childcare.observation_latest",
        ],
        credential="none",
        catalog_source_code="DOL_CHILDCARE",
    ),
    WarehouseSource(
        code="FRED",
        name="FRED national indicators",
        publisher="Federal Reserve Bank of St. Louis",
        topic="Prices and the national economy",
        module="fred",
        dag="fred_ingest",
        cadence="Monthly, 1st 08:00 UTC",
        release="Varies by series",
        grains={"nation": "n"},
        years=[(1990, 2026)],
        years_note="Full series history as FRED serves it (start varies by series)",
        datasets=["25 curated series"],
        measures=(
            "Payrolls, unemployment, participation, openings, claims, industrial production, permits, "
            "starts, mortgage rate, house supply and price, CPI, PCE, fed funds, Treasury yields and "
            "spread, breakeven inflation, financial conditions, real GDP, real consumption and income, "
            "saving rate, retail sales."
        ),
        raw=["raw_fred.fred_datasets", "raw_fred.fred_series"],
        control=["control.fred_ingestion_slices"],
        silver=[
            "silver_fred.observation_revision",
            "silver_fred.fact_economic_indicators",
        ],
        gold=[
            "gold_fred.rpt_fred_observations",
            "gold_fred.mv_fred_latest",
            "gold_fred.fact_fred_observation",
            "gold_fred.dim_fred_series",
        ],
        credential="FRED_API_KEY",
        catalog_source_code="FRED",
    ),
    WarehouseSource(
        code="FBI_UCR",
        name="Crime Data Explorer summarized offenses",
        publisher="FBI",
        topic="Crime and hazards",
        module="fbi_ucr",
        dag="fbi_ucr_ingest",
        cadence="Weekly, Monday 10:00 UTC",
        release="UCR refresh",
        grains={"nation": "n", "state": "n", "county": "d", "other": "n"},
        years=[(1990, 2023)],
        years_note="Monthly, January 1990 to June 2023",
        datasets=[
            "10 offense products: violent, assault, burglary, larceny, motor vehicle theft, homicide, rape, robbery, arson, property"
        ],
        measures=(
            "Offenses and clearances, as counts and rates. County rollup sums agency-reported totals; "
            "ADR-0012 sets the county rate rule (refused below 50% agency coverage)."
        ),
        raw=[],
        control=["control.fbi_ucr_release"],
        silver=[
            "silver_fbi.observation_revision",
            "silver_fbi.fact_crime_observation",
            "silver_fbi.dim_agency(_version)",
            "silver_fbi.agency_geography_relationship",
            "silver_fbi.fact_reporting_participation",
        ],
        gold=[
            "gold_fbi.crime_observation",
            "gold_fbi.latest_release_observation",
            "gold_fbi.county_rollup",
            "gold_fbi.latest_county_rollup",
            "gold_fbi.reporting_coverage",
            "gold_fbi.agency_observation_area_filter",
        ],
        credential="FBI_CDE_API_KEY",
        catalog_source_code="FBI_UCR",
    ),
    WarehouseSource(
        code="FEMA_NRI",
        name="National Risk Index and disaster declarations",
        publisher="FEMA",
        topic="Crime and hazards",
        module="fema_nri",
        dag="fema_nri_ingest",
        cadence="Daily, 06:00 UTC",
        release="NRI by version; declarations every 20 minutes",
        grains={"county": "n"},
        years=[(1953, 2026)],
        years_note="NRI December 2025 (v1.20.0), one vintage; declarations counted by calendar year",
        datasets=[
            "NRI county layer (ArcGIS)",
            "OpenFEMA DisasterDeclarationsSummaries v2",
        ],
        measures=(
            "Expected annual loss (total and 18 hazards), annualized frequency (5 hazards); major "
            "disaster, emergency and fire management declaration counts; declaration counts by FEMA "
            "incident type."
        ),
        raw=[],
        control=["control.fema_nri_run", "control.fema_nri_page"],
        silver=["silver_fema_nri.nri_fact", "silver_fema_nri.declaration_revision"],
        gold=[
            "gold_fema_nri.nri_observation",
            "gold_fema_nri.declaration_count",
            "gold_fema_nri.declaration_count_by_incident",
            "gold_fema_nri.observation_revision",
            "gold_fema_nri.observation_latest",
        ],
        credential="none",
        catalog_source_code="FEMA_NRI",
    ),
    WarehouseSource(
        code="ELECTIONS",
        name="Election results and seat holders",
        publisher=(
            "MIT Election Data and Science Lab; Algara & Amlani (Harvard Dataverse); "
            "unitedstates/congress-legislators; Wikidata; Census Bureau (county shares of House districts)"
        ),
        topic="Elections and government",
        module="elections",
        dag="elections_ingest",
        cadence="Monthly, 3rd 07:00 UTC",
        release="MEDSL after certification; legislators and governors as they change",
        grains={"state": "n", "county": "n", "other": "n"},
        years=[(1969, 2026)],
        years_note=(
            "Seat terms from 1969; county presidential returns from 1992 and county Senate returns "
            "from 1990 (Algara & Amlani to 2020, MEDSL after); state presidential, Senate and "
            "House (district) returns from 1976; the House districts covering each county from 2006"
        ),
        datasets=[
            "MEDSL County Presidential Election Returns (doi:10.7910/DVN/VOQCHQ)",
            "MEDSL U.S. President, Senate and House returns (Harvard Dataverse)",
            "MEDSL county Senate 2022 (doi:10.7910/DVN/YB60EJ) and 2024 Senate precinct returns "
            "(doi:10.7910/DVN/ZCM3BN)",
            "Algara & Amlani county presidential and Senate returns (doi:10.7910/DVN/DGUMFI, CC0)",
            "unitedstates/congress-legislators (CC0)",
            "Wikidata governor terms (CC0)",
        ],
        measures=(
            "Presidential and U.S. Senate two-party Republican share, two-party margin and total "
            "votes by county and state; House contest results by district, with each county's "
            "covering districts from 2006; governor, senator and representative terms with party."
        ),
        raw=[],
        control=["control.elections_run", "control.elections_file"],
        silver=["silver_elections.seat_term", "silver_elections.candidate_result"],
        gold=[
            "gold_elections.seat_term",
            "gold_elections.contest_result",
            "gold_elections.observation_revision",
            "gold_elections.observation_latest",
        ],
        credential="none",
        catalog_source_code="ELECTIONS",
    ),
    WarehouseSource(
        code="CDC",
        name="Chronic Disease Indicators and PLACES",
        publisher="CDC",
        topic="Health",
        module="cdc",
        dag="cdc_ingest",
        cadence="Weekly, Monday 09:00 UTC",
        release="CDI irregular; PLACES annual",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(2019, 2023)],
        years_note="CDI multi-year indicators (nation, state); PLACES 2025 release (nation, county)",
        datasets=[
            "U.S. Chronic Disease Indicators (hksd-2xuw)",
            "PLACES county 2025 (swc5-untb)",
        ],
        measures=(
            "Indicator-specific surveillance measures with strata (CDI); model-based adult health "
            "measures (PLACES)."
        ),
        raw=[],
        control=["control.cdc_dataset_release"],
        silver=[
            "silver_cdc.observation_revision",
            "silver_cdc.fact_health_observation",
            "silver_cdc.dim_measure",
            "silver_cdc.dim_stratum",
            "silver_cdc.dim_dataset_release",
        ],
        gold=["gold_cdc.health_observation", "gold_cdc.latest_release_observation"],
        credential="CDC_SOCRATA_APP_TOKEN (optional)",
        catalog_source_code="CDC",
    ),
    WarehouseSource(
        code="EPA_AQS",
        name="AirData annual monitor concentrations",
        publisher="EPA",
        topic="Environment",
        module="epa_aqs",
        dag="epa_aqs_ingest",
        cadence="Monthly, 25th 18:00 UTC",
        release="Regenerated June and December",
        grains={"county": "d"},
        years=[(2020, 2024)],
        years_note="2020-2024 registered",
        datasets=["annual_conc_by_monitor_YYYY.zip"],
        measures="PM2.5 annual mean, ozone 8-hour 4th max: the highest complete monitor in each county.",
        raw=[],
        control=["control.epa_aqs_file"],
        silver=["silver_epa_aqs.monitor_fact"],
        gold=[
            "gold_epa_aqs.monitor_observation",
            "gold_epa_aqs.observation_revision",
            "gold_epa_aqs.observation_latest",
        ],
        credential="none",
        catalog_source_code="EPA_AQS",
    ),
    WarehouseSource(
        code="NOAA_NORMALS",
        name="U.S. Climate Normals 1991-2020",
        publisher="NOAA NCEI",
        topic="Environment",
        module="noaa_normals",
        dag="noaa_normals_ingest",
        cadence="Quarterly, 2nd 19:00 UTC",
        release="Once per decade",
        grains={"county": "d"},
        years=[(2020, 2020)],
        years_note="30-year normals, labelled 2020",
        datasets=[
            "annual/seasonal multivariate by station archive",
            "monthly multivariate by station archive",
        ],
        measures=(
            "Annual mean, max and min temperature, precipitation, heating and cooling degree days; "
            "the same by calendar month plus monthly snowfall: mean of stations placed in the county."
        ),
        raw=[],
        control=["control.noaa_normals_file"],
        silver=[
            "silver_noaa_normals.station",
            "silver_noaa_normals.station_normal",
            "silver_noaa_normals.station_monthly_normal",
        ],
        gold=[
            "gold_noaa_normals.station_observation",
            "gold_noaa_normals.station_monthly_observation",
            "gold_noaa_normals.observation_revision",
            "gold_noaa_normals.observation_latest",
        ],
        credential="none",
        catalog_source_code="NOAA_NORMALS",
    ),
    WarehouseSource(
        code="TREASURY_MTS",
        name="Monthly Treasury Statement, Table 9 (receipts by source, outlays by function)",
        publisher="U.S. Treasury, Bureau of the Fiscal Service",
        topic="Elections and government",
        module="treasury_mts",
        dag="treasury_mts_ingest",
        cadence="Monthly, 16th 16:00 UTC",
        release="Monthly, eighth business day; recent months restated",
        grains={"nation": "d"},
        years=[(2015, 2026)],
        years_note="Statements from March 2015; fiscal-year totals from fiscal 2015",
        datasets=["mts_table_9 (Fiscal Data API)"],
        measures=(
            "Federal receipts by source and outlays by budget function: each month, the "
            "fiscal year to date, and fiscal-year totals as published."
        ),
        raw=[],
        control=["control.treasury_mts_page"],
        silver=[
            "silver_treasury_mts.statement_line",
            "silver_treasury_mts.statement_line_revision",
        ],
        gold=[
            "gold_treasury_mts.observation_revision",
            "gold_treasury_mts.observation_latest",
            "gold_treasury_mts.outlays_by_function",
        ],
        credential="none",
        catalog_source_code="TREASURY_MTS",
    ),
    WarehouseSource(
        code="USASPENDING",
        name="USAspending federal award obligations by place of performance",
        publisher="USAspending.gov (U.S. Treasury)",
        topic="Elections and government",
        module="usaspending",
        dag="usaspending_ingest",
        cadence="Weekly, Sunday 09:00 UTC",
        release="Daily agency submissions; recent fiscal years keep changing",
        grains={"state": "d", "county": "d"},
        years=[(2008, 2027)],
        years_note="Fiscal years from 2008; the current fiscal year is partial",
        datasets=["search/spending_by_geography (place of performance)"],
        measures=(
            "Federal award obligations in each state and county: all awards, each award "
            "type group and each awarding agency, with shares of the place's total. "
            "Recorded where the work is performed; separate from local government spending."
        ),
        raw=[],
        control=["control.usaspending_request"],
        silver=[
            "silver_usaspending.geography_amount",
            "silver_usaspending.geography_amount_revision",
        ],
        gold=[
            "gold_usaspending.observation_revision",
            "gold_usaspending.observation_latest",
            "gold_usaspending.awards_by_award_type",
            "gold_usaspending.awards_by_agency",
        ],
        credential="none",
        catalog_source_code="USASPENDING",
    ),
    WarehouseSource(
        code="NOAA_CLIMDIV",
        name="nClimDiv county monthly temperature and precipitation",
        publisher="NOAA NCEI",
        topic="Environment",
        module="noaa_climdiv",
        dag="noaa_climdiv_ingest",
        cadence="Monthly, 12th 15:00 UTC",
        release="Monthly; latest two years revised",
        grains={"county": "d"},
        years=[(1895, 2026)],
        years_note="Monthly from January 1895; degree days for the 48 contiguous states",
        datasets=["climdiv county files (pcpn, tmpc, tmax, tmin, hddc, cddc)"],
        measures=(
            "Monthly precipitation, average, maximum and minimum temperature, heating and "
            "cooling degree days per county, as NCEI publishes them."
        ),
        raw=[],
        control=["control.noaa_climdiv_file"],
        silver=[
            "silver_noaa_climdiv.county_month",
            "silver_noaa_climdiv.county_month_revision",
        ],
        gold=[
            "gold_noaa_climdiv.observation_revision",
            "gold_noaa_climdiv.observation_latest",
        ],
        credential="none",
        catalog_source_code="NOAA_CLIMDIV",
    ),
    WarehouseSource(
        code="NOAA_STORM_EVENTS",
        name="Storm Events Database",
        publisher="NOAA NCEI",
        topic="Environment",
        module="noaa_storm_events",
        dag="noaa_storm_events_ingest",
        cadence="Monthly, 20th 16:00 UTC",
        release="Monthly; current year added to, earlier years restamped when revised",
        grains={"nation": "d", "state": "d", "county": "d"},
        years=[(1950, 2026)],
        years_note=(
            "1950-1954 tornado only; 1955-1995 tornado, thunderstorm wind and hail; "
            "1996 onward all 48 event types"
        ),
        datasets=[
            "StormEvents_details yearly files",
            "NWS zone-county correlation files",
        ],
        measures=(
            "Events reported per year and event type, with deaths, injuries and property "
            "and crop damage as NCEI publishes them, and every event with its date, "
            "magnitude and narrative."
        ),
        raw=[],
        control=["control.noaa_storm_events_file"],
        silver=[
            "silver_noaa_storm_events.event",
            "silver_noaa_storm_events.event_revision",
            "silver_noaa_storm_events.event_place",
            "silver_noaa_storm_events.place_year",
            "silver_noaa_storm_events.zone_county",
        ],
        gold=[
            "gold_noaa_storm_events.observation_revision",
            "gold_noaa_storm_events.observation_latest",
            "gold_noaa_storm_events.event_detail",
            "gold_noaa_storm_events.state_coverage",
        ],
        credential="none",
        catalog_source_code="NOAA_STORM_EVENTS",
    ),
    WarehouseSource(
        code="NCES_CCD",
        name="Common Core of Data, public schools",
        publisher="NCES",
        topic="Schools and broadband",
        module="nces_ccd",
        dag="nces_ccd_ingest",
        cadence="Quarterly, 3rd 20:00 UTC",
        release="Per school year",
        grains={"state": "d", "county": "d"},
        years=[(2023, 2024)],
        years_note="School years 2023-24 and 2024-25 (year = fall)",
        datasets=["EDGE geocodes", "Directory", "Membership", "Staff", "Lunch"],
        measures=(
            "Operating and charter schools, students, teacher FTE, free/reduced lunch eligibility, direct "
            "certification: summed over schools placed in the area."
        ),
        raw=[],
        control=["control.nces_ccd_file"],
        silver=[
            "silver_nces_ccd.school_directory",
            "silver_nces_ccd.school_location",
            "silver_nces_ccd.school_count",
        ],
        gold=[
            "gold_nces_ccd.school_placement",
            "gold_nces_ccd.school_observation",
            "gold_nces_ccd.observation_revision",
            "gold_nces_ccd.observation_latest",
        ],
        credential="none",
        catalog_source_code="NCES_CCD",
    ),
    WarehouseSource(
        code="FCC_BDC",
        name="National Broadband Map availability",
        publisher="FCC",
        topic="Schools and broadband",
        module="fcc_bdc",
        dag="fcc_bdc_ingest",
        cadence="Monthly, 12th 21:00 UTC",
        release="Twice a year (December vintages registered)",
        grains={"nation": "n", "state": "n", "county": "n", "place": "n"},
        years=[(2024, 2025)],
        years_note="As of 2024-12-31 and 2025-12-31",
        datasets=["Summary by geography: national + census places by state"],
        measures=(
            "Residential units; share served at 25/3, 100/20, 1000/100 Mbps (any technology), 100/20 "
            "terrestrial and wired."
        ),
        raw=[],
        control=["control.fcc_bdc_read", "control.fcc_bdc_file"],
        silver=["silver_fcc_bdc.availability_row"],
        gold=[
            "gold_fcc_bdc.availability_observation",
            "gold_fcc_bdc.observation_revision",
            "gold_fcc_bdc.observation_latest",
        ],
        credential="FCC_BDC_USERNAME, FCC_BDC_API_TOKEN",
        catalog_source_code="FCC_BDC",
    ),
    WarehouseSource(
        code="USDA_ERS",
        name="Rural-urban codes, county typology, food atlas",
        publisher="USDA Economic Research Service",
        topic="Rural and farm",
        module="usda_ers",
        dag="usda_ers_ingest",
        cadence="Monthly, 25th 17:00 UTC",
        release="Editions replaced in place",
        grains={"county": "n"},
        years=[(2015, 2015), (2017, 2017), (2019, 2019), (2023, 2023), (2025, 2025)],
        years_note="RUCC 2023; Typology 2025; Food Environment Atlas 2015, 2017, 2019, 2023",
        datasets=[
            "RUCC 2023",
            "County Typology Codes 2025",
            "Food Environment Atlas (July 2025)",
        ],
        measures=(
            "Rural-urban continuum code, 12 typology flags, industry dependence, SNAP stores and per "
            "1,000, SNAP households with low store access."
        ),
        raw=[],
        control=["control.usda_ers_file"],
        silver=[
            "silver_usda_ers.observation_revision",
            "silver_usda_ers.fact_observation",
        ],
        gold=["gold_usda_ers.observation_revision", "gold_usda_ers.observation_latest"],
        credential="none",
        catalog_source_code="USDA_ERS",
    ),
    WarehouseSource(
        code="USDA_NASS",
        name="Quick Stats crops",
        publisher="USDA NASS",
        topic="Rural and farm",
        module="usda_nass",
        dag="usda_nass_crop_ingest",
        cadence="Business days, 10:00 UTC (full sweep on the 1st)",
        release="Survey releases; Census of Agriculture every 5 years",
        grains={"nation": "n", "state": "n", "county": "n"},
        years=[(1990, 2024)],
        years_note="Survey 1990-2024; Census of Agriculture 2022",
        datasets=["corn, soybeans, wheat, hay surveys", "corn Census of Agriculture"],
        measures="Acres planted and harvested, yield, production.",
        raw=[],
        control=["control.usda_nass_release", "control.usda_nass_slice"],
        silver=[
            "silver_nass.observation_revision",
            "silver_nass.fact_crop_observation",
            "silver_nass.dim_commodity / statistic / domain",
        ],
        gold=[
            "gold_nass.crop_series",
            "gold_nass.crop_observation",
            "gold_nass.latest_release_observation",
        ],
        credential="USDA_NASS_API_KEY",
        catalog_source_code="USDA_NASS",
    ),
    WarehouseSource(
        code="CENSUS_GEO",
        name="Census geography (Gazetteer, boundaries, delineations)",
        publisher="U.S. Census Bureau and OMB",
        topic="Reference geography",
        module="silver_ref",
        dag="silver_ref",
        cadence="Monthly, 1st 05:00 UTC",
        release="Yearly vintages",
        grains={
            "nation": "n",
            "state": "n",
            "county": "n",
            "metro": "n",
            "place": "n",
            "tract": "n",
            "other": "n",
        },
        years=[(1990, 2025)],
        years_note=(
            "Gazetteer and cartographic boundaries from 2013; county history from 1990; 2000 and 1990 "
            "place/tract vintages for history"
        ),
        datasets=[
            "Gazetteer (state, county, place, tract, ZCTA)",
            "Cartographic boundaries 500k",
            "CBSA delineation (OMB 23-01)",
            "Tract 2000-2010 relationship and decade crosswalks",
            "County adjacency",
            "BEA and EIA provider areas",
        ],
        measures=(
            "Every place's identity, names, areas, coordinates, boundaries and relationships (contains, "
            "intersects, adjacent). Joined by geo_sk/geo_id everywhere."
        ),
        raw=[],
        control=["raw_capture.response_capture"],
        silver=[
            "silver_ref.dim_geo_entity",
            "silver_ref.dim_geo_entity_version",
            "silver_ref.dim_geo_geometry_version",
            "silver_ref.bridge_geo_relationship_version",
            "silver_ref.tract_decade_crosswalk",
            "silver_ref.geography_resolution",
            "silver_ref.dim_time",
        ],
        gold=[
            "gold_glossary.geo_boundary",
            "gold_glossary.geo_relationship",
            "gold_glossary.geo_search",
            "gold.tile_boundary / tile_tract (Martin tiles)",
        ],
        credential="none",
        catalog_source_code=None,
    ),
)

SOURCE_BY_CODE: dict[str, WarehouseSource] = {s.code: s for s in WAREHOUSE_SOURCES}
