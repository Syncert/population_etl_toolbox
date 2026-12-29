"""Every source applies its own DDL before it writes.

Covers: DAG-021 -- the three capture-first sources added after the original
        four had no `ensure_*` task. Their relations lived only in
        `sql/migrations/010`, `011` and `012`, which a bootstrap applies once
        and never again, so a DAG revision that assumed a later step -- the
        FBI `derived` confidence class, say -- failed at insert time against a
        warehouse that had not received it, while the four older sources
        repaired themselves.
"""

from __future__ import annotations

import inspect
from pathlib import Path

import pytest

from data_ingestion_toolbox.usda_ers import schema as usda_ers_schema
from data_ingestion_toolbox.nces_ccd import schema as nces_ccd_schema
from data_ingestion_toolbox.fhfa_hpi import schema as fhfa_hpi_schema
from data_ingestion_toolbox.hud_fmr_il import schema as hud_fmr_il_schema
from data_ingestion_toolbox.fema_nri import schema as fema_nri_schema
from data_ingestion_toolbox.elections import schema as elections_schema
from data_ingestion_toolbox.fcc_bdc import schema as fcc_bdc_schema
from data_ingestion_toolbox.epa_aqs import schema as epa_aqs_schema
from data_ingestion_toolbox.noaa_climdiv import schema as noaa_climdiv_schema
from data_ingestion_toolbox.treasury_mts import schema as treasury_mts_schema
from data_ingestion_toolbox.usaspending import schema as usaspending_schema
from data_ingestion_toolbox.noaa_normals import schema as noaa_normals_schema
from data_ingestion_toolbox.noaa_storm_events import schema as noaa_storm_events_schema
from data_ingestion_toolbox.census_lodes import schema as census_lodes_schema
from data_ingestion_toolbox.census_cbp import schema as census_cbp_schema
from data_ingestion_toolbox.irs_migration import schema as irs_migration_schema
from data_ingestion_toolbox.irs_soi import schema as irs_soi_schema
from data_ingestion_toolbox.dol_childcare import schema as dol_childcare_schema
from data_ingestion_toolbox.bls_qcew import schema as qcew_schema
from data_ingestion_toolbox.census_decennial import schema as decennial_schema
from data_ingestion_toolbox.cms_ltc import schema as cms_ltc_schema
from data_ingestion_toolbox.nces_ipeds import schema as nces_ipeds_schema
from data_ingestion_toolbox.hhs_hospital_capacity import schema as hhs_schema
from data_ingestion_toolbox.cdc_covid_cases import schema as covid_schema
from data_ingestion_toolbox.cdc_ilinet import schema as ilinet_schema
from data_ingestion_toolbox.vehicle_registrations import schema as vehicle_schema
from data_ingestion_toolbox.religion_census import schema as religion_schema
from data_ingestion_toolbox.ahrq_meps_ic import schema as meps_schema
from data_ingestion_toolbox.bls_atus import schema as atus_schema
from data_ingestion_toolbox.nyfed_hhdc import schema as hhdc_schema
from data_ingestion_toolbox.cdc_injury_deaths import schema as injury_schema
from data_ingestion_toolbox.cms_marketplace import schema as marketplace_schema
from data_ingestion_toolbox.census_saipe_sahie import schema as sae_schema
from data_ingestion_toolbox.census_govfin import schema as govfin_schema
from data_ingestion_toolbox.bea import schema as bea_schema
from data_ingestion_toolbox.eia import schema as eia_schema
from data_ingestion_toolbox.cdc import schema as cdc_schema
from data_ingestion_toolbox.census_bps import schema as bps_schema
from data_ingestion_toolbox.fbi_ucr import schema as fbi_schema
from data_ingestion_toolbox.usda_nass import schema as nass_schema
from data_ingestion_toolbox.utility import gold_schema

pytestmark = pytest.mark.dag

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]

#: (dag id, task id, capture task prefix, module, source code).
SOURCES = [
    ("cdc_ingest", "ensure_cdc_schema", "ingest_batch_", cdc_schema, "CDC"),
    ("fbi_ucr_ingest", "ensure_fbi_schema", "ingest_batch_", fbi_schema, "FBI_UCR"),
    (
        "usda_nass_crop_ingest",
        "ensure_nass_schema",
        "ingest_batch_",
        nass_schema,
        "USDA_NASS",
    ),
    ("bea_regional_ingest", "ensure_bea_schema", "ingest_batch_", bea_schema, "BEA"),
    (
        "bls_qcew_ingest",
        "ensure_bls_qcew_schema",
        "ingest_batch_",
        qcew_schema,
        "BLS_QCEW",
    ),
    (
        "census_building_permits_ingest",
        "ensure_census_bps_schema",
        "ingest_batch_",
        bps_schema,
        "CENSUS_BPS",
    ),
    (
        "census_saipe_sahie_ingest",
        "ensure_census_sae_schema",
        "ingest_batch_",
        sae_schema,
        "CENSUS_SAIPE_SAHIE",
    ),
    (
        "census_decennial_ingest",
        "ensure_census_decennial_schema",
        "ingest_batch_",
        decennial_schema,
        "CENSUS_DECENNIAL",
    ),
    (
        "cms_ltc_ingest",
        "ensure_cms_ltc_schema",
        "ingest_batch_",
        cms_ltc_schema,
        "CMS_LTC",
    ),
    (
        "nces_ipeds_ingest",
        "ensure_nces_ipeds_schema",
        "ingest_batch_",
        nces_ipeds_schema,
        "NCES_IPEDS",
    ),
    (
        "hhs_hospital_capacity_ingest",
        "ensure_hhs_hospital_capacity_schema",
        "ingest_batch_",
        hhs_schema,
        "HHS_HOSPITAL_CAPACITY",
    ),
    (
        "cdc_covid_cases_ingest",
        "ensure_cdc_covid_cases_schema",
        "ingest_state_month_",
        covid_schema,
        "CDC_COVID_CASES",
    ),
    (
        "cdc_ilinet_ingest",
        "ensure_cdc_ilinet_schema",
        "ingest_fluview_",
        ilinet_schema,
        "CDC_ILINET",
    ),
    (
        "vehicle_registrations_ingest",
        "ensure_vehicle_registrations_schema",
        "ingest_vehicle_registrations",
        vehicle_schema,
        "VEHICLE_REGISTRATIONS",
    ),
    (
        "religion_census_ingest",
        "ensure_religion_census_schema",
        "ingest_religion_census_",
        religion_schema,
        "RELIGION_CENSUS",
    ),
    (
        "census_govfin_ingest",
        "ensure_census_govfin_schema",
        "ingest_batch_",
        govfin_schema,
        "CENSUS_GOVFIN",
    ),
    (
        "irs_migration_ingest",
        "ensure_irs_migration_schema",
        "ingest_batch_",
        irs_migration_schema,
        "IRS_MIGRATION",
    ),
    (
        "irs_soi_ingest",
        "ensure_irs_soi_schema",
        "ingest_batch_",
        irs_soi_schema,
        "IRS_SOI",
    ),
    (
        "ahrq_meps_ic_ingest",
        "ensure_ahrq_meps_ic_schema",
        "ingest_batch_",
        meps_schema,
        "AHRQ_MEPS_IC",
    ),
    (
        "bls_atus_ingest",
        "ensure_bls_atus_schema",
        "ingest_batch_",
        atus_schema,
        "BLS_ATUS",
    ),
    (
        "nyfed_hhdc_ingest",
        "ensure_nyfed_hhdc_schema",
        "ingest_batch_",
        hhdc_schema,
        "NYFED_HHDC",
    ),
    (
        "cdc_injury_deaths_ingest",
        "ensure_cdc_injury_deaths_schema",
        "ingest_batch_",
        injury_schema,
        "CDC_INJURY_DEATHS",
    ),
    (
        "cms_marketplace_ingest",
        "ensure_cms_marketplace_schema",
        "ingest_batch_",
        marketplace_schema,
        "CMS_MARKETPLACE",
    ),
    (
        "dol_childcare_ingest",
        "ensure_dol_childcare_schema",
        "ingest_batch_",
        dol_childcare_schema,
        "DOL_CHILDCARE",
    ),
    (
        "eia_retail_gasoline_ingest",
        "ensure_eia_schema",
        "ingest_batch_",
        eia_schema,
        "EIA",
    ),
    (
        "census_cbp_ingest",
        "ensure_census_cbp_schema",
        "ingest_batch_",
        census_cbp_schema,
        "CENSUS_CBP",
    ),
    (
        "census_lodes_ingest",
        "ensure_census_lodes_schema",
        "ingest_batch_",
        census_lodes_schema,
        "CENSUS_LODES",
    ),
    (
        "epa_aqs_ingest",
        "ensure_epa_aqs_schema",
        "ingest_batch_",
        epa_aqs_schema,
        "EPA_AQS",
    ),
    (
        "noaa_normals_ingest",
        "ensure_noaa_normals_schema",
        "ingest_batch_",
        noaa_normals_schema,
        "NOAA_NORMALS",
    ),
    (
        "noaa_climdiv_ingest",
        "ensure_noaa_climdiv_schema",
        "ingest_batch_",
        noaa_climdiv_schema,
        "NOAA_CLIMDIV",
    ),
    (
        "treasury_mts_ingest",
        "ensure_treasury_mts_schema",
        "ingest_batch_statements",
        treasury_mts_schema,
        "TREASURY_MTS",
    ),
    (
        "usaspending_ingest",
        "ensure_usaspending_schema",
        "ingest_batch_awards",
        usaspending_schema,
        "USASPENDING",
    ),
    (
        "noaa_storm_events_ingest",
        "ensure_noaa_storm_events_schema",
        "ingest_batch_",
        noaa_storm_events_schema,
        "NOAA_STORM_EVENTS",
    ),
    (
        "fcc_bdc_ingest",
        "ensure_fcc_bdc_schema",
        "ingest_batch_",
        fcc_bdc_schema,
        "FCC_BDC",
    ),
    (
        "fema_nri_ingest",
        "ensure_fema_nri_schema",
        "ingest_batch_",
        fema_nri_schema,
        "FEMA_NRI",
    ),
    (
        "elections_ingest",
        "ensure_elections_schema",
        "ingest_batch_",
        elections_schema,
        "ELECTIONS",
    ),
    (
        "fhfa_hpi_ingest",
        "ensure_fhfa_hpi_schema",
        "ingest_batch_",
        fhfa_hpi_schema,
        "FHFA_HPI",
    ),
    (
        "hud_fmr_il_ingest",
        "ensure_hud_fmr_il_schema",
        "ingest_batch_",
        hud_fmr_il_schema,
        "HUD_FMR_IL",
    ),
    (
        "nces_ccd_ingest",
        "ensure_nces_ccd_schema",
        "ingest_batch_",
        nces_ccd_schema,
        "NCES_CCD",
    ),
    (
        "usda_ers_ingest",
        "ensure_usda_ers_schema",
        "ingest_batch_",
        usda_ers_schema,
        "USDA_ERS",
    ),
]


@pytest.mark.parametrize(
    ("dag_id", "task_id", "capture_prefix", "module", "source_code"),
    SOURCES,
    ids=[dag_id for dag_id, *_ in SOURCES],
)
def test_the_schema_task_runs_before_every_capture(
    dagbag, dag_id: str, task_id: str, capture_prefix: str, module, source_code: str
) -> None:
    """Covers: DAG-021 — the DDL is applied upstream of the first write.

    Upstream of *every* capture rather than merely present: a task that exists
    but hangs off the side of the graph applies nothing before the insert that
    needs it.
    """
    dag = dagbag.dags[dag_id]
    assert task_id in dag.task_ids, (
        f"{dag_id} has no {task_id} task, so nothing re-applies the relations "
        f"the DAG writes to"
    )

    captures = [t for t in dag.tasks if t.task_id.startswith(capture_prefix)]
    assert captures, f"{dag_id} declares no capture task; this proved nothing"
    for capture in captures:
        upstream = {task.task_id for task in capture.get_flat_relatives(upstream=True)}
        assert task_id in upstream, (
            f"{dag_id}.{capture.task_id} can run before {task_id}, so it can "
            f"write to a relation the code has moved past"
        )


@pytest.mark.parametrize(
    ("dag_id", "task_id", "capture_prefix", "module", "source_code"),
    SOURCES,
    ids=[dag_id for dag_id, *_ in SOURCES],
)
def test_the_schema_task_applies_the_source_owned_ddl(
    dagbag, dag_id: str, task_id: str, capture_prefix: str, module, source_code: str
) -> None:
    """Covers: DAG-021, DB-054 — it applies files the source package owns.

    The point of the task is that the DDL is a file under `src/` rather than a
    migration, so this checks where the files are, not only that some exist.
    """
    package = Path(inspect.getfile(module)).resolve().parent
    assert module.DDL_FILES, f"{dag_id} names no DDL file"
    for ddl_file in module.DDL_FILES:
        assert ddl_file.is_file(), f"{ddl_file} does not exist"
        assert ddl_file.parent.name == "DDL", (
            f"{ddl_file} is not in a DDL directory, so it is not where "
            f"`ADDING_A_DATA_SOURCE.md` says a source's relations live"
        )
        assert package in ddl_file.parents, (
            f"{ddl_file} is outside {package}, so this source does not own it"
        )

    assert (
        module.SOURCE_SCHEMA_COMPONENTS[source_code]
        in gold_schema.SOURCE_SCHEMA_COMPONENTS.values()
    )


@pytest.mark.parametrize(
    ("dag_id", "task_id", "capture_prefix", "module", "source_code"),
    SOURCES,
    ids=[dag_id for dag_id, *_ in SOURCES],
)
def test_the_silver_ddl_is_applied_before_the_views_that_read_it(
    dagbag, dag_id: str, task_id: str, capture_prefix: str, module, source_code: str
) -> None:
    """Covers: DAG-021 — the applied order is silver, then gold, then publisher.

    `ensure_gold_schema_from_files` applies `sorted(ddl_files)`, not the list
    it is handed, and the order matters: `CREATE VIEW` resolves its body at
    definition time, so a gold view applied before its silver table fails
    outright on a fresh warehouse. Today the sort happens to agree with the
    declared order -- `DDL/` sorts before `gold_*/` on both a case-sensitive
    and a case-insensitive filesystem -- which is a coincidence worth pinning
    rather than relying on.
    """
    ordered = [path.name for path in sorted(module.DDL_FILES)]
    assert ordered == [path.name for path in module.DDL_FILES], (
        f"{dag_id} declares its DDL in an order the applier does not use: "
        f"declared {[p.name for p in module.DDL_FILES]}, applied {ordered}"
    )
    assert ordered[0].startswith("silver_"), (
        f"{dag_id} applies {ordered[0]} first; the silver tables the views "
        f"read have to exist before the views are defined"
    )
    assert ordered[-1] == "publisher.sql", (
        f"{dag_id} applies {ordered[-1]} last rather than the publisher "
        f"contract, which reads the gold views"
    )


def test_every_source_with_a_gold_package_records_a_schema_component() -> None:
    """Covers: DB-054 — seven sources, one declaration of what each records.

    The four original sources declared a component here and the three added
    later did not, which is the same gap one layer up from the DDL itself:
    nothing recorded what those sources had applied, so nothing could tell a
    stale warehouse from a current one.
    """
    toolbox = REPOSITORY_ROOT / "src/data_ingestion_toolbox"
    packages = {gold.parent.name for gold in toolbox.glob("*/gold_*") if gold.is_dir()}
    assert len(gold_schema.SOURCE_SCHEMA_COMPONENTS) == len(packages), (
        f"{len(packages)} source packages publish gold, but "
        f"{len(gold_schema.SOURCE_SCHEMA_COMPONENTS)} declare a schema "
        f"component: {sorted(packages)}"
    )
    components = gold_schema.SOURCE_SCHEMA_COMPONENTS.values()
    assert len(set(components)) == len(list(components)), (
        "two sources record their DDL under one component name, so each would "
        "see the other's hash and re-apply its own DDL every run"
    )
