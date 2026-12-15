"""
Gold analytics layer for the ``gold_bls`` schema.

Bootstraps source-specific objects and refreshes BLS metadata from silver.
"""

from __future__ import annotations

import logging
import pathlib
from typing import TYPE_CHECKING

from data_ingestion_toolbox.bls.config import CONFIG
from data_ingestion_toolbox.utility.gold_schema import (
    SOURCE_SCHEMA_COMPONENTS,
    ensure_gold_schema_from_files,
)

if TYPE_CHECKING:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

_DDL_PATH = pathlib.Path(__file__).parent / "DDL" / "gold_bls.sql"
_PUBLISHER_DDL_PATH = pathlib.Path(__file__).parent / "DDL" / "publisher.sql"
_SCHEMA_COMPONENT = SOURCE_SCHEMA_COMPONENTS["BLS"]
_REQUIRED_RELATIONS = (
    "control.serving_refresh_state",
    "control.serving_refresh_chunk_state",
    "gold_bls.dim_bls_survey",
    "gold_bls.dim_bls_series",
    "gold_bls.dim_bls_measure",
    "gold_bls.fact_bls_observation",
    "gold_bls.rpt_bls_observations",
    "gold_bls.mv_bls_latest",
    "gold_bls.measure_export",
    "gold_bls.metric_publisher",
    "gold_bls.provider_annual_average",
    "gold_bls.derived_calendar_rollup",
    "gold_bls.calendar_window_observation",
)
_REQUIRED_PROCEDURES = (
    "gold_bls.refresh_rpt_bls_observations(date,date)",
    "gold_bls.refresh_mv_bls_latest(date,date)",
    "gold_bls.refresh_dashboard_serving_layer_bls(date,date,boolean)",
)


def _get_hook() -> PostgresHook:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=CONFIG.postgres_conn_id)


def ensure_bls_gold_schema(hook: PostgresHook | None = None) -> None:
    if hook is None:
        hook = _get_hook()

    ensure_gold_schema_from_files(
        ddl_files=[_DDL_PATH, _PUBLISHER_DDL_PATH],
        component_name=_SCHEMA_COMPONENT,
        required_relations=_REQUIRED_RELATIONS,
        required_procedures=_REQUIRED_PROCEDURES,
        hook=hook,
    )


def refresh_bls_elements(hook: PostgresHook | None = None) -> int:
    """Sync BLS source-specific metadata into gold_bls.dim_bls_survey and gold_bls.dim_bls_series."""
    if hook is None:
        hook = _get_hook()

    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO gold_bls.dim_bls_survey (
                program_code, survey_name, survey_universe, observation_basis,
                primary_concept, id_construction_type, comparison_warning, reference_url
            )
            VALUES
                ('LA', 'Local Area Unemployment Statistics', 'Residence-based civilian labor force', 'PEOPLE',
                 'Local labor market conditions', 'Program+Area+Measure',
                 'Do not compare directly with CES payroll jobs; LAUS is residence-based people counts/rates.',
                 'https://www.bls.gov/lau/'),
                ('LN', 'Current Population Survey', 'Civilian noninstitutional population', 'PEOPLE',
                 'Household labor force status', 'Fixed series coding',
                 'CPS household estimates are not equivalent to CES establishment employment.',
                 'https://www.bls.gov/cps/'),
                ('CE', 'Current Employment Statistics', 'Nonfarm establishments', 'JOBS',
                 'Payroll employment, earnings, and hours', 'Fixed series coding',
                 'CES measures jobs at establishments, not employed persons.',
                 'https://www.bls.gov/ces/'),
                ('CU', 'Consumer Price Index', 'Urban consumers', 'PRICES',
                 'Consumer price inflation', 'Fixed series coding',
                 'CPI index values are not directly comparable to level/count labor statistics.',
                 'https://www.bls.gov/cpi/'),
                ('AP', 'Average Price Data', 'Urban consumers', 'PRICES',
                 'Average retail prices of selected items', 'Fixed series coding',
                 'An average price is dollars for one item in one area: comparable across areas, but not an index, and estimated from a sample.',
                 'https://www.bls.gov/cpi/factsheets/average-prices.htm'),
                ('CX', 'Consumer Expenditure Survey', 'Consumer units (households)', 'SPENDING',
                 'Annual household spending by item', 'Fixed series coding',
                 'A mean is dollars a year spent by one consumer unit, averaged over every unit in the group: it is spending, not a price, and a region''s figure is not its counties''.',
                 'https://www.bls.gov/cex/'),
                ('JT', 'Job Openings and Labor Turnover Survey', 'Nonfarm establishments', 'FLOWS',
                 'Labor market flows (openings, hires, quits, layoffs, separations)', 'Fixed series coding',
                 'JOLTS flow measures are not equivalent to stock employment levels.',
                 'https://www.bls.gov/jlt/')
            ON CONFLICT (program_code)
            DO UPDATE SET
                survey_name = EXCLUDED.survey_name,
                survey_universe = EXCLUDED.survey_universe,
                observation_basis = EXCLUDED.observation_basis,
                primary_concept = EXCLUDED.primary_concept,
                id_construction_type = EXCLUDED.id_construction_type,
                comparison_warning = EXCLUDED.comparison_warning,
                reference_url = EXCLUDED.reference_url,
                updated_at = NOW()
            -- Only a row whose attributes changed is rewritten
            -- (refresh-churn audit, 2026-11-06).
            WHERE (gold_bls.dim_bls_survey.survey_name,
                    gold_bls.dim_bls_survey.survey_universe,
                    gold_bls.dim_bls_survey.observation_basis,
                    gold_bls.dim_bls_survey.primary_concept,
                    gold_bls.dim_bls_survey.id_construction_type,
                    gold_bls.dim_bls_survey.comparison_warning,
                    gold_bls.dim_bls_survey.reference_url) IS DISTINCT FROM (EXCLUDED.survey_name,
                    EXCLUDED.survey_universe,
                    EXCLUDED.observation_basis,
                    EXCLUDED.primary_concept,
                    EXCLUDED.id_construction_type,
                    EXCLUDED.comparison_warning,
                    EXCLUDED.reference_url);
            """
        )

        # LAUS measure identities. These are the seven measures the LA program
        # publishes across geographies; the measure code is the last two digits
        # of every LAUS series id. Non-LA programs are deliberately absent so
        # the serving refresh falls through to their series identity.
        cur.execute(
            """
            INSERT INTO gold_bls.dim_bls_measure (
                program_code, measure_code, metric_key,
                metric_display_name, unit_of_measure, value_type
            )
            VALUES
                ('LA', '03', 'LAU:UNEMP_RATE', 'Unemployment rate', 'Percent', 'RATE'),
                ('LA', '04', 'LAU:UNEMP_LEVEL', 'Unemployment level', 'Persons', 'LEVEL'),
                ('LA', '05', 'LAU:EMP_LEVEL', 'Employment level', 'Persons', 'LEVEL'),
                ('LA', '06', 'LAU:LABOR_FORCE', 'Labor force level', 'Persons', 'LEVEL'),
                ('LA', '07', 'LAU:EMP_POP_RATIO', 'Employment-population ratio', 'Percent', 'RATIO'),
                ('LA', '08', 'LAU:LFPR', 'Labor force participation rate', 'Percent', 'RATE'),
                ('LA', '09', 'LAU:CNIP', 'Civilian noninstitutional population', 'Persons', 'LEVEL')
            ON CONFLICT (program_code, measure_code)
            DO UPDATE SET
                metric_key = EXCLUDED.metric_key,
                metric_display_name = EXCLUDED.metric_display_name,
                unit_of_measure = EXCLUDED.unit_of_measure,
                value_type = EXCLUDED.value_type,
                updated_at = NOW()
            -- Only a row whose attributes changed is rewritten
            -- (refresh-churn audit, 2026-11-06).
            WHERE (gold_bls.dim_bls_measure.metric_key,
                    gold_bls.dim_bls_measure.metric_display_name,
                    gold_bls.dim_bls_measure.unit_of_measure,
                    gold_bls.dim_bls_measure.value_type) IS DISTINCT FROM (EXCLUDED.metric_key,
                    EXCLUDED.metric_display_name,
                    EXCLUDED.unit_of_measure,
                    EXCLUDED.value_type);
            """
        )

        cur.execute(
            """
            INSERT INTO gold_bls.dim_bls_series (
                bls_survey_sk,
                program_code,
                series_id,
                series_title,
                measure_name,
                measure_category,
                unit_of_measure,
                value_type,
                seasonal_adjustment_status,
                geographic_level,
                gold_metric_name,
                analytic_role,
                semantic_notes
            )
            SELECT DISTINCT ON (f.series_id)
                s.bls_survey_sk,
                UPPER(f.program) AS program_code,
                f.series_id,
                COALESCE(NULLIF(bs.title, ''), NULLIF(f.measure_name, ''), f.series_id) AS series_title,
                f.measure_name,
                CASE
                    WHEN f.series_id = 'LNS14000000' THEN 'UNEMPLOYMENT'
                    WHEN f.series_id = 'LNS13000000' THEN 'UNEMPLOYMENT'
                    WHEN f.series_id = 'LNS12000000' THEN 'EMPLOYMENT'
                    WHEN f.series_id = 'LNS11000000' THEN 'LABOR_FORCE'
                    WHEN f.series_id = 'LNS11300000' THEN 'PARTICIPATION'
                    WHEN f.series_id = 'LNS12300000' THEN 'PARTICIPATION'
                    WHEN f.series_id = 'LNS15000000' THEN 'POPULATION'
                    WHEN f.series_id = 'LNS13327709' THEN 'UNEMPLOYMENT'
                    WHEN f.series_id = 'LNS13025703' THEN 'UNEMPLOYMENT'
                    WHEN f.series_id = 'CES0000000001' THEN 'EMPLOYMENT'
                    WHEN f.series_id = 'CES0500000001' THEN 'EMPLOYMENT'
                    WHEN f.series_id = 'CES0500000002' THEN 'HOURS'
                    WHEN f.series_id IN ('CES0500000003', 'CES0500000008') THEN 'EARNINGS'
                    WHEN f.series_id IN ('CUUR0000SA0', 'CUUR0000SA0L1E', 'CWUR0000SA0') THEN 'PRICE_INDEX'
                    WHEN f.series_id = 'JTS000000000000000JOL' THEN 'OPENINGS'
                    WHEN f.series_id = 'JTS000000000000000HIR' THEN 'HIRES'
                    WHEN f.series_id = 'JTS000000000000000QUR' THEN 'QUITS'
                    WHEN f.series_id = 'JTS000000000000000LDL' THEN 'LAYOFFS'
                    WHEN f.series_id = 'JTS000000000000000TSL' THEN 'SEPARATIONS'
                    WHEN f.series_id = 'JTS000000000000000OSL' THEN 'SEPARATIONS'
                    WHEN f.program IN ('la', 'ln', 'ce') AND LOWER(COALESCE(bs.title, '')) LIKE '%unemploy%' THEN 'UNEMPLOYMENT'
                    WHEN f.program IN ('la', 'ln', 'ce') AND LOWER(COALESCE(bs.title, '')) LIKE '%labor force%' THEN 'LABOR_FORCE'
                    WHEN f.program IN ('la', 'ln', 'ce') AND LOWER(COALESCE(bs.title, '')) LIKE '%participation%' THEN 'PARTICIPATION'
                    WHEN f.program IN ('la', 'ln', 'ce') AND LOWER(COALESCE(bs.title, '')) LIKE '%population%' THEN 'POPULATION'
                    WHEN f.program = 'ce' AND LOWER(COALESCE(bs.title, '')) LIKE '%hour%' THEN 'HOURS'
                    WHEN f.program = 'ce' AND LOWER(COALESCE(bs.title, '')) LIKE '%earn%' THEN 'EARNINGS'
                    WHEN f.program = 'cu' THEN 'PRICE_INDEX'
                    WHEN f.program = 'ap' THEN 'AVERAGE_PRICE'
                    WHEN f.program = 'cx' THEN 'OTHER'
                    WHEN f.program = 'jt' AND LOWER(COALESCE(bs.title, '')) LIKE '%openings%' THEN 'OPENINGS'
                    WHEN f.program = 'jt' AND LOWER(COALESCE(bs.title, '')) LIKE '%hires%' THEN 'HIRES'
                    WHEN f.program = 'jt' AND LOWER(COALESCE(bs.title, '')) LIKE '%quits%' THEN 'QUITS'
                    WHEN f.program = 'jt' AND LOWER(COALESCE(bs.title, '')) LIKE '%layoff%' THEN 'LAYOFFS'
                    WHEN f.program = 'jt' AND LOWER(COALESCE(bs.title, '')) LIKE '%separation%' THEN 'SEPARATIONS'
                    WHEN f.program IN ('la', 'ln', 'ce') THEN 'EMPLOYMENT'
                    ELSE 'OTHER'
                END AS measure_category,
                CASE
                    WHEN f.program = 'la' AND f.measure_code IN ('03','07','08') THEN 'Percent'
                    WHEN f.program = 'la' AND f.measure_code IN ('04','05','06','09') THEN 'Persons'
                    WHEN f.series_id IN ('LNS14000000', 'LNS11300000', 'LNS12300000', 'LNS13327709') THEN 'Percent'
                    WHEN f.series_id IN ('LNS13000000', 'LNS12000000', 'LNS11000000', 'LNS15000000', 'LNS13025703') THEN 'Thousands of Persons'
                    -- An area index is relative to its own base period, which
                    -- BLS's series list records per series.
                    WHEN f.program = 'cu' AND COALESCE(
                             NULLIF(TRIM(bs.raw_metadata ->> 'base_period'), ''),
                             '1982-84=100'
                         ) = '1982-84=100'
                        THEN 'Index 1982-1984=100'
                    WHEN f.program = 'cu'
                        THEN 'Index ' || TRIM(bs.raw_metadata ->> 'base_period')
                    -- The unit is the one BLS names in the item's title:
                    -- "Eggs, grade A, large, per doz. in ..." and, with no
                    -- comma before it, "Electricity per KWH in ...".
                    WHEN f.program = 'ap'
                        THEN 'U.S. dollars ' || COALESCE(
                            SUBSTRING(bs.title FROM '\\m(per .+?) in '), 'per unit'
                        )
                    WHEN f.program = 'cx' THEN 'U.S. dollars per consumer unit per year'
                    WHEN f.series_id IN ('CES0000000001', 'CES0500000001') THEN 'Thousands of Persons'
                    WHEN f.series_id = 'CES0500000002' THEN 'Hours'
                    WHEN f.series_id = 'CES0500000003' THEN 'Dollars per Hour'
                    -- CES0500000008 is average *hourly* earnings of production
                    -- and nonsupervisory employees (BLS's own series title); it
                    -- was labelled weekly.
                    WHEN f.series_id = 'CES0500000008' THEN 'Dollars per Hour'
                    -- A JOLTS series id ends in R for a rate, L for a level.
                    WHEN f.program = 'jt' AND f.series_id LIKE '%R' THEN 'Percent'
                    WHEN f.program = 'jt' THEN 'Level in Thousands'
                    WHEN f.program = 'ln' AND LOWER(COALESCE(bs.title, '')) LIKE '%rate%' THEN 'Percent'
                    WHEN f.program = 'ln' AND LOWER(COALESCE(bs.title, '')) LIKE '%level%' THEN 'Thousands of Persons'
                    ELSE NULL
                END AS unit_of_measure,
                CASE
                    WHEN f.program = 'cu' THEN 'INDEX'
                    WHEN f.program = 'ap' THEN 'CURRENCY'
                    WHEN f.program = 'cx' THEN 'CURRENCY'
                    WHEN f.series_id IN ('LNS14000000', 'LNS11300000', 'LNS13327709') THEN 'RATE'
                    WHEN f.series_id = 'LNS12300000' THEN 'RATIO'
                    WHEN f.series_id IN ('CES0500000003', 'CES0500000008') THEN 'CURRENCY'
                    WHEN LOWER(COALESCE(bs.title, '')) LIKE '%rate%' THEN 'RATE'
                    WHEN LOWER(COALESCE(bs.title, '')) LIKE '%percent%' THEN 'PERCENT'
                    ELSE 'LEVEL'
                END AS value_type,
                f.seasonal_adjustment,
                UPPER(COALESCE(f.geo_level, 'US')),
                CASE
                    WHEN f.series_id = 'LNS14000000' THEN 'National Unemployment Rate'
                    WHEN f.series_id = 'LNS13000000' THEN 'National Unemployment Level'
                    WHEN f.series_id = 'LNS12000000' THEN 'National Employment Level'
                    WHEN f.series_id = 'LNS11000000' THEN 'National Labor Force Level'
                    WHEN f.series_id = 'LNS11300000' THEN 'National Labor Force Participation Rate'
                    WHEN f.series_id = 'LNS12300000' THEN 'National Employment Population Ratio'
                    WHEN f.series_id = 'LNS15000000' THEN 'National Not In Labor Force Level'
                    WHEN f.series_id = 'LNS13327709' THEN 'National U6 Underutilization Rate'
                    WHEN f.series_id = 'LNS13025703' THEN 'National Long Term Unemployment Level'
                    WHEN f.series_id = 'CES0000000001' THEN 'Total Nonfarm Payroll Employment'
                    WHEN f.series_id = 'CES0500000001' THEN 'Total Private Employment'
                    WHEN f.series_id = 'CES0500000002' THEN 'Average Weekly Hours Total Private'
                    WHEN f.series_id = 'CES0500000003' THEN 'Average Hourly Earnings Total Private'
                    WHEN f.series_id = 'CES0500000008' THEN 'Average Hourly Earnings Production And Nonsupervisory'
                    WHEN f.series_id = 'CUUR0000SA0' THEN 'CPI U All Items'
                    WHEN f.series_id = 'CUUR0000SA0L1E' THEN 'Core CPI U All Items Less Food And Energy'
                    WHEN f.series_id = 'CWUR0000SA0' THEN 'CPI W All Items'
                    WHEN f.series_id = 'JTS000000000000000JOL' THEN 'JOLTS Job Openings'
                    WHEN f.series_id = 'JTS000000000000000HIR' THEN 'JOLTS Hires'
                    WHEN f.series_id = 'JTS000000000000000QUR' THEN 'JOLTS Quits'
                    WHEN f.series_id = 'JTS000000000000000LDL' THEN 'JOLTS Layoffs And Discharges'
                    WHEN f.series_id = 'JTS000000000000000TSL' THEN 'JOLTS Total Separations'
                    WHEN f.series_id = 'JTS000000000000000OSL' THEN 'JOLTS Other Separations'
                    ELSE NULL::TEXT
                END AS gold_metric_name,
                CASE
                    WHEN f.series_id IN ('LNS14000000', 'CES0000000001', 'CUUR0000SA0', 'JTS000000000000000JOL') THEN 'HEADLINE'
                    WHEN f.series_id IN ('LNS11300000', 'LNS12300000', 'LNS15000000', 'LNS13327709', 'LNS13025703') THEN 'LABOR_SLACK_CONTEXT'
                    WHEN f.series_id IN ('CES0500000002', 'CES0500000003', 'CES0500000008') THEN 'LABOR_INCOME_CONTEXT'
                    WHEN f.series_id IN ('CUUR0000SA0L1E', 'CWUR0000SA0') THEN 'INFLATION_CONTEXT'
                    WHEN f.series_id IN ('JTS000000000000000HIR', 'JTS000000000000000QUR', 'JTS000000000000000LDL', 'JTS000000000000000TSL', 'JTS000000000000000OSL') THEN 'FLOW_CONTEXT'
                    ELSE 'SUPPORTING'
                END AS analytic_role,
                CASE
                    WHEN f.series_id IN ('LNS12000000', 'LNS13000000', 'LNS14000000', 'LNS11000000', 'LNS11300000', 'LNS12300000', 'LNS15000000', 'LNS13327709', 'LNS13025703')
                        THEN 'CPS household survey series. These are people-based labor-force measures and should not be compared directly to CES payroll jobs.'
                    WHEN f.series_id IN ('CES0000000001', 'CES0500000001', 'CES0500000002', 'CES0500000003', 'CES0500000008')
                        THEN 'CES establishment/payroll survey series. These measure jobs, hours, and earnings at employers, not employed persons.'
                    WHEN f.series_id IN ('CUUR0000SA0', 'CUUR0000SA0L1E', 'CWUR0000SA0')
                        THEN 'CPI price index series. These are inflation context measures and are not directly comparable to labor levels or rates.'
                    -- Below the nation (grocery-and-gasoline-prices): the index
                    -- base, the sampling error and the cadence are part of
                    -- what the series is.
                    WHEN f.program = 'cu' AND COALESCE(f.geo_level, 'us') <> 'us'
                        THEN 'CPI price index for one area. Its level is relative to this series'' own base period, so levels are not comparable across areas: compare percent changes. Area indexes carry substantially greater sampling error than the national CPI (BLS Handbook of Methods). Published '
                             || CASE
                                    WHEN f.geo_level = 'provider_area'
                                         AND SUBSTRING(f.series_id FROM 5 FOR 4) NOT IN ('S12A', 'S23A', 'S49A')
                                        THEN 'every other month; a month BLS does not publish has no value.'
                                    ELSE 'monthly.'
                                END
                    WHEN f.program = 'ap'
                        THEN 'Average price in U.S. dollars for one item in one area, estimated from the CPI sample. Comparable across areas in dollars; not an index.'
                    WHEN f.program = 'cx'
                        THEN 'Consumer Expenditure Survey mean: average annual spending in U.S. dollars per consumer unit (household) in the group, from interview and diary samples. Published yearly for the nation, the four Census regions and household types; spending, not a price.'
                    WHEN f.series_id IN ('JTS000000000000000JOL', 'JTS000000000000000HIR', 'JTS000000000000000QUR', 'JTS000000000000000LDL', 'JTS000000000000000TSL', 'JTS000000000000000OSL')
                        THEN 'JOLTS labor-flow series. These represent openings or turnover flows rather than employment stock measures.'
                    ELSE 'Preserve survey-specific interpretation; avoid cross-survey equivalence by label similarity.'
                END AS semantic_notes
            FROM silver_bls.fact_labor_statistics f
            LEFT JOIN raw_bls.bls_series bs
                ON bs.series_id = f.series_id
               AND bs.program = f.program
            JOIN gold_bls.dim_bls_survey s
              ON s.program_code = UPPER(f.program)
            WHERE f.series_id IS NOT NULL
              AND f.series_id <> ''
            ORDER BY f.series_id, f.period_date DESC
            ON CONFLICT (series_id)
            DO UPDATE SET
                bls_survey_sk = EXCLUDED.bls_survey_sk,
                program_code = EXCLUDED.program_code,
                series_title = EXCLUDED.series_title,
                measure_name = EXCLUDED.measure_name,
                measure_category = EXCLUDED.measure_category,
                unit_of_measure = EXCLUDED.unit_of_measure,
                value_type = EXCLUDED.value_type,
                seasonal_adjustment_status = EXCLUDED.seasonal_adjustment_status,
                geographic_level = EXCLUDED.geographic_level,
                gold_metric_name = EXCLUDED.gold_metric_name,
                analytic_role = EXCLUDED.analytic_role,
                semantic_notes = EXCLUDED.semantic_notes,
                updated_at = NOW()
            -- Only a row whose attributes changed is rewritten
            -- (refresh-churn audit, 2026-11-06).
            WHERE (gold_bls.dim_bls_series.bls_survey_sk,
                    gold_bls.dim_bls_series.program_code,
                    gold_bls.dim_bls_series.series_title,
                    gold_bls.dim_bls_series.measure_name,
                    gold_bls.dim_bls_series.measure_category,
                    gold_bls.dim_bls_series.unit_of_measure,
                    gold_bls.dim_bls_series.value_type,
                    gold_bls.dim_bls_series.seasonal_adjustment_status,
                    gold_bls.dim_bls_series.geographic_level,
                    gold_bls.dim_bls_series.gold_metric_name,
                    gold_bls.dim_bls_series.analytic_role,
                    gold_bls.dim_bls_series.semantic_notes) IS DISTINCT FROM (EXCLUDED.bls_survey_sk,
                    EXCLUDED.program_code,
                    EXCLUDED.series_title,
                    EXCLUDED.measure_name,
                    EXCLUDED.measure_category,
                    EXCLUDED.unit_of_measure,
                    EXCLUDED.value_type,
                    EXCLUDED.seasonal_adjustment_status,
                    EXCLUDED.geographic_level,
                    EXCLUDED.gold_metric_name,
                    EXCLUDED.analytic_role,
                    EXCLUDED.semantic_notes);
            """
        )

        cur.execute("SELECT COUNT(*) FROM gold_bls.dim_bls_series")
        row_count = cur.fetchone()[0]
        conn.commit()

    logger.info("refresh_bls_elements: dim_bls_series row_count=%d", row_count)
    return row_count
