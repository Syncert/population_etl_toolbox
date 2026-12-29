-- Publication views over the American Time Use Survey series
-- (american-time-use). Applied by the bootstrap manifest in the `gold` phase
-- and re-applied by the DAG's `ensure_bls_atus_schema` task; this file is the
-- only definition of these views.

CREATE SCHEMA IF NOT EXISTS gold_bls_atus;

-- What each series measures, as the newest published BLS catalog states it.
CREATE OR REPLACE VIEW gold_bls_atus.series_definition AS
SELECT DISTINCT ON (catalog.series_id)
       catalog.series_id AS metric_key,
       catalog.series_id AS measure_id,
       catalog.series_title AS measure_label,
       catalog.measure_data_type,
       (CASE
            WHEN catalog.measure_data_type ILIKE 'Average hours per day%' THEN 'hours per day'
            WHEN catalog.measure_data_type ILIKE 'Average minutes per day%' THEN 'minutes per day'
            WHEN catalog.measure_data_type ILIKE 'Percent%' THEN 'percent'
            WHEN catalog.measure_data_type ILIKE 'Number of persons%thousands%' THEN 'thousands of people'
            ELSE COALESCE(catalog.measure_data_type, 'as stated')
        END)::TEXT AS unit,
       catalog.catalog ->> 'cps_activity' AS activity,
       catalog.catalog ->> 'demographic_gender' AS sex,
       catalog.catalog ->> 'demographic_age' AS age,
       catalog.catalog ->> 'cps_labor_force_status' AS labor_force_status,
       catalog.catalog ->> 'demographic_children' AS household_children,
       catalog.catalog ->> 'day_of_week' AS days,
       ('An annual national estimate from the American Time Use Survey, as the Bureau of '
           || 'Labor Statistics publishes it: '
           || COALESCE(catalog.measure_data_type, 'as stated')
           || '. People aged 15 and over unless the series names another group; an average '
           || 'over every day of the year unless it names the days. No figure is published '
           || 'for 2020, when collection stopped for two months. Source: BLS, American Time '
           || 'Use Survey, series ' || catalog.series_id || '.')::TEXT AS observation_basis
FROM silver_bls_atus.series_catalog AS catalog
JOIN control.bls_atus_request AS request ON request.run_id = catalog.run_id
WHERE request.status = 'published'
ORDER BY catalog.series_id, request.published_at DESC, catalog.capture_id DESC;

-- Every published capture of every figure: a revised estimate is a second row
-- with its own capture and retrieval time, never an overwrite. The predicate
-- states the served geography rule (DB-035).
CREATE OR REPLACE VIEW gold_bls_atus.observation_revision AS
SELECT fact.series_id AS metric_key,
       definition.measure_id,
       definition.measure_label,
       definition.unit,
       definition.activity,
       definition.sex,
       definition.age,
       definition.labor_force_status,
       definition.household_children,
       definition.days,
       definition.observation_basis,
       fact.year,
       MAKE_DATE(fact.year, 1, 1) AS period_start,
       MAKE_DATE(fact.year, 12, 31) AS period_end,
       fact.geo_id,
       fact.geo_sk,
       fact.geo_type,
       gold_glossary.geo_grain(fact.geo_type) AS geo_level,
       fact.value_source,
       fact.value,
       fact.value_status,
       fact.missing_reason,
       fact.footnote,
       request.published_at,
       fact.retrieved_at,
       TO_CHAR(fact.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       (fact.year || '|' || fact.series_id)::TEXT AS source_record_id,
       fact.capture_id,
       fact.run_id
FROM silver_bls_atus.fact_figure AS fact
JOIN control.bls_atus_request AS request ON request.run_id = fact.run_id
JOIN gold_bls_atus.series_definition AS definition ON definition.metric_key = fact.series_id
WHERE request.status = 'published'
  AND fact.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- One figure per series and year: the newest published capture.
CREATE OR REPLACE VIEW gold_bls_atus.observation_latest AS
SELECT DISTINCT ON (revision.metric_key, revision.year)
       revision.*
FROM gold_bls_atus.observation_revision AS revision
ORDER BY revision.metric_key, revision.year,
         revision.retrieved_at DESC, revision.capture_id DESC;

CREATE OR REPLACE VIEW gold_bls_atus.measure_export AS
SELECT metric_key AS source_object_key, metric_key, measure_id,
       measure_label, unit, observation_basis, measure_data_type,
       'bls_atus:v1'::TEXT AS schema_version
FROM gold_bls_atus.series_definition;

COMMENT ON SCHEMA gold_bls_atus IS
    'Policy-free publication views for the American Time Use Survey series (BLS).';

COMMENT ON VIEW gold_bls_atus.observation_latest IS
    'One national ATUS estimate per series and year: the newest published capture.';
