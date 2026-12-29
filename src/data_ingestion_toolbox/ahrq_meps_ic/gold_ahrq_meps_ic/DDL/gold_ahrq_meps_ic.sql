-- Publication views over employer premiums from the MEPS Insurance Component
-- (health-insurance-premiums). Applied by the bootstrap manifest in the
-- `gold` phase and re-applied by the DAG's `ensure_ahrq_meps_ic_schema` task;
-- this file is the only definition of these views.

CREATE SCHEMA IF NOT EXISTS gold_ahrq_meps_ic;

-- The published measures. Kept equal to ahrq_meps_ic/measures.py by a unit test.
CREATE OR REPLACE VIEW gold_ahrq_meps_ic.measure_definition AS
SELECT measure.metric_key::TEXT AS metric_key,
       measure.metric_key::TEXT AS measure_id,
       measure.table_number::TEXT AS table_number,
       measure.label::TEXT AS measure_label,
       measure.unit::TEXT AS unit,
       (measure.basis || ' Private-sector employers of every size; government employers are '
           || 'not in this table. An estimate from a yearly survey of employers, with the '
           || 'standard error the agency states. Nothing was surveyed for 2007, and before 2003 '
           || 'some states are not shown separately. Source: Agency for Healthcare Research and '
           || 'Quality, Medical Expenditure Panel Survey, Insurance Component, table '
           || measure.table_number || '.')::TEXT AS observation_basis
FROM (VALUES
    ('single_premium', 'II.C.1', 'Average total premium for single coverage', 'dollars per year',
     'The average yearly premium for a plan covering one employee: the employer''s part and the '
     || 'employee''s part together, per enrolled employee.'),
    ('single_employee_contribution', 'II.C.2', 'Average employee contribution for single coverage',
     'dollars per year',
     'The part of the yearly premium the employee pays for a plan covering one employee, '
     || 'averaged over enrolled employees.'),
    ('single_employee_share', 'II.C.3', 'Share of premiums paid by employees with single coverage',
     'percent', 'The part of all single-coverage premiums that employees pay, as the agency states it.'),
    ('family_premium', 'II.D.1', 'Average total premium for family coverage', 'dollars per year',
     'The average yearly premium for a family plan: the employer''s part and the employee''s part '
     || 'together, per enrolled employee.'),
    ('family_employee_contribution', 'II.D.2', 'Average employee contribution for family coverage',
     'dollars per year',
     'The part of the yearly premium the employee pays for a family plan, averaged over enrolled '
     || 'employees.'),
    ('family_employee_share', 'II.D.3', 'Share of premiums paid by employees with family coverage',
     'percent', 'The part of all family-coverage premiums that employees pay, as the agency states it.'),
    ('individual_deductible', 'II.F.2', 'Average individual deductible for single coverage',
     'dollars per year',
     'The average yearly deductible of employees with single coverage in a plan that has a '
     || 'deductible. Employees in plans without one are left out. Published from 2002.'),
    ('family_deductible', 'II.F.3', 'Average family deductible for family coverage',
     'dollars per year',
     'The average yearly family deductible of employees with family coverage in a plan that has a '
     || 'deductible. Employees in plans without one are left out. Published from 2002.')
) AS measure(metric_key, table_number, label, unit, basis);

-- Every published capture of every figure: a replaced file is a second row
-- with its own capture and retrieval time, never an overwrite. The predicate
-- states the served geography rule (DB-035).
CREATE OR REPLACE VIEW gold_ahrq_meps_ic.observation_revision AS
SELECT fact.metric_key,
       measure.measure_id,
       measure.measure_label,
       measure.unit,
       measure.observation_basis,
       fact.survey_year AS year,
       MAKE_DATE(fact.survey_year, 1, 1) AS period_start,
       MAKE_DATE(fact.survey_year, 12, 31) AS period_end,
       fact.geo_id,
       fact.geo_sk,
       fact.geo_type,
       gold_glossary.geo_grain(fact.geo_type) AS geo_level,
       fact.value_source,
       fact.value,
       fact.value_status,
       fact.missing_reason,
       fact.standard_error,
       fact.standard_error_source,
       fact.footnote,
       file.published_at,
       fact.retrieved_at,
       TO_CHAR(fact.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       (fact.survey_year || '|' || fact.geo_id || '|' || fact.metric_key)::TEXT AS source_record_id,
       fact.capture_id,
       fact.run_id
FROM silver_ahrq_meps_ic.fact_figure AS fact
JOIN control.ahrq_meps_ic_file AS file ON file.run_id = fact.run_id
JOIN gold_ahrq_meps_ic.measure_definition AS measure ON measure.metric_key = fact.metric_key
WHERE file.status = 'published'
  AND fact.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- One figure per measure, place and survey year: the newest published capture.
CREATE OR REPLACE VIEW gold_ahrq_meps_ic.observation_latest AS
SELECT DISTINCT ON (revision.metric_key, revision.geo_id, revision.year)
       revision.*
FROM gold_ahrq_meps_ic.observation_revision AS revision
ORDER BY revision.metric_key, revision.geo_id, revision.year,
         revision.retrieved_at DESC, revision.capture_id DESC;

CREATE OR REPLACE VIEW gold_ahrq_meps_ic.measure_export AS
SELECT metric_key AS source_object_key, metric_key, measure_id,
       measure_label, unit, observation_basis, table_number,
       'ahrq_meps_ic:v1'::TEXT AS schema_version
FROM gold_ahrq_meps_ic.measure_definition;

COMMENT ON SCHEMA gold_ahrq_meps_ic IS
    'Policy-free publication views for employer health premiums (MEPS Insurance Component).';

COMMENT ON VIEW gold_ahrq_meps_ic.observation_latest IS
    'One employer premium figure per measure, place and survey year: the newest published capture.';
