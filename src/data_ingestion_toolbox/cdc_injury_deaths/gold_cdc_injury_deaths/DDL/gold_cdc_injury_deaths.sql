-- Publication views over CDC's suicide, homicide and firearm injury death
-- figures (Mapping Injury, Overdose, and Violence). Applied by the bootstrap
-- manifest in the `gold` phase and re-applied by the DAG's
-- `ensure_cdc_injury_deaths_schema` task; this file is the only definition of
-- these views.

CREATE SCHEMA IF NOT EXISTS gold_cdc_injury_deaths;

-- The published measures. Kept equal to cdc_injury_deaths/registry.py by a unit test.
CREATE OR REPLACE VIEW gold_cdc_injury_deaths.measure_definition AS
SELECT measure.metric_key::TEXT AS metric_key,
       measure.metric_key::TEXT AS measure_id,
       measure.intent_code::TEXT AS intent_code,
       measure.label::TEXT AS measure_label,
       measure.unit::TEXT AS unit,
       (measure.definition || ' '
        || CASE WHEN measure.unit = 'deaths'
                THEN 'The number of deaths of residents of the place, as CDC counts them. '
                     || 'CDC withholds counts from 1 to 9 ("1-9", served as suppressed, never '
                     || 'as zero) and for a few counties states only a range such as "10-50". '
                ELSE 'Deaths per 100,000 residents, as CDC states it; national monthly rates are '
                     || 'stated at a yearly pace. Where CDC''s Bayesian model made the rate '
                     || '(counties with 1 to 9 deaths), the rate is not shown here; CDC''s '
                     || 'unstable rates are not shown either. '
           END
        || 'Firearm deaths include firearm suicides and firearm homicides, so these measures '
        || 'overlap and are not to be added together. Periods: calendar years from 2019 and '
        || 'the latest trailing twelve months; the nation also by month. Recent periods are '
        || 'provisional and CDC revises them. Source: Centers for Disease Control and '
        || 'Prevention, Mapping Injury, Overdose, and Violence, from National Vital '
        || 'Statistics System death certificates.')::TEXT AS observation_basis
FROM (VALUES
    ('suicide_deaths', 'All_Suicide', 'Suicide deaths', 'deaths',
     'Deaths from suicide, by any method.'),
    ('suicide_death_rate', 'All_Suicide', 'Suicide deaths per 100,000 people',
     'deaths per 100,000 people', 'Deaths from suicide, by any method.'),
    ('homicide_deaths', 'All_Homicide', 'Homicide deaths', 'deaths',
     'Deaths from homicide, by any method.'),
    ('homicide_death_rate', 'All_Homicide', 'Homicide deaths per 100,000 people',
     'deaths per 100,000 people', 'Deaths from homicide, by any method.'),
    ('firearm_deaths', 'FA_Deaths', 'Firearm injury deaths', 'deaths',
     'Deaths from any firearm injury: suicide, homicide, unintentional, legal intervention '
     || 'and undetermined intent.'),
    ('firearm_death_rate', 'FA_Deaths', 'Firearm injury deaths per 100,000 people',
     'deaths per 100,000 people',
     'Deaths from any firearm injury: suicide, homicide, unintentional, legal intervention '
     || 'and undetermined intent.'),
    ('firearm_suicide_deaths', 'FA_Suicide', 'Firearm suicide deaths', 'deaths',
     'Deaths from firearm suicide.'),
    ('firearm_suicide_death_rate', 'FA_Suicide', 'Firearm suicide deaths per 100,000 people',
     'deaths per 100,000 people', 'Deaths from firearm suicide.'),
    ('firearm_homicide_deaths', 'FA_Homicide', 'Firearm homicide deaths', 'deaths',
     'Deaths from firearm homicide.'),
    ('firearm_homicide_death_rate', 'FA_Homicide', 'Firearm homicide deaths per 100,000 people',
     'deaths per 100,000 people', 'Deaths from firearm homicide.')
) AS measure(metric_key, intent_code, label, unit, definition);

-- Every published figure: a figure CDC changed is a second row with its own
-- read and retrieval time, never an overwrite. The predicate states the
-- served geography rule (DB-035).
CREATE OR REPLACE VIEW gold_cdc_injury_deaths.observation_revision AS
SELECT fact.metric_key,
       measure.measure_id,
       measure.measure_label,
       measure.unit,
       measure.observation_basis,
       fact.period_type,
       EXTRACT(YEAR FROM fact.period_end)::INTEGER AS year,
       fact.period_start,
       fact.period_end,
       fact.period_label,
       fact.geo_id,
       fact.geo_sk,
       fact.geo_type,
       gold_glossary.geo_grain(fact.geo_type) AS geo_level,
       fact.value_source,
       fact.value,
       fact.value_status,
       fact.missing_reason,
       fact.data_as_of,
       snapshot.published_at,
       fact.retrieved_at,
       TO_CHAR(fact.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       (fact.period_type || '|' || fact.period_start || '|' || fact.period_end || '|'
           || fact.geo_id || '|' || fact.metric_key)::TEXT AS source_record_id,
       fact.source_row_id,
       fact.capture_id,
       fact.run_id
FROM silver_cdc_injury_deaths.fact_figure AS fact
JOIN control.cdc_injury_deaths_snapshot AS snapshot ON snapshot.run_id = fact.run_id
JOIN gold_cdc_injury_deaths.measure_definition AS measure ON measure.metric_key = fact.metric_key
WHERE snapshot.status = 'published'
  AND fact.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- One figure per measure, place and period: the newest published read.
CREATE OR REPLACE VIEW gold_cdc_injury_deaths.observation_latest AS
SELECT DISTINCT ON (revision.metric_key, revision.geo_id, revision.period_type,
                    revision.period_start, revision.period_end)
       revision.*
FROM gold_cdc_injury_deaths.observation_revision AS revision
ORDER BY revision.metric_key, revision.geo_id, revision.period_type,
         revision.period_start, revision.period_end,
         revision.published_at DESC, revision.capture_id DESC;

CREATE OR REPLACE VIEW gold_cdc_injury_deaths.measure_export AS
SELECT metric_key AS source_object_key, metric_key, measure_id,
       measure_label, unit, observation_basis, intent_code,
       'cdc_injury_deaths:v1'::TEXT AS schema_version
FROM gold_cdc_injury_deaths.measure_definition;

COMMENT ON SCHEMA gold_cdc_injury_deaths IS
    'Policy-free publication views for suicide, homicide and firearm injury deaths (CDC).';

COMMENT ON VIEW gold_cdc_injury_deaths.observation_latest IS
    'One injury death count or rate per measure, place and period: the newest published read.';
