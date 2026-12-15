-- Provider-neutral glossary publisher contract for the religion census
-- studies (religious-congregations-and-membership). One row per registered
-- figure and scope: `all` (the study's total of every reporting group) and
-- `group` (each family or body, with the group as a dimension). Grains are
-- aggregated from the rows the revision view actually serves. Applied in the
-- `publisher` phase and re-applied by the DAG's
-- `ensure_religion_census_schema` task.
CREATE OR REPLACE VIEW gold_religion_census.metric_publisher AS
SELECT 'RELIGION_CENSUS'::TEXT AS source_code,
       '1.0'::TEXT AS publisher_contract_version,
       'religion:' || measure.measure_id || ':' || scope.scope AS source_object_key,
       'measure'::TEXT AS source_object_type,
       (measure.measure_label
           || CASE WHEN scope.scope = 'all' THEN ', all reporting groups'
                   ELSE ', by religious group' END)::TEXT AS metric_display_name,
       measure.unit::TEXT AS units,
       'source_fact'::TEXT AS measure_kind,
       served.valid_geo_grains,
       ARRAY['ANNUAL']::TEXT[] AS valid_time_grains,
       NULL::TEXT AS aggregation_characteristic,
       JSONB_BUILD_OBJECT(
           'schema', 'gold_religion_census',
           'relation', 'observation_revision',
           'key', 'religion:' || measure.measure_id || ':' || scope.scope
       ) AS physical_lineage,
       served.source_watermark,
       served.source_run_id,
       served.publication_time,
       'Religious Congregations and Membership Studies (ASARB, with ARDA files for 1952-2010)'::TEXT AS source_name,
       'academic-data-archive'::TEXT AS source_type,
       'https://www.usreligioncensus.org/'::TEXT AS reference_url
FROM silver_religion_census.dim_measure AS measure
CROSS JOIN (VALUES ('all'), ('group')) AS scope(scope)
JOIN LATERAL (
    SELECT MAX(served_row.period_start)::TEXT AS source_watermark,
           COALESCE(
               ARRAY_AGG(DISTINCT gold_glossary.geo_grain(served_row.geo_type)
                         ORDER BY gold_glossary.geo_grain(served_row.geo_type))
                   FILTER (WHERE served_row.value IS NOT NULL),
               ARRAY[]::TEXT[]
           )::TEXT[] AS valid_geo_grains,
           (ARRAY_AGG(served_row.run_id ORDER BY served_row.published_at DESC))[1] AS source_run_id,
           MAX(served_row.published_at) AS publication_time
    FROM gold_religion_census.observation_revision AS served_row
    WHERE served_row.measure_id = measure.measure_id
      AND (served_row.group_kind = 'all') = (scope.scope = 'all')
) AS served ON served.publication_time IS NOT NULL;
