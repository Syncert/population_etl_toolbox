-- Provider-neutral glossary publisher contract for household debt from the New
-- York Fed's Household Debt and Credit workbooks (household-debt). One row per published
-- measure. The aggregate reads the revision view and is first hashed down to
-- one row per measure, geography type and run, so only those few rows are
-- sorted (speed gate). Applied in the `publisher` phase and re-applied by the
-- DAG's `ensure_nyfed_hhdc_schema` task.
CREATE OR REPLACE VIEW gold_nyfed_hhdc.metric_publisher AS
SELECT 'NYFED_HHDC'::TEXT AS source_code,
       '1.0'::TEXT AS publisher_contract_version,
       served.metric_key AS source_object_key,
       'measure'::TEXT AS source_object_type,
       (export.measure_label || CASE export.file_scope WHEN 'state' THEN ' (state tables)' ELSE '' END)::TEXT AS metric_display_name,
       export.unit::TEXT AS units,
       'source_fact'::TEXT AS measure_kind,
       served.valid_geo_grains,
       ARRAY['QUARTERLY']::TEXT[] AS valid_time_grains,
       NULL::TEXT AS aggregation_characteristic,
       JSONB_BUILD_OBJECT(
           'schema', 'gold_nyfed_hhdc',
           'relation', 'observation_revision',
           'key', served.metric_key
       ) AS physical_lineage,
       served.source_watermark,
       served.source_run_id,
       served.publication_time,
       'Federal Reserve Bank of New York, Household Debt and Credit (New York Fed Consumer Credit Panel / Equifax)'::TEXT AS source_name,
       'government-statistical-program'::TEXT AS source_type,
       'https://www.newyorkfed.org/microeconomics/hhdc'::TEXT AS reference_url
FROM (
    SELECT grouped.metric_key,
           (MAX(grouped.max_period) / 10 || 'Q' || MAX(grouped.max_period) % 10)::TEXT AS source_watermark,
           COALESCE(
               ARRAY_AGG(DISTINCT gold_glossary.geo_grain(grouped.geo_type)
                         ORDER BY gold_glossary.geo_grain(grouped.geo_type))
                   FILTER (WHERE grouped.value IS NOT NULL),
               ARRAY[]::TEXT[]
           )::TEXT[] AS valid_geo_grains,
           (ARRAY_AGG(grouped.run_id ORDER BY grouped.published_at DESC))[1] AS source_run_id,
           MAX(grouped.published_at) AS publication_time
    FROM (
        SELECT revision.metric_key,
               revision.geo_type,
               revision.run_id,
               revision.published_at,
               MAX(revision.year * 10 + revision.quarter) AS max_period,
               -- Not null exactly when some figure of the group has a value.
               MAX(revision.value) AS value
        FROM gold_nyfed_hhdc.observation_revision AS revision
        GROUP BY revision.metric_key, revision.geo_type, revision.run_id, revision.published_at
    ) AS grouped
    GROUP BY grouped.metric_key
) AS served
JOIN gold_nyfed_hhdc.measure_export AS export ON export.source_object_key = served.metric_key
WHERE served.publication_time IS NOT NULL;

-- The API reads gold only, as `api_reader`. `sql/bootstrap/001_api_readonly.sql`
-- grants it on a fresh install, but a warehouse bootstrapped before this
-- source existed never re-applies that file, so the source's own DDL grants
-- what the API reads: usage of the gold schema, SELECT on its relations, and
-- SELECT on the relations the schema's owner creates in it later. The gold
-- views read silver as their owner, so the API needs no silver grant.
-- Skipped where the role does not exist (a test database). Rerun-safe.
DO $$
DECLARE
    _owner TEXT := (
        SELECT pg_catalog.pg_get_userbyid(datdba)
          FROM pg_catalog.pg_database
         WHERE datname = current_database()
    );
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'api_reader') THEN
        GRANT USAGE ON SCHEMA gold_nyfed_hhdc TO api_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA gold_nyfed_hhdc TO api_reader;
        -- Only the owner (or a member of it) may record its defaults; a
        -- connection that is neither still grants every relation above, and
        -- this file is re-applied whenever the source's DDL changes.
        BEGIN
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA gold_nyfed_hhdc GRANT SELECT ON TABLES TO api_reader',
                _owner
            );
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE NOTICE 'default privileges for % in gold_nyfed_hhdc not recorded: %', _owner, SQLERRM;
        END;
    END IF;
END $$;
