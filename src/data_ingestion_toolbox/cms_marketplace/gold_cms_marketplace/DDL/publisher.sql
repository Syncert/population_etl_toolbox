-- Provider-neutral glossary publisher contract for Marketplace plan premiums
-- and open enrollment (health-insurance-premiums). One row per published
-- measure. The aggregate reads the revision view and is first hashed down to
-- one row per measure, geography type and run, so only those few rows are
-- sorted (speed gate). Applied in the `publisher` phase and re-applied by the
-- DAG's `ensure_cms_marketplace_schema` task.
CREATE OR REPLACE VIEW gold_cms_marketplace.metric_publisher AS
SELECT 'CMS_MARKETPLACE'::TEXT AS source_code,
       '1.0'::TEXT AS publisher_contract_version,
       served.metric_key AS source_object_key,
       'measure'::TEXT AS source_object_type,
       (export.measure_label || CASE export.product
           WHEN 'open_enrollment' THEN ' (Marketplace)' ELSE ' (HealthCare.gov)'
       END)::TEXT AS metric_display_name,
       export.unit::TEXT AS units,
       'source_fact'::TEXT AS measure_kind,
       served.valid_geo_grains,
       ARRAY['ANNUAL']::TEXT[] AS valid_time_grains,
       NULL::TEXT AS aggregation_characteristic,
       JSONB_BUILD_OBJECT(
           'schema', 'gold_cms_marketplace',
           'relation', 'observation_revision',
           'key', served.metric_key
       ) AS physical_lineage,
       served.source_watermark,
       served.source_run_id,
       served.publication_time,
       CASE export.product
           WHEN 'open_enrollment' THEN
               'Centers for Medicare & Medicaid Services Marketplace Open Enrollment Period Public Use Files'
           ELSE 'Centers for Medicare & Medicaid Services HealthCare.gov plan landscape files'
       END::TEXT AS source_name,
       'government-administrative-records'::TEXT AS source_type,
       CASE export.product
           WHEN 'open_enrollment' THEN
               'https://www.cms.gov/data-research/statistics-trends-reports/marketplace-products/2026-marketplace-open-enrollment-period-public-use-files'
           ELSE 'https://www.healthcare.gov/health-plan-information/'
       END::TEXT AS reference_url
FROM (
    SELECT grouped.metric_key,
           MAX(grouped.max_year)::TEXT AS source_watermark,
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
               MAX(revision.year) AS max_year,
               -- Not null exactly when some figure of the group has a value.
               MAX(revision.value) AS value
        FROM gold_cms_marketplace.observation_revision AS revision
        GROUP BY revision.metric_key, revision.geo_type, revision.run_id, revision.published_at
    ) AS grouped
    GROUP BY grouped.metric_key
) AS served
JOIN gold_cms_marketplace.measure_export AS export ON export.source_object_key = served.metric_key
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
        GRANT USAGE ON SCHEMA gold_cms_marketplace TO api_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA gold_cms_marketplace TO api_reader;
        -- Only the owner (or a member of it) may record its defaults; a
        -- connection that is neither still grants every relation above, and
        -- this file is re-applied whenever the source's DDL changes.
        BEGIN
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA gold_cms_marketplace GRANT SELECT ON TABLES TO api_reader',
                _owner
            );
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE NOTICE 'default privileges for % in gold_cms_marketplace not recorded: %', _owner, SQLERRM;
        END;
    END IF;
END $$;
