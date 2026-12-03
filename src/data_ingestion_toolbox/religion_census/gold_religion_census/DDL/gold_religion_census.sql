-- Publication views over published religion census releases
-- (religious-congregations-and-membership). Applied by the bootstrap
-- manifest in the `gold` phase and re-applied by the DAG's
-- `ensure_religion_census_schema` task; this file is the only definition of
-- these views.

CREATE SCHEMA IF NOT EXISTS gold_religion_census;

-- Every published revision of every served figure: the as-released surface.
-- Only studies whose publication is `served` appear: a study awaiting its
-- publisher's permission stays in silver for analysis. Groups keep each
-- study's own codes and names; a series across studies is the `all` total.
CREATE OR REPLACE VIEW gold_religion_census.observation_revision AS
SELECT figure.measure_id,
       'religion:' || figure.measure_id || ':'
           || CASE WHEN study_group.group_kind = 'all' THEN 'all' ELSE 'group' END
           AS metric_key,
       -- The key's parts, so a read binds each to its own column.
       'religion'::TEXT AS metric_family,
       CASE WHEN study_group.group_kind = 'all' THEN 'all' ELSE 'group' END AS metric_scope,
       measure.measure_label,
       measure.unit,
       measure.basis,
       MAKE_DATE(study.study_year, 1, 1) AS period_start,
       MAKE_DATE(study.study_year, 12, 31) AS period_end,
       study.study_year,
       study.study_key,
       study.title AS study_title,
       study.publisher,
       study.participation_note AS coverage_note,
       figure.group_key,
       study_group.group_label,
       study_group.group_kind,
       study_group.group_note,
       study_group.denomination_code,
       area.source_area,
       area.area_name,
       area.geo_id,
       entity.geo_sk,
       area.geo_level AS geo_type,
       gold_glossary.geo_grain(area.geo_level) AS geo_level,
       area.geography_status,
       figure.value,
       figure.value_status,
       figure.value_source,
       figure.source_variable,
       capture.retrieved_at,
       TO_CHAR(capture.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       md5(figure.study_key || '|' || figure.geo_level || '|' || figure.source_area
           || '|' || figure.group_key || '|' || figure.measure_id) AS source_record_id,
       figure.capture_id,
       release.run_id,
       release.release_id,
       release.published_at
FROM silver_religion_census.figure AS figure
JOIN control.religion_census_release AS release ON release.release_id = figure.release_id
JOIN silver_religion_census.study AS study ON study.study_key = figure.study_key
JOIN silver_religion_census.study_group AS study_group
  ON study_group.study_key = figure.study_key AND study_group.group_key = figure.group_key
JOIN silver_religion_census.area AS area
  ON area.study_key = figure.study_key
 AND area.geo_level = figure.geo_level
 AND area.source_area = figure.source_area
JOIN raw_capture.response_capture AS capture ON capture.capture_id = figure.capture_id
JOIN silver_religion_census.dim_measure AS measure ON measure.measure_id = figure.measure_id
LEFT JOIN silver_ref.dim_geo_entity AS entity ON entity.geo_id = area.geo_id
WHERE release.status = 'published'
  AND study.publication = 'served'
  -- An `unmapped` area (a county since merged or renamed) is served on its
  -- published code, as other sources serve theirs; any status the shared
  -- geography could not place is refused (DB-035).
  AND area.geography_status NOT IN ('unsupported', 'ambiguous');

-- The newest published revision of each served figure: a revision no later
-- published release of the same figure replaces. Written as NOT EXISTS, not
-- DISTINCT ON, so a read of one place filters before it looks for newer
-- revisions (the figure's primary key serves the probe); DISTINCT ON sorted
-- every served figure in the country before the place filter applied.
CREATE OR REPLACE VIEW gold_religion_census.observation_latest AS
SELECT revision.*
FROM gold_religion_census.observation_revision AS revision
WHERE NOT EXISTS (
    SELECT 1
    FROM silver_religion_census.figure AS newer
    JOIN control.religion_census_release AS newer_release
      ON newer_release.release_id = newer.release_id
    WHERE newer.study_key = revision.study_key
      AND newer.geo_level = revision.geo_type
      AND newer.source_area = revision.source_area
      AND newer.group_key = revision.group_key
      AND newer.measure_id = revision.measure_id
      AND newer_release.status = 'published'
      AND (newer_release.published_at, newer_release.release_id)
          > (revision.published_at, revision.release_id)
);

-- What each study holds and why it is or is not served, for the coverage note
-- a page shows beside the figures.
CREATE OR REPLACE VIEW gold_religion_census.study_coverage AS
SELECT study.study_key,
       study.study_year,
       study.title,
       study.publisher,
       study.publication,
       study.participation_note,
       study.group_count,
       study.adherent_group_count
FROM silver_religion_census.study AS study;

CREATE OR REPLACE VIEW gold_religion_census.measure_export AS
SELECT 'religion_census'::TEXT AS source_dataset,
       measure.measure_id AS source_measure_code,
       measure.measure_label AS display_name,
       measure.unit,
       measure.basis,
       measure.parser_contract_version AS schema_version
FROM silver_religion_census.dim_measure AS measure;

COMMENT ON SCHEMA gold_religion_census IS
    'Policy-free publication views for the religious congregations and membership studies (1952-2020): congregations, members and adherents of each reporting group by county, state and nation, as each study published them.';

COMMENT ON VIEW gold_religion_census.observation_latest IS
    'The newest published figure of each served study, area, group and measure, as the study published it. No figure exists below county.';
