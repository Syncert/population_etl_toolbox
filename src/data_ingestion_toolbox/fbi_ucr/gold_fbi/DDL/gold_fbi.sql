-- Publication views over reconciled, published FBI UCR releases.
--
-- Applied by the bootstrap manifest in the `gold` phase and re-applied by the
-- `fbi_ucr_ingest` DAG's `ensure_fbi_schema` task. This file is the only
-- definition of these views.

-- ---------------------------------------------------------------------------
-- Gold publication views
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW gold_fbi.crime_observation AS
SELECT fact.observation_sk, fact.product_id, release.offense_code,
       release.offense_label, release.ucr_program, fact.release_key,
       release.refresh_date, release.max_data_month, fact.measure_id,
       measure.measure_form, measure.counted_entity_basis, measure.unit,
       measure.reported_status, fact.subject_type, fact.subject_code,
       fact.subject_label, fact.source_geo_level, fact.period,
       fact.period_start, fact.period_end, fact.geo_id, fact.geo_sk,
       fact.geography_status,
       CASE fact.subject_type
           WHEN 'national' THEN 'provider-published national total'
           WHEN 'state' THEN 'provider-published state total'
           ELSE 'agency-reported for one law-enforcement agency'
       END AS geography_basis,
       fact.value_source, fact.value, fact.value_status,
       fact.population_denominator,
       coverage.population, coverage.participated_population,
       coverage.coverage_percent, coverage.coverage_basis,
       coverage.participation_status, release.counted_entity_note,
       release.methodology_url, release.documentation_url,
       fact.source_record_id, fact.capture_id
FROM silver_fbi.fact_crime_observation AS fact
JOIN silver_fbi.dim_ucr_dataset_release AS release
  ON release.product_id = fact.product_id
 AND release.release_key = fact.release_key
JOIN silver_fbi.dim_offense_measure AS measure
  ON measure.product_id = fact.product_id
 AND measure.measure_id = fact.measure_id
JOIN silver_fbi.fact_reporting_participation AS coverage
  ON coverage.product_id = fact.product_id
 AND coverage.release_key = fact.release_key
 AND coverage.subject_type = fact.subject_type
 AND coverage.subject_code = fact.subject_code
 AND coverage.period = fact.period
WHERE release.status = 'published'
  AND fact.geography_status NOT IN ('ambiguous', 'unsupported');

CREATE OR REPLACE VIEW gold_fbi.reporting_coverage AS
SELECT coverage.participation_sk, coverage.product_id, coverage.release_key,
       coverage.ucr_program, coverage.subject_type, coverage.subject_code,
       coverage.subject_label, coverage.source_geo_level, coverage.period,
       coverage.period_start, coverage.period_end, coverage.geo_id,
       coverage.geo_sk, coverage.geography_status, coverage.population,
       coverage.participated_population, coverage.coverage_percent,
       coverage.coverage_basis, coverage.participation_status,
       release.refresh_date, release.methodology_url, coverage.capture_id
FROM silver_fbi.fact_reporting_participation AS coverage
JOIN silver_fbi.dim_ucr_dataset_release AS release
  ON release.product_id = coverage.product_id
 AND release.release_key = coverage.release_key
WHERE release.status = 'published';

CREATE OR REPLACE VIEW gold_fbi.agency_geography AS
SELECT relationship.relationship_sk, relationship.ori, agency.state_code,
       version.agency_name, version.agency_type, version.county_labels,
       relationship.relationship_type, relationship.source_label,
       relationship.geo_id, relationship.geo_sk,
       relationship.resolution_method, relationship.resolution_status,
       relationship.confidence_class, relationship.reason_code,
       relationship.effective_start, relationship.effective_end,
       relationship.geography_vintage, relationship.evidence_source,
       relationship.evidence_capture_id, relationship.release_key,
       agency.geo_sk AS agency_geo_sk
FROM silver_fbi.agency_geography_relationship AS relationship
JOIN silver_fbi.dim_agency AS agency USING (ori)
JOIN silver_fbi.dim_agency_version AS version
  ON version.ori = relationship.ori
 AND version.release_key = relationship.release_key
JOIN silver_fbi.dim_ucr_dataset_release AS release
  ON release.product_id = relationship.product_id
 AND release.release_key = relationship.release_key
WHERE release.status = 'published';

-- A county or place filter selects agency observations; it never sums them
-- into an area total. The agency observation identity is carried through so a
-- multi-county agency deduplicates by observation rather than multiplying.
CREATE OR REPLACE VIEW gold_fbi.agency_observation_area_filter AS
SELECT observation.observation_sk, observation.product_id,
       observation.release_key, observation.measure_id,
       observation.measure_form, observation.counted_entity_basis,
       observation.unit, observation.subject_code AS ori,
       observation.subject_label AS agency_name, observation.period,
       observation.period_start, observation.period_end, observation.value,
       observation.value_status, observation.participation_status,
       observation.coverage_percent,
       relationship.relationship_type AS filter_geography_type,
       relationship.geo_id AS filter_geo_id,
       relationship.geo_sk AS filter_geo_sk,
       relationship.source_label AS filter_source_label,
       relationship.confidence_class AS filter_confidence_class,
       CASE relationship.relationship_type
           WHEN 'county' THEN
               'agency-reported for agencies associated with this county'
           WHEN 'place' THEN
               'agency-reported for agencies mapped to this place'
           ELSE 'agency-reported for agencies associated with this state'
       END AS result_label,
       'agency' AS observation_grain
FROM gold_fbi.crime_observation AS observation
JOIN silver_fbi.agency_geography_relationship AS relationship
  ON relationship.ori = observation.subject_code
 AND relationship.product_id = observation.product_id
 -- The relationship is effective-dated, so a filter follows the observation's
 -- period rather than the release it was last confirmed in.
 AND observation.period_start >= relationship.effective_start
 AND observation.period_end <= relationship.effective_end
WHERE observation.subject_type = 'agency'
  AND relationship.resolution_status = 'resolved';

-- Derived county roll-up over agency-reported absolute totals.
--
-- This is the one declared-derived aggregate in this schema, the exception
-- the county-crime roll-up plan carved out of the never-sum rule that
-- `agency_observation_area_filter` keeps for provider-faithful products:
--
-- * Only absolute offense/clearance totals are summed; rates, percentages,
--   and trends are never aggregated, and no rate is derived here.
-- * An agency resolved to more than one county contributes its whole
--   published count to each of its counties, because the provider publishes
--   no allocation between them and a split would be an invented number.
--   Every row therefore says whether such an agency contributed, and county
--   values are not additive to state totals.
-- * Only `reported` values enter the sum. An agency month the provider did
--   not publish stays visible through the mapped-versus-reporting coverage
--   columns and is never read as zero; a county period with no reporting
--   agency publishes no row at all.
-- * Computed once per publication, not per read. Computed on read it summed
--   every agency month in the country before a county or product filter
--   could apply: the Parquet export's read of it ran 2 h 50 min on the
--   warehouse without finishing (2026-12-13), and every API read paid the
--   same national sum. `refresh_county_rollup(product)` recomputes one
--   product inside the transaction that publishes it, called by
--   `refresh_county_agency_rate`, so every publish path and the one-time
--   fill after a deploy refresh both; readers see the previous rows until
--   it commits.
CREATE TABLE IF NOT EXISTS gold_fbi.county_rollup_month (
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    measure_id TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    geo_sk BIGINT,
    county_name TEXT,
    state_fips TEXT,
    county_fips TEXT,
    period TEXT NOT NULL,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    value NUMERIC NOT NULL,
    contributing_oris TEXT[] NOT NULL,
    reporting_agency_count BIGINT NOT NULL,
    mapped_agency_count BIGINT NOT NULL,
    includes_multi_county_agency BOOLEAN,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, release_key, measure_id, geo_id, period)
);

-- One county (a county card) and one state's counties, as the API filters.
CREATE INDEX IF NOT EXISTS fbi_county_rollup_geo_idx
    ON gold_fbi.county_rollup_month (
        geo_id, product_id, measure_id, period_start DESC
    );
CREATE INDEX IF NOT EXISTS fbi_county_rollup_state_idx
    ON gold_fbi.county_rollup_month (
        state_fips, product_id, measure_id, period_start DESC
    );

-- The roll-up rows of one product, computed from its published agency months.
--
-- Staged through indexed, analysed temp tables rather than one SQL statement.
-- The single-statement form looked up each contribution's sibling counties
-- and each county-month's mapped agencies with a per-row scan of the
-- materialised link set (225,702 links for return_a_property_crime, planned
-- as 1,129): about 1.5 trillion row checks, and the first fill ran over 7 h
-- on one product without finishing (2026-12-13). Each figure is now one
-- grouped pass:
-- * An observation's sibling counties are exactly the links its own join
--   matched (same product, ORI, and covering window), so the multi-county
--   flag is the count of distinct counties per ORI and period over the
--   contributions, computed once per ORI-period.
-- * The mapped agencies of a county period are the links covering that
--   period, counted by one grouped join over the distinct county periods.
-- The output is the same row for row.
CREATE OR REPLACE FUNCTION gold_fbi.county_rollup_rows(p_product_id TEXT)
RETURNS TABLE (
    product_id TEXT, release_key TEXT, measure_id TEXT, geo_id TEXT,
    geo_sk BIGINT, county_name TEXT, state_fips TEXT, county_fips TEXT,
    period TEXT, period_start DATE, period_end DATE, value NUMERIC,
    contributing_oris TEXT[], reporting_agency_count BIGINT,
    mapped_agency_count BIGINT, includes_multi_county_agency BOOLEAN
)
LANGUAGE plpgsql VOLATILE AS $rollup$
BEGIN
    DROP TABLE IF EXISTS pg_temp.county_rollup_link;
    CREATE TEMP TABLE county_rollup_link ON COMMIT DROP AS
    SELECT relationship.ori, relationship.geo_id, relationship.geo_sk,
           relationship.effective_start, relationship.effective_end
    FROM silver_fbi.agency_geography_relationship AS relationship
    WHERE relationship.product_id = p_product_id
      AND relationship.relationship_type = 'county'
      AND relationship.resolution_status = 'resolved';
    CREATE INDEX ON pg_temp.county_rollup_link (ori, effective_start);
    CREATE INDEX ON pg_temp.county_rollup_link (geo_id, effective_start);
    ANALYZE pg_temp.county_rollup_link;

    DROP TABLE IF EXISTS pg_temp.county_rollup_contribution;
    CREATE TEMP TABLE county_rollup_contribution ON COMMIT DROP AS
    SELECT DISTINCT observation.release_key, observation.measure_id,
           link.geo_id, link.geo_sk, observation.period,
           observation.period_start, observation.period_end,
           observation.subject_code AS ori, observation.value,
           observation.value_status
    FROM gold_fbi.crime_observation AS observation
    JOIN pg_temp.county_rollup_link AS link
      ON link.ori = observation.subject_code
     -- The relationship is effective-dated, so a contribution follows the
     -- observation's period rather than the release it was confirmed in.
     AND observation.period_start >= link.effective_start
     AND observation.period_end <= link.effective_end
    WHERE observation.product_id = p_product_id
      AND observation.subject_type = 'agency'
      AND observation.measure_form = 'absolute_total'
      AND observation.counted_entity_basis IN ('offense', 'clearance');
    ANALYZE pg_temp.county_rollup_contribution;

    -- One flag per ORI and period: the distinct counties its covering links
    -- resolve to, which are the counties its contributions were joined to.
    DROP TABLE IF EXISTS pg_temp.county_rollup_multi;
    CREATE TEMP TABLE county_rollup_multi ON COMMIT DROP AS
    SELECT sibling.ori, sibling.period_start, sibling.period_end,
           COUNT(DISTINCT sibling.geo_id) > 1 AS is_multi_county
    FROM pg_temp.county_rollup_contribution AS sibling
    GROUP BY sibling.ori, sibling.period_start, sibling.period_end;
    CREATE INDEX ON pg_temp.county_rollup_multi (ori, period_start, period_end);
    ANALYZE pg_temp.county_rollup_multi;

    DROP TABLE IF EXISTS pg_temp.county_rollup_summed;
    CREATE TEMP TABLE county_rollup_summed ON COMMIT DROP AS
    SELECT contribution.release_key, contribution.measure_id,
           contribution.geo_id, contribution.geo_sk, contribution.period,
           contribution.period_start, contribution.period_end,
           SUM(contribution.value)
               FILTER (WHERE contribution.value_status = 'reported') AS value,
           ARRAY_AGG(DISTINCT contribution.ori ORDER BY contribution.ori)
               FILTER (WHERE contribution.value_status = 'reported')
               AS contributing_oris,
           COUNT(DISTINCT contribution.ori)
               FILTER (WHERE contribution.value_status = 'reported')
               AS reporting_agency_count,
           BOOL_OR(multi.is_multi_county)
               FILTER (WHERE contribution.value_status = 'reported')
               AS includes_multi_county_agency
    FROM pg_temp.county_rollup_contribution AS contribution
    JOIN pg_temp.county_rollup_multi AS multi
      ON multi.ori = contribution.ori
     AND multi.period_start = contribution.period_start
     AND multi.period_end = contribution.period_end
    GROUP BY contribution.release_key, contribution.measure_id,
             contribution.geo_id, contribution.geo_sk, contribution.period,
             contribution.period_start, contribution.period_end
    -- A county period where no mapped agency reported publishes no row:
    -- an empty sum is never presented as a zero observation.
    HAVING COUNT(*) FILTER (WHERE contribution.value_status = 'reported') > 0;
    ANALYZE pg_temp.county_rollup_summed;

    -- Mapped agencies per distinct county period, in one grouped join.
    DROP TABLE IF EXISTS pg_temp.county_rollup_mapped;
    CREATE TEMP TABLE county_rollup_mapped ON COMMIT DROP AS
    SELECT summed.geo_id, summed.period_start, summed.period_end,
           COUNT(DISTINCT county_link.ori) AS mapped_agency_count
    FROM (
        SELECT DISTINCT served_period.geo_id, served_period.period_start,
               served_period.period_end
        FROM pg_temp.county_rollup_summed AS served_period
    ) AS summed
    JOIN pg_temp.county_rollup_link AS county_link
      ON county_link.geo_id = summed.geo_id
     AND summed.period_start >= county_link.effective_start
     AND summed.period_end <= county_link.effective_end
    GROUP BY summed.geo_id, summed.period_start, summed.period_end;
    CREATE INDEX ON pg_temp.county_rollup_mapped (geo_id, period_start, period_end);
    ANALYZE pg_temp.county_rollup_mapped;

    RETURN QUERY
    SELECT p_product_id, summed.release_key, summed.measure_id,
           summed.geo_id, summed.geo_sk, county.county_name, county.state_fips,
           county.county_fips, summed.period, summed.period_start,
           summed.period_end, summed.value, summed.contributing_oris,
           summed.reporting_agency_count, mapped.mapped_agency_count,
           summed.includes_multi_county_agency
    FROM pg_temp.county_rollup_summed AS summed
    JOIN silver_ref.dim_geo_current AS county
      ON county.geo_id = summed.geo_id
    JOIN pg_temp.county_rollup_mapped AS mapped
      ON mapped.geo_id = summed.geo_id
     AND mapped.period_start = summed.period_start
     AND mapped.period_end = summed.period_end;
END
$rollup$;

-- Replace one product's stored roll-up rows; returns how many it now has.
-- Computed into staging and compared, so only rows that changed are
-- rewritten (the churn rule): a new release leaves earlier releases' rows as
-- they are.
CREATE OR REPLACE FUNCTION gold_fbi.refresh_county_rollup(p_product_id TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $refresh$
DECLARE
    refreshed BIGINT;
BEGIN
    DROP TABLE IF EXISTS pg_temp.county_rollup_candidate;
    CREATE TEMP TABLE county_rollup_candidate ON COMMIT DROP AS
    SELECT * FROM gold_fbi.county_rollup_rows(p_product_id);
    GET DIAGNOSTICS refreshed = ROW_COUNT;
    ANALYZE pg_temp.county_rollup_candidate;

    DELETE FROM gold_fbi.county_rollup_month AS served
     WHERE served.product_id = p_product_id
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.county_rollup_candidate AS staged
            WHERE staged.product_id = served.product_id AND staged.release_key = served.release_key AND staged.measure_id = served.measure_id AND staged.geo_id = served.geo_id AND staged.period = served.period
              AND (staged.geo_sk, staged.county_name, staged.state_fips, staged.county_fips, staged.period_start, staged.period_end, staged.value, staged.contributing_oris, staged.reporting_agency_count, staged.mapped_agency_count, staged.includes_multi_county_agency)
                  IS NOT DISTINCT FROM (served.geo_sk, served.county_name, served.state_fips, served.county_fips, served.period_start, served.period_end, served.value, served.contributing_oris, served.reporting_agency_count, served.mapped_agency_count, served.includes_multi_county_agency)
       );
    INSERT INTO gold_fbi.county_rollup_month (
        product_id, release_key, measure_id, geo_id, geo_sk, county_name, state_fips, county_fips, period, period_start, period_end, value, contributing_oris, reporting_agency_count, mapped_agency_count, includes_multi_county_agency
    )
    SELECT staged.product_id, staged.release_key, staged.measure_id, staged.geo_id, staged.geo_sk, staged.county_name, staged.state_fips, staged.county_fips, staged.period, staged.period_start, staged.period_end, staged.value, staged.contributing_oris, staged.reporting_agency_count, staged.mapped_agency_count, staged.includes_multi_county_agency
      FROM pg_temp.county_rollup_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.county_rollup_month AS served
            WHERE served.product_id = staged.product_id AND served.release_key = staged.release_key AND served.measure_id = staged.measure_id AND served.geo_id = staged.geo_id AND served.period = staged.period
       );
    RETURN refreshed;
END
$refresh$;

CREATE OR REPLACE VIEW gold_fbi.county_rollup AS
SELECT served.product_id, served.release_key, release.refresh_date,
       release.max_data_month, release.ucr_program, measure.offense_code,
       measure.offense_label, served.measure_id, measure.measure_form,
       measure.counted_entity_basis, measure.unit, served.geo_id,
       served.geo_sk, served.county_name, served.state_fips,
       served.county_fips, served.period, served.period_start,
       served.period_end, served.value, served.contributing_oris,
       served.reporting_agency_count, served.mapped_agency_count,
       served.includes_multi_county_agency,
       TRUE AS derived,
       'sum_of_agency_reported_totals'::TEXT AS derivation_method,
       'derived county roll-up of agency-reported totals'::TEXT
           AS result_label,
       ('Each mapped agency''s whole published count is summed; an agency '
        || 'serving more than one county is counted in full in each of its '
        || 'counties, so county values are not additive to state totals. '
        || 'Agency months the provider did not publish are excluded, never '
        || 'zero.')::TEXT AS methodology_note,
       release.counted_entity_note, release.methodology_url,
       release.documentation_url
FROM gold_fbi.county_rollup_month AS served
JOIN silver_fbi.dim_offense_measure AS measure
  ON measure.product_id = served.product_id
 AND measure.measure_id = served.measure_id
JOIN silver_fbi.dim_ucr_dataset_release AS release
  ON release.product_id = served.product_id
 AND release.release_key = served.release_key
-- Rows are only computed from published releases; a release withdrawn
-- afterwards stops being served at once.
WHERE release.status = 'published';

-- The roll-up at each product's most recent published release, mirroring
-- `latest_release_observation` so serving reads one release by default.
CREATE OR REPLACE VIEW gold_fbi.latest_county_rollup AS
SELECT rollup.*
FROM gold_fbi.county_rollup AS rollup
JOIN (
    SELECT product_id, MAX(refresh_date) AS refresh_date
    FROM silver_fbi.dim_ucr_dataset_release
    WHERE status = 'published'
    GROUP BY product_id
) AS latest
  ON latest.product_id = rollup.product_id
 AND latest.refresh_date = rollup.refresh_date;

-- A county crime rate computed the way the FBI computes a state rate
-- (ADR-0012). For a county and a month, the reported offenses of the
-- agencies linked to that county alone are divided by those same agencies'
-- FBI-published populations, times 100,000:
--
-- * Numerator and denominator are both FBI figures from one release and one
--   month; no Census population enters the rate or its coverage (ADR-0009
--   rule 2 holds unchanged).
-- * An agency resolved to more than one county that month is left out of
--   both sides, because the FBI publishes one count and one population for
--   its whole jurisdiction and any split would be invented. It is listed.
-- * An agency whose population the FBI did not publish is left out of both
--   sides too, and listed, so no offense is counted without its population.
-- * Coverage is published on every row: the covered population (reporting
--   agencies) over the linked population (every single-county agency with a
--   published population, reporting or not). A county-month with no
--   reporting agency, only multi-county reporters, or coverage under the 50 %
--   floor carries no rate and says why; it is never a zero.
-- * An agency the directory links to the county alone whose reports were
--   never loaded has no population here, so it would drop out of both sides
--   and make coverage look complete. Such a month is refused
--   (`agencies_not_loaded`) and the agencies are listed.
-- * Monthly only, like the agency reports it divides; never rolled up.
-- The rate is computed once per publication, not per read. Computed on read
-- it aggregated every agency-month in the country before a county filter
-- could apply (the summed CTE is read twice, so it is materialized), and
-- with every Return A agency loaded a single county card took over two
-- minutes. `refresh_county_agency_rate(product)` recomputes one product
-- inside the transaction that publishes it; readers see the previous rows
-- until it commits.
CREATE TABLE IF NOT EXISTS gold_fbi.county_agency_rate_month (
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    measure_id TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    state_fips TEXT,
    county_fips TEXT,
    county_name TEXT,
    period TEXT NOT NULL,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    rate NUMERIC,
    unavailable_reason TEXT,
    offenses NUMERIC,
    covered_population NUMERIC,
    linked_population NUMERIC,
    coverage_share NUMERIC,
    contributing_oris TEXT[] NOT NULL,
    excluded_multi_county_oris TEXT[] NOT NULL,
    non_reporting_oris TEXT[] NOT NULL,
    unknown_population_oris TEXT[] NOT NULL,
    not_loaded_oris TEXT[] NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, release_key, measure_id, geo_id, period),
    CHECK ((rate IS NULL) = (unavailable_reason IS NOT NULL))
);

-- One county (a county card) and one state's counties (a state map). Each
-- leads with the geography, so a read naming only the county is served too;
-- the API also names the product and measure.
CREATE INDEX IF NOT EXISTS fbi_county_agency_rate_geo_idx
    ON gold_fbi.county_agency_rate_month (
        geo_id, product_id, measure_id, period_start DESC
    );
CREATE INDEX IF NOT EXISTS fbi_county_agency_rate_state_idx
    ON gold_fbi.county_agency_rate_month (
        state_fips, product_id, measure_id, period_start DESC
    );

-- The rate rows of one product, computed from its published agency months.
CREATE OR REPLACE FUNCTION gold_fbi.county_agency_rate_rows(p_product_id TEXT)
RETURNS TABLE (
    product_id TEXT, release_key TEXT, measure_id TEXT, geo_id TEXT,
    state_fips TEXT, county_fips TEXT, county_name TEXT, period TEXT,
    period_start DATE, period_end DATE, rate NUMERIC,
    unavailable_reason TEXT, offenses NUMERIC, covered_population NUMERIC,
    linked_population NUMERIC, coverage_share NUMERIC,
    contributing_oris TEXT[], excluded_multi_county_oris TEXT[],
    non_reporting_oris TEXT[], unknown_population_oris TEXT[],
    not_loaded_oris TEXT[]
)
LANGUAGE sql STABLE AS $rate$
    WITH agency_month AS (
        SELECT DISTINCT observation.product_id, observation.release_key,
               observation.measure_id, link.geo_id, observation.period,
               observation.period_start, observation.period_end,
               observation.subject_code AS ori, observation.value,
               observation.value_status, observation.population,
               (SELECT COUNT(DISTINCT sibling.geo_id) > 1
                FROM silver_fbi.agency_geography_relationship AS sibling
                WHERE sibling.relationship_type = 'county'
                  AND sibling.resolution_status = 'resolved'
                  AND sibling.product_id = observation.product_id
                  AND sibling.ori = observation.subject_code
                  AND observation.period_start >= sibling.effective_start
                  AND observation.period_end <= sibling.effective_end
               ) AS is_multi_county
        FROM gold_fbi.crime_observation AS observation
        JOIN silver_fbi.agency_geography_relationship AS link
          ON link.product_id = observation.product_id
         AND link.ori = observation.subject_code
         AND link.relationship_type = 'county'
         AND link.resolution_status = 'resolved'
         -- Effective-dated, so a county follows the observation's own month.
         AND observation.period_start >= link.effective_start
         AND observation.period_end <= link.effective_end
        WHERE observation.product_id = p_product_id
          AND observation.subject_type = 'agency'
          AND observation.measure_form = 'absolute_total'
          AND observation.counted_entity_basis = 'offense'
    ), classified AS (
        SELECT agency_month.*,
               NOT agency_month.is_multi_county AS is_single_county,
               agency_month.value_status = 'reported' AS is_reported,
               agency_month.population IS NOT NULL AS has_population
        FROM agency_month
    ), summed AS (
        SELECT classified.product_id, classified.release_key,
               classified.measure_id, classified.geo_id, classified.period,
               classified.period_start, classified.period_end,
               SUM(classified.value) FILTER (
                   WHERE classified.is_single_county AND classified.is_reported
                     AND classified.has_population
               ) AS offenses,
               SUM(classified.population) FILTER (
                   WHERE classified.is_single_county AND classified.is_reported
                     AND classified.has_population
               ) AS covered_population,
               SUM(classified.population) FILTER (
                   WHERE classified.is_single_county AND classified.has_population
               ) AS linked_population,
               ARRAY_AGG(DISTINCT classified.ori ORDER BY classified.ori) FILTER (
                   WHERE classified.is_single_county AND classified.is_reported
                     AND classified.has_population
               ) AS contributing_oris,
               ARRAY_AGG(DISTINCT classified.ori ORDER BY classified.ori) FILTER (
                   WHERE classified.is_multi_county
               ) AS excluded_multi_county_oris,
               ARRAY_AGG(DISTINCT classified.ori ORDER BY classified.ori) FILTER (
                   WHERE classified.is_single_county AND NOT classified.is_reported
               ) AS non_reporting_oris,
               ARRAY_AGG(DISTINCT classified.ori ORDER BY classified.ori) FILTER (
                   WHERE classified.is_single_county AND classified.is_reported
                     AND NOT classified.has_population
               ) AS unknown_population_oris,
               COUNT(*) FILTER (WHERE classified.is_reported) AS reporting_rows,
               COUNT(*) FILTER (
                   WHERE classified.is_single_county AND classified.is_reported
               ) AS single_county_reporting_rows
        FROM classified
        GROUP BY classified.product_id, classified.release_key,
                 classified.measure_id, classified.geo_id, classified.period,
                 classified.period_start, classified.period_end
    ), not_loaded AS (
        -- Agencies the directory links to this county alone for the month whose
        -- reports for it were never loaded. Their population is unknown, so the
        -- linked population cannot be judged without them and the month is
        -- refused rather than read on the loaded agencies alone.
        SELECT summed.product_id, summed.release_key, summed.measure_id,
               summed.geo_id, summed.period,
               ARRAY_AGG(DISTINCT link.ori ORDER BY link.ori) AS oris
        FROM summed
        JOIN silver_fbi.agency_geography_relationship AS link
          ON link.product_id = summed.product_id
         AND link.geo_id = summed.geo_id
         AND link.relationship_type = 'county'
         AND link.resolution_status = 'resolved'
         AND summed.period_start >= link.effective_start
         AND summed.period_end <= link.effective_end
        WHERE NOT EXISTS (
                  SELECT 1
                  FROM silver_fbi.fact_crime_observation AS loaded
                  WHERE loaded.product_id = summed.product_id
                    AND loaded.measure_id = summed.measure_id
                    AND loaded.subject_type = 'agency'
                    AND loaded.subject_code = link.ori
                    AND loaded.period = summed.period
                    AND loaded.release_key = summed.release_key
              )
          AND (SELECT COUNT(DISTINCT sibling.geo_id)
               FROM silver_fbi.agency_geography_relationship AS sibling
               WHERE sibling.relationship_type = 'county'
                 AND sibling.resolution_status = 'resolved'
                 AND sibling.product_id = link.product_id
                 AND sibling.ori = link.ori
                 AND summed.period_start >= sibling.effective_start
                 AND summed.period_end <= sibling.effective_end) = 1
        GROUP BY summed.product_id, summed.release_key, summed.measure_id,
                 summed.geo_id, summed.period
    ), assessed AS (
        SELECT summed.*, not_loaded.oris AS not_loaded_oris,
               CASE WHEN summed.linked_population > 0
                     AND not_loaded.oris IS NULL
                    THEN summed.covered_population / summed.linked_population
               END AS coverage_share,
               CASE
                   WHEN not_loaded.oris IS NOT NULL THEN 'agencies_not_loaded'
                   WHEN summed.reporting_rows = 0 THEN 'no_reporting_agency'
                   WHEN summed.single_county_reporting_rows = 0
                       THEN 'only_multi_county_agencies'
                   WHEN summed.covered_population IS NULL
                     OR summed.linked_population IS NULL
                     OR summed.linked_population = 0
                     OR summed.covered_population = 0
                     OR summed.covered_population < 0.5 * summed.linked_population
                       THEN 'coverage_below_floor'
               END AS unavailable_reason
        FROM summed
        LEFT JOIN not_loaded
          ON not_loaded.product_id = summed.product_id
         AND not_loaded.release_key = summed.release_key
         AND not_loaded.measure_id = summed.measure_id
         AND not_loaded.geo_id = summed.geo_id
         AND not_loaded.period = summed.period
    )
    SELECT assessed.product_id, assessed.release_key, assessed.measure_id,
           assessed.geo_id, county.state_fips, county.county_fips,
           attribute.name, assessed.period, assessed.period_start,
           assessed.period_end,
           CASE WHEN assessed.unavailable_reason IS NULL
                THEN assessed.offenses * 100000 / assessed.covered_population
           END,
           assessed.unavailable_reason, assessed.offenses,
           assessed.covered_population, assessed.linked_population,
           assessed.coverage_share,
           COALESCE(assessed.contributing_oris, ARRAY[]::TEXT[]),
           COALESCE(assessed.excluded_multi_county_oris, ARRAY[]::TEXT[]),
           COALESCE(assessed.non_reporting_oris, ARRAY[]::TEXT[]),
           COALESCE(assessed.unknown_population_oris, ARRAY[]::TEXT[]),
           COALESCE(assessed.not_loaded_oris, ARRAY[]::TEXT[])
    FROM assessed
    JOIN silver_ref.dim_geo_entity AS county
      ON county.geo_id = assessed.geo_id
    LEFT JOIN LATERAL (
        SELECT version.name
        FROM silver_ref.dim_geo_entity_version AS version
        WHERE version.geo_sk = county.geo_sk
        ORDER BY version.geography_vintage DESC, version.ingested_at DESC
        LIMIT 1
    ) AS attribute ON TRUE
$rate$;

-- Replace one product's served rate rows; returns how many it now has.
-- How many facts each product's newest published release holds per subject
-- type and month: what the admin Source Map's coverage reads. Counted from
-- `latest_release_fact` once per publication, not per read: with every
-- Return A agency loaded (11 years x 26k agencies) grouping the facts on
-- read took 45 s against a 20 s ceiling. A few thousand rows in all.
CREATE TABLE IF NOT EXISTS gold_fbi.release_fact_count (
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    period_start DATE NOT NULL,
    row_count BIGINT NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, release_key, subject_type, period_start)
);

CREATE OR REPLACE FUNCTION gold_fbi.refresh_release_fact_count(p_product_id TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $count$
DECLARE
    refreshed BIGINT;
BEGIN
    -- Counted into staging and compared, so a count that did not change is
    -- not rewritten (refresh-churn audit, 2026-11-06).
    DROP TABLE IF EXISTS pg_temp.release_fact_count_candidate;
    CREATE TEMP TABLE release_fact_count_candidate ON COMMIT DROP AS
    SELECT fact.product_id, fact.release_key, fact.subject_type,
           fact.period_start, COUNT(*) AS row_count
      FROM gold_fbi.latest_release_fact AS fact
     WHERE fact.product_id = p_product_id
       AND fact.period_start IS NOT NULL
     GROUP BY 1, 2, 3, 4;
    GET DIAGNOSTICS refreshed = ROW_COUNT;

    DELETE FROM gold_fbi.release_fact_count AS counted
     WHERE counted.product_id = p_product_id
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.release_fact_count_candidate AS staged
            WHERE staged.release_key = counted.release_key
              AND staged.subject_type = counted.subject_type
              AND staged.period_start = counted.period_start
              AND staged.row_count = counted.row_count
       );
    INSERT INTO gold_fbi.release_fact_count (
        product_id, release_key, subject_type, period_start, row_count
    )
    SELECT staged.product_id, staged.release_key, staged.subject_type,
           staged.period_start, staged.row_count
      FROM pg_temp.release_fact_count_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.release_fact_count AS counted
            WHERE counted.product_id = staged.product_id
              AND counted.release_key = staged.release_key
              AND counted.subject_type = staged.subject_type
              AND counted.period_start = staged.period_start
       );
    RETURN refreshed;
END
$count$;

-- Months an agency reported far fewer offenses than usual (ADR-0012
-- amendment, 2026-12-28). The FBI's file can mark a month as a normal return
-- that holds almost nothing: Anne Arundel County PD's property counts for
-- January to October 2022 are 3, 591, 6, 2, 0, 3, 3, 2, 3, 2, against about
-- 800 a month in 2023. Values and rates stay as published; a county month
-- whose rate leans on such months carries a flag instead.
--
-- An agency's usual month is the median of its reported months (violent plus
-- property offenses) in the other years within three of this one, its own
-- year left out so its bad months do not lower the bar. Fewer than six such
-- months (a new agency, one that never reported in the years around, the
-- ends of the loaded years with nothing near them) and the year is not
-- judged; its own median then stands in for the county's usual total. A month
-- is flagged at or below a tenth of a usual month of 20 or more. The tenth
-- and the 20 are a judgment call: the ratio has no clean break (12-28 run over
-- the 2015-2025 files, NEAR_EMPTY_MONTHS_PROPOSAL.md in the project files).
CREATE TABLE IF NOT EXISTS gold_fbi.return_a_agency_usual (
    release_key TEXT NOT NULL,
    ori TEXT NOT NULL,
    data_year INTEGER NOT NULL,
    usual_offenses NUMERIC NOT NULL,
    reference_months INTEGER NOT NULL,
    judged BOOLEAN NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (release_key, ori, data_year),
    CONSTRAINT return_a_agency_usual_judged_check
        CHECK (judged = (reference_months >= 6))
);

CREATE TABLE IF NOT EXISTS gold_fbi.return_a_low_report_month (
    release_key TEXT NOT NULL,
    ori TEXT NOT NULL,
    period TEXT NOT NULL,
    period_start DATE NOT NULL,
    reported_offenses NUMERIC NOT NULL,
    usual_offenses NUMERIC NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (release_key, ori, period),
    CONSTRAINT return_a_low_report_month_threshold_check
        CHECK (usual_offenses >= 20 AND reported_offenses <= 0.1 * usual_offenses)
);

-- The county refresh asks for a release's flagged months by period.
CREATE INDEX IF NOT EXISTS fbi_return_a_low_report_period_idx
    ON gold_fbi.return_a_low_report_month (release_key, period);

-- A county month is flagged when the flagged agencies' usual months add up
-- to a tenth or more of the usual months of all the agencies behind its rate.
CREATE TABLE IF NOT EXISTS gold_fbi.county_low_report_month (
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    period TEXT NOT NULL,
    low_report_oris TEXT[] NOT NULL,
    low_report_usual NUMERIC NOT NULL,
    county_usual NUMERIC NOT NULL,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, release_key, geo_id, period),
    CONSTRAINT county_low_report_month_threshold_check
        CHECK (county_usual > 0 AND low_report_usual >= 0.1 * county_usual
               AND cardinality(low_report_oris) > 0)
);

-- Recompute one Return A release's usual months and flagged agency months
-- from the facts already stored; run before its products' rates refresh.
CREATE OR REPLACE FUNCTION gold_fbi.refresh_return_a_low_reports(p_release_key TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $low$
BEGIN
    DROP TABLE IF EXISTS pg_temp.low_month_total;
    CREATE TEMP TABLE low_month_total ON COMMIT DROP AS
    SELECT fact.subject_code AS ori, fact.period, fact.period_start,
           EXTRACT(YEAR FROM fact.period_start)::INTEGER AS data_year,
           SUM(fact.value) AS offenses
      FROM silver_fbi.fact_crime_observation AS fact
     WHERE fact.release_key = p_release_key
       AND fact.product_id IN ('return_a_violent_crime', 'return_a_property_crime')
       -- Each Return A product has one offense, so this is its total.
       AND fact.measure_id LIKE '%:offense:absolute_total'
       AND fact.subject_type = 'agency'
       AND fact.value_status = 'reported'
     GROUP BY 1, 2, 3, 4;
    RETURN gold_fbi.judge_return_a_low_months(p_release_key);
END
$low$;

-- The rule itself, over pg_temp.low_month_total (ori, period, period_start,
-- data_year, offenses): one row per reported agency month. Kept apart so the
-- tests can judge the real months of the named agencies.
CREATE OR REPLACE FUNCTION gold_fbi.judge_return_a_low_months(p_release_key TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $judge$
DECLARE
    flagged BIGINT;
BEGIN
    CREATE INDEX ON pg_temp.low_month_total (ori, data_year);
    ANALYZE pg_temp.low_month_total;

    DROP TABLE IF EXISTS pg_temp.low_usual_candidate;
    CREATE TEMP TABLE low_usual_candidate ON COMMIT DROP AS
    WITH agency_year AS (
        SELECT ori, data_year,
               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY offenses) AS own_median
          FROM pg_temp.low_month_total
         GROUP BY 1, 2
    ), reference AS (
        SELECT agency_year.ori, agency_year.data_year,
               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY other.offenses) AS median,
               COUNT(*) AS months
          FROM agency_year
          JOIN pg_temp.low_month_total AS other
            ON other.ori = agency_year.ori
           AND other.data_year BETWEEN agency_year.data_year - 3
                                   AND agency_year.data_year + 3
           AND other.data_year <> agency_year.data_year
         GROUP BY 1, 2
    )
    SELECT p_release_key AS release_key, agency_year.ori, agency_year.data_year,
           (CASE WHEN COALESCE(reference.months, 0) >= 6 THEN reference.median
                 ELSE agency_year.own_median END)::NUMERIC AS usual_offenses,
           COALESCE(reference.months, 0)::INTEGER AS reference_months,
           COALESCE(reference.months, 0) >= 6 AS judged
      FROM agency_year
      LEFT JOIN reference USING (ori, data_year);

    -- Compared, so unchanged rows keep their stamps (the churn rule).
    DELETE FROM gold_fbi.return_a_agency_usual AS kept
     WHERE kept.release_key = p_release_key
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.low_usual_candidate AS staged
            WHERE staged.ori = kept.ori AND staged.data_year = kept.data_year
              AND (staged.usual_offenses, staged.reference_months, staged.judged)
                  IS NOT DISTINCT FROM (kept.usual_offenses, kept.reference_months, kept.judged)
       );
    INSERT INTO gold_fbi.return_a_agency_usual (
        release_key, ori, data_year, usual_offenses, reference_months, judged
    )
    SELECT staged.release_key, staged.ori, staged.data_year, staged.usual_offenses,
           staged.reference_months, staged.judged
      FROM pg_temp.low_usual_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.return_a_agency_usual AS kept
            WHERE kept.release_key = staged.release_key AND kept.ori = staged.ori
              AND kept.data_year = staged.data_year
       );

    DROP TABLE IF EXISTS pg_temp.low_month_candidate;
    CREATE TEMP TABLE low_month_candidate ON COMMIT DROP AS
    SELECT p_release_key AS release_key, month.ori, month.period, month.period_start,
           month.offenses AS reported_offenses, usual.usual_offenses
      FROM pg_temp.low_month_total AS month
      JOIN pg_temp.low_usual_candidate AS usual
        ON usual.ori = month.ori AND usual.data_year = month.data_year
     WHERE usual.judged
       AND usual.usual_offenses >= 20
       AND month.offenses <= 0.1 * usual.usual_offenses;
    GET DIAGNOSTICS flagged = ROW_COUNT;

    DELETE FROM gold_fbi.return_a_low_report_month AS kept
     WHERE kept.release_key = p_release_key
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.low_month_candidate AS staged
            WHERE staged.ori = kept.ori AND staged.period = kept.period
              AND (staged.reported_offenses, staged.usual_offenses)
                  IS NOT DISTINCT FROM (kept.reported_offenses, kept.usual_offenses)
       );
    INSERT INTO gold_fbi.return_a_low_report_month (
        release_key, ori, period, period_start, reported_offenses, usual_offenses
    )
    SELECT staged.release_key, staged.ori, staged.period, staged.period_start,
           staged.reported_offenses, staged.usual_offenses
      FROM pg_temp.low_month_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.return_a_low_report_month AS kept
            WHERE kept.release_key = staged.release_key AND kept.ori = staged.ori
              AND kept.period = staged.period
       );
    RETURN flagged;
END
$judge$;

-- One product's flagged county months, from its served rate rows (the total
-- measure's contributing agencies) and the release's usual and flagged
-- agency months. Called by refresh_county_agency_rate after the rate rows.
CREATE OR REPLACE FUNCTION gold_fbi.refresh_county_low_reports(p_product_id TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $county_low$
DECLARE
    flagged BIGINT;
BEGIN
    -- Only the Return A products: their agency months are what was judged.
    -- A summarized product's release key and contributors could otherwise
    -- match a Return A month by accident (PR 449 review).
    IF p_product_id NOT IN ('return_a_violent_crime', 'return_a_property_crime') THEN
        DELETE FROM gold_fbi.county_low_report_month WHERE product_id = p_product_id;
        RETURN 0;
    END IF;
    DROP TABLE IF EXISTS pg_temp.county_low_candidate;
    CREATE TEMP TABLE county_low_candidate ON COMMIT DROP AS
    WITH served AS (
        SELECT served.product_id, served.release_key, served.geo_id, served.period,
               EXTRACT(YEAR FROM served.period_start)::INTEGER AS data_year,
               served.contributing_oris
          FROM gold_fbi.county_agency_rate_month AS served
         WHERE served.product_id = p_product_id
           AND served.measure_id LIKE '%:offense:absolute_total'
           AND served.rate IS NOT NULL
           AND EXISTS (SELECT 1 FROM gold_fbi.return_a_low_report_month AS low
                        WHERE low.release_key = served.release_key
                          AND low.period = served.period)
    ), agencies AS (
        SELECT served.product_id, served.release_key, served.geo_id, served.period,
               agency.ori, usual.usual_offenses,
               (low.ori IS NOT NULL) AS low_month
          FROM served
          CROSS JOIN LATERAL UNNEST(served.contributing_oris) AS agency(ori)
          LEFT JOIN gold_fbi.return_a_agency_usual AS usual
            ON usual.release_key = served.release_key AND usual.ori = agency.ori
           AND usual.data_year = served.data_year
          LEFT JOIN gold_fbi.return_a_low_report_month AS low
            ON low.release_key = served.release_key AND low.ori = agency.ori
           AND low.period = served.period
    )
    SELECT product_id, release_key, geo_id, period,
           ARRAY_AGG(ori ORDER BY ori) FILTER (WHERE low_month) AS low_report_oris,
           COALESCE(SUM(usual_offenses) FILTER (WHERE low_month), 0) AS low_report_usual,
           COALESCE(SUM(usual_offenses), 0) AS county_usual
      FROM agencies
     GROUP BY 1, 2, 3, 4
    HAVING BOOL_OR(low_month)
       AND COALESCE(SUM(usual_offenses) FILTER (WHERE low_month), 0)
           >= 0.1 * COALESCE(SUM(usual_offenses), 0)
       AND COALESCE(SUM(usual_offenses), 0) > 0;
    GET DIAGNOSTICS flagged = ROW_COUNT;

    DELETE FROM gold_fbi.county_low_report_month AS kept
     WHERE kept.product_id = p_product_id
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.county_low_candidate AS staged
            WHERE staged.release_key = kept.release_key AND staged.geo_id = kept.geo_id
              AND staged.period = kept.period
              AND (staged.low_report_oris, staged.low_report_usual, staged.county_usual)
                  IS NOT DISTINCT FROM (kept.low_report_oris, kept.low_report_usual, kept.county_usual)
       );
    INSERT INTO gold_fbi.county_low_report_month (
        product_id, release_key, geo_id, period, low_report_oris, low_report_usual,
        county_usual
    )
    SELECT staged.product_id, staged.release_key, staged.geo_id, staged.period,
           staged.low_report_oris, staged.low_report_usual, staged.county_usual
      FROM pg_temp.county_low_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.county_low_report_month AS kept
            WHERE kept.product_id = staged.product_id
              AND kept.release_key = staged.release_key
              AND kept.geo_id = staged.geo_id AND kept.period = staged.period
       );
    RETURN flagged;
END
$county_low$;

-- When each product's precomputed reads (rate rows, fact counts, county
-- roll-up) were last recomputed. Those tables keep unchanged rows as they are
-- (the churn rule), so their own stamps say when a row last changed, not
-- when the refresh last ran: a republication that changes nothing leaves
-- every stamp older than the publication. One row per product, stamped by
-- every refresh, is what DQ-FBI-014 compares with the newest publication.
CREATE TABLE IF NOT EXISTS gold_fbi.product_refresh (
    product_id TEXT PRIMARY KEY,
    refreshed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION gold_fbi.refresh_county_agency_rate(p_product_id TEXT)
RETURNS BIGINT
LANGUAGE plpgsql AS $refresh$
DECLARE
    refreshed BIGINT;
BEGIN
    -- Computed into staging and compared, so only rate rows that changed
    -- are rewritten: a new release used to rewrite every earlier release's
    -- rows too, 389,808 per Return A product (refresh-churn audit,
    -- 2026-11-06).
    DROP TABLE IF EXISTS pg_temp.county_agency_rate_candidate;
    CREATE TEMP TABLE county_agency_rate_candidate ON COMMIT DROP AS
    SELECT * FROM gold_fbi.county_agency_rate_rows(p_product_id);
    GET DIAGNOSTICS refreshed = ROW_COUNT;
    ANALYZE pg_temp.county_agency_rate_candidate;

    DELETE FROM gold_fbi.county_agency_rate_month AS served
     WHERE served.product_id = p_product_id
       AND NOT EXISTS (
           SELECT 1 FROM pg_temp.county_agency_rate_candidate AS staged
            WHERE staged.product_id = served.product_id AND staged.release_key = served.release_key AND staged.measure_id = served.measure_id AND staged.geo_id = served.geo_id AND staged.period = served.period
              AND (staged.product_id, staged.release_key, staged.measure_id, staged.geo_id, staged.state_fips, staged.county_fips, staged.county_name, staged.period, staged.period_start, staged.period_end, staged.rate, staged.unavailable_reason, staged.offenses, staged.covered_population, staged.linked_population, staged.coverage_share, staged.contributing_oris, staged.excluded_multi_county_oris, staged.non_reporting_oris, staged.unknown_population_oris, staged.not_loaded_oris)
                  IS NOT DISTINCT FROM (served.product_id, served.release_key, served.measure_id, served.geo_id, served.state_fips, served.county_fips, served.county_name, served.period, served.period_start, served.period_end, served.rate, served.unavailable_reason, served.offenses, served.covered_population, served.linked_population, served.coverage_share, served.contributing_oris, served.excluded_multi_county_oris, served.non_reporting_oris, served.unknown_population_oris, served.not_loaded_oris)
       );
    INSERT INTO gold_fbi.county_agency_rate_month (
        product_id, release_key, measure_id, geo_id, state_fips, county_fips, county_name, period, period_start, period_end, rate, unavailable_reason, offenses, covered_population, linked_population, coverage_share, contributing_oris, excluded_multi_county_oris, non_reporting_oris, unknown_population_oris, not_loaded_oris
    )
    SELECT staged.product_id, staged.release_key, staged.measure_id, staged.geo_id, staged.state_fips, staged.county_fips, staged.county_name, staged.period, staged.period_start, staged.period_end, staged.rate, staged.unavailable_reason, staged.offenses, staged.covered_population, staged.linked_population, staged.coverage_share, staged.contributing_oris, staged.excluded_multi_county_oris, staged.non_reporting_oris, staged.unknown_population_oris, staged.not_loaded_oris
      FROM pg_temp.county_agency_rate_candidate AS staged
     WHERE NOT EXISTS (
           SELECT 1 FROM gold_fbi.county_agency_rate_month AS served
            WHERE served.product_id = staged.product_id AND served.release_key = staged.release_key AND served.measure_id = staged.measure_id AND served.geo_id = staged.geo_id AND served.period = staged.period
       );
    -- The product's other precomputed reads, in the same transaction, so the
    -- publish paths and the one-time fill after a deploy refresh all of them.
    PERFORM gold_fbi.refresh_release_fact_count(p_product_id);
    PERFORM gold_fbi.refresh_county_rollup(p_product_id);
    PERFORM gold_fbi.refresh_county_low_reports(p_product_id);
    INSERT INTO gold_fbi.product_refresh AS marker (product_id, refreshed_at)
    VALUES (p_product_id, NOW())
    ON CONFLICT (product_id) DO UPDATE
       SET refreshed_at = EXCLUDED.refreshed_at;
    RETURN refreshed;
END
$refresh$;

-- The one-time fill after a deploy, one product per transaction: progress is
-- visible as each product commits, and a cancel loses only the product in
-- flight. Run it with `CALL gold_fbi.fill_county_rollups();` outside an
-- explicit transaction block (a COMMIT inside a procedure needs that).
CREATE OR REPLACE PROCEDURE gold_fbi.fill_county_rollups()
LANGUAGE plpgsql AS $fill$
DECLARE
    product RECORD;
    started TIMESTAMPTZ;
    filled BIGINT;
BEGIN
    -- The Return A releases' flagged agency months first: the rate refresh
    -- reads them (ADR-0012 amendment, 2026-12-28).
    FOR product IN
        SELECT DISTINCT published.release_key AS release_key
          FROM silver_fbi.dim_ucr_dataset_release AS published
         WHERE published.status = 'published'
           AND published.product_id IN ('return_a_violent_crime', 'return_a_property_crime')
    LOOP
        PERFORM gold_fbi.refresh_return_a_low_reports(product.release_key);
        COMMIT;
    END LOOP;
    FOR product IN
        SELECT DISTINCT published.product_id
          FROM silver_fbi.dim_ucr_dataset_release AS published
         WHERE published.status = 'published'
         ORDER BY published.product_id
    LOOP
        started := clock_timestamp();
        filled := gold_fbi.refresh_county_agency_rate(product.product_id);
        COMMIT;
        RAISE NOTICE '% committed: % rate rows, % roll-up rows, %',
            product.product_id, filled,
            (SELECT COUNT(*) FROM gold_fbi.county_rollup_month AS served
              WHERE served.product_id = product.product_id),
            clock_timestamp() - started;
    END LOOP;
END
$fill$;

CREATE OR REPLACE VIEW gold_fbi.county_agency_rate AS
SELECT served.product_id, served.release_key, release.refresh_date,
       release.max_data_month, release.ucr_program, measure.offense_code,
       measure.offense_label, served.measure_id, measure.measure_form,
       measure.counted_entity_basis, served.geo_id, served.state_fips,
       served.county_fips, served.county_name, served.period,
       served.period_start, served.period_end, served.rate,
       served.unavailable_reason, served.offenses,
       served.covered_population, served.linked_population,
       served.coverage_share, 0.5::NUMERIC AS coverage_floor,
       served.contributing_oris, served.excluded_multi_county_oris,
       served.non_reporting_oris, served.unknown_population_oris,
       TRUE AS derived,
       'agency_reported_offenses_per_covered_population'::TEXT
           AS derivation_method,
       'per 100,000 people covered by reporting agencies in this county'::TEXT
           AS unit,
       ('Offenses reported by the agencies serving only this county, divided '
        || 'by those agencies'' FBI-published populations, times 100,000 '
        || '(ADR-0012). Agencies serving more than one county, and agencies '
        || 'with no published population, are left out of both sides. No '
        || 'rate is given when no agency reported, when only multi-county '
        || 'agencies reported, or when the reporting agencies cover under '
        || 'half the population the county''s agencies serve.')::TEXT
           AS methodology_note,
       release.counted_entity_note, release.methodology_url,
       release.documentation_url,
       -- Appended: `CREATE OR REPLACE VIEW` can only add columns at the end.
       served.not_loaded_oris,
       -- Flagged months (ADR-0012 amendment, 2026-12-28): one primary-key
       -- lookup per row in a table of a few thousand rows.
       (low.geo_id IS NOT NULL) AS low_report,
       COALESCE(low.low_report_oris, ARRAY[]::TEXT[]) AS low_report_oris
FROM gold_fbi.county_agency_rate_month AS served
LEFT JOIN gold_fbi.county_low_report_month AS low
  ON low.product_id = served.product_id
 AND low.release_key = served.release_key
 AND low.geo_id = served.geo_id
 AND low.period = served.period
JOIN silver_fbi.dim_offense_measure AS measure
  ON measure.product_id = served.product_id
 AND measure.measure_id = served.measure_id
JOIN silver_fbi.dim_ucr_dataset_release AS release
  ON release.product_id = served.product_id
 AND release.release_key = served.release_key
-- Rows are only computed from published releases; a release withdrawn
-- afterwards stops being served at once.
WHERE release.status = 'published';

-- The county rate at each product's most recent published release.
CREATE OR REPLACE VIEW gold_fbi.latest_county_agency_rate AS
SELECT rate.*
FROM gold_fbi.county_agency_rate AS rate
JOIN (
    SELECT product_id, MAX(refresh_date) AS refresh_date
    FROM silver_fbi.dim_ucr_dataset_release
    WHERE status = 'published'
    GROUP BY product_id
) AS latest
  ON latest.product_id = rate.product_id
 AND latest.refresh_date = rate.refresh_date;

-- The fact columns of each product's newest published release, without the
-- participation, measure and release joins of `latest_release_observation`.
-- Same rows (every fact has its participation and measure rows by foreign
-- key, and the same release and geography filters apply); read where only
-- the fact's own columns are needed, such as the admin coverage scan, which
-- passed its 20 s ceiling through the joined view once every Return A
-- agency was loaded. In gold so the API's read-only role may read it.
CREATE OR REPLACE VIEW gold_fbi.latest_release_fact AS
SELECT fact.product_id, fact.release_key, fact.measure_id,
       fact.subject_type, fact.subject_code, fact.period,
       fact.period_start, fact.period_end, fact.value_status
FROM silver_fbi.fact_crime_observation AS fact
JOIN (
    SELECT release.product_id, release.release_key
    FROM silver_fbi.dim_ucr_dataset_release AS release
    JOIN (
        SELECT product_id, MAX(refresh_date) AS refresh_date
        FROM silver_fbi.dim_ucr_dataset_release
        WHERE status = 'published'
        GROUP BY product_id
    ) AS newest
      ON newest.product_id = release.product_id
     AND newest.refresh_date = release.refresh_date
    WHERE release.status = 'published'
) AS latest
  ON latest.product_id = fact.product_id
 AND latest.release_key = fact.release_key
WHERE fact.geography_status NOT IN ('ambiguous', 'unsupported');

CREATE OR REPLACE VIEW gold_fbi.latest_release_observation AS
SELECT observation.*
FROM gold_fbi.crime_observation AS observation
JOIN (
    SELECT product_id, MAX(refresh_date) AS refresh_date
    FROM silver_fbi.dim_ucr_dataset_release
    WHERE status = 'published'
    GROUP BY product_id
) AS latest
  ON latest.product_id = observation.product_id
 AND latest.refresh_date = observation.refresh_date;

CREATE OR REPLACE VIEW gold_fbi.measure_export AS
SELECT measure.product_id AS source_dataset,
       measure.measure_id AS source_measure_code,
       measure.offense_code AS source_offense_code,
       measure.offense_label AS display_name,
       measure.ucr_program, measure.measure_form,
       measure.counted_entity_basis, measure.unit, measure.reported_status,
       release.release_key AS source_watermark,
       release.methodology_url, release.counted_entity_note,
       release.parser_contract_version AS schema_version
FROM silver_fbi.dim_offense_measure AS measure
JOIN LATERAL (
    SELECT candidate.*
    FROM silver_fbi.dim_ucr_dataset_release AS candidate
    WHERE candidate.product_id = measure.product_id
      AND candidate.status = 'published'
    ORDER BY candidate.refresh_date DESC
    LIMIT 1
) AS release ON TRUE;


-- Derived calendar rollups (ADR-0007, RU-4): quarters and calendar years of
-- the FBI UCR metrics whose time-aggregation method is approved in
-- `docs/semantics/time_aggregation_methods.json`. Built by
-- `data_ingestion_toolbox.semantics.rollups` from the served monthly rows,
-- replaced whole on each refresh. A window missing a month, or holding a
-- month without a provider value, keeps its row with no value and the
-- reason; it is never zero. Every row is derived, never a provider fact.
CREATE TABLE IF NOT EXISTS gold_fbi.derived_calendar_rollup (
    metric_code         TEXT NOT NULL,
    geo_id              TEXT,
    geo_level           TEXT,
    subject_code        TEXT,
    unit                TEXT,
    grain               TEXT NOT NULL CHECK (grain IN ('quarter', 'year')),
    window_start        DATE NOT NULL,
    window_end          DATE NOT NULL CHECK (window_end > window_start),
    method              TEXT NOT NULL CHECK (method IN ('sum', 'mean')),
    method_version      INTEGER NOT NULL CHECK (method_version >= 1),
    expected_periods    INTEGER NOT NULL CHECK (expected_periods IN (3, 12)),
    present_periods     INTEGER NOT NULL
        CHECK (present_periods BETWEEN 0 AND expected_periods),
    value               NUMERIC,
    refusal_reason      TEXT,
    component_releases  TEXT[] NOT NULL,
    derived             BOOLEAN NOT NULL DEFAULT TRUE CHECK (derived),
    refreshed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- A complete window has a value and no reason; any other has a reason
    -- and no value.
    CONSTRAINT fbi_rollup_value_or_reason CHECK (
        (present_periods = expected_periods AND value IS NOT NULL
             AND refusal_reason IS NULL)
        OR (present_periods < expected_periods AND value IS NULL
             AND refusal_reason IS NOT NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_fbi_derived_calendar_rollup
    ON gold_fbi.derived_calendar_rollup (
        metric_code, COALESCE(geo_id, ''), COALESCE(subject_code, ''),
        grain, window_start
    );

-- Every FBI UCR figure for a calendar window, for `/observations` with
-- `time_grain=quarterly|annual` (ADR-0007, RU-6). FBI publishes no calendar
-- totals of its own here, so every row is derived; a window missing a month
-- is served with no value and its reason.
CREATE OR REPLACE VIEW gold_fbi.calendar_window_observation AS
SELECT derived.metric_code,
       derived.geo_id,
       derived.geo_level,
       derived.subject_code,
       derived.unit,
       derived.grain,
       derived.window_start AS period_start,
       derived.window_end AS period_end,
       derived.value,
       CASE WHEN derived.value IS NULL THEN 'incomplete_window' ELSE 'reported' END
           AS value_status,
       'derived'::TEXT AS derivation_kind,
       derived.method,
       derived.method_version,
       derived.expected_periods,
       derived.present_periods,
       derived.refusal_reason,
       derived.component_releases,
       derived.refreshed_at::DATE AS as_of_date
FROM gold_fbi.derived_calendar_rollup AS derived;

COMMENT ON SCHEMA gold_fbi IS
    'Policy-free publication views for validated FBI UCR observations and coverage.';

COMMENT ON VIEW gold_fbi.agency_observation_area_filter IS
    'County/place filters over agency-grain observations; never a county or city total.';

COMMENT ON VIEW gold_fbi.county_rollup IS
    'Declared-derived county roll-up of agency-reported absolute totals; '
    'multi-county agencies count in full in each county, non-reporting '
    'months are never zero, and no rate is derived.';

COMMENT ON TABLE gold_fbi.county_rollup_month IS
    'Stored rows behind gold_fbi.county_rollup, recomputed per product by '
    'gold_fbi.refresh_county_rollup in the transaction that publishes it.';

COMMENT ON VIEW gold_fbi.measure_export IS
    'Provider-neutral glossary publisher contract; owns no gold_glossary objects.';
