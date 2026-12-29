-- Publication views over Marketplace plan premiums and open enrollment
-- (health-insurance-premiums). Applied by the bootstrap manifest in the
-- `gold` phase and re-applied by the DAG's `ensure_cms_marketplace_schema`
-- task; this file is the only definition of these views.

CREATE SCHEMA IF NOT EXISTS gold_cms_marketplace;

-- The published measures. Kept equal to cms_marketplace/measures.py by a
-- unit test.
CREATE OR REPLACE VIEW gold_cms_marketplace.measure_definition AS
WITH premium(measure_id, label, basis) AS (
    VALUES
        ('lowest_bronze_premium', 'Lowest-cost bronze plan: listed monthly premium',
         'The lowest premium of the bronze and expanded bronze plans listed in the county.'),
        ('lowest_silver_premium', 'Lowest-cost silver plan: listed monthly premium',
         'The lowest premium of the silver plans listed in the county.'),
        ('second_lowest_silver_premium', 'Second-lowest-cost silver plan: listed monthly premium',
         'The listed premium of the silver plan ranked second-lowest. From plan year 2016 '
         || 'silver plans are ranked by the part of the premium that pays for essential health '
         || 'benefits, as CMS ranks them; the 2014 and 2015 files do not state that part, so '
         || 'those years are ranked by the listed premium.'),
        ('second_lowest_silver_ehb_premium',
         'Second-lowest-cost silver plan: monthly premium for essential health benefits',
         'The listed premium of the second-lowest-cost silver plan times the share of it the '
         || 'file says pays for essential health benefits. This is the amount federal premium '
         || 'tax credits are figured from. Not in the files before plan year 2016.'),
        ('lowest_gold_premium', 'Lowest-cost gold plan: listed monthly premium',
         'The lowest premium of the gold plans listed in the county.')
),
measure AS (
    SELECT premium.measure_id || ':age_' || age.age AS metric_key,
           premium.measure_id,
           age.age,
           premium.label || ', age ' || age.age AS measure_label,
           'dollars per month' AS unit,
           premium.basis || ' For one adult of that age who does not use tobacco, before '
               || 'any tax credit.' AS basis
    FROM premium
    CROSS JOIN (VALUES (21), (27), (30), (40), (50), (60)) AS age(age)
    UNION ALL
    SELECT other.measure_id, other.measure_id, NULL, other.label, other.unit, other.basis
    FROM (VALUES
        ('second_lowest_silver_medical_deductible',
         'Second-lowest-cost silver plan: medical deductible, one person', 'dollars per year',
         'The medical deductible of the silver plan ranked second-lowest at age 40, at '
         || 'standard cost sharing. A separate prescription deductible is noted beside it.'),
        ('second_lowest_silver_out_of_pocket_maximum',
         'Second-lowest-cost silver plan: medical out-of-pocket maximum, one person', 'dollars per year',
         'The medical out-of-pocket maximum of the silver plan ranked second-lowest at age 40, '
         || 'at standard cost sharing. A separate prescription maximum is noted beside it.'),
        ('issuers', 'Insurers selling individual medical plans on HealthCare.gov', 'insurers',
         'The number of different issuer identifiers among the plans listed in the county.'),
        ('plans', 'Individual medical plans listed on HealthCare.gov', 'plans',
         'The number of plans listed in the county, of every metal level and catastrophic.')
    ) AS other(measure_id, label, unit, basis)
),
-- What the people who selected a plan in open enrollment paid. CMS states
-- each figure; none is computed here.
enrollment(measure_id, label, unit, basis) AS (
    VALUES
        ('plan_selections', 'People who selected a Marketplace plan in open enrollment', 'people',
         'The number of people who selected a plan, or were re-enrolled in one, during the '
         || 'open enrollment period for the plan year.'),
        ('consumers_with_tax_credit',
         'People who selected a Marketplace plan with a premium tax credit', 'people',
         'The number of those people with an advance premium tax credit.'),
        ('average_premium', 'Average premium per person before tax credits', 'dollars per month',
         'The average monthly premium per person of the plans people selected, before any '
         || 'premium tax credit.'),
        ('average_premium_after_tax_credit', 'Average premium per person after tax credits',
         'dollars per month',
         'The average monthly premium per person after the advance premium tax credit, over '
         || 'everyone who selected a plan, with or without a credit.'),
        ('average_tax_credit', 'Average premium tax credit of people receiving one',
         'dollars per month',
         'The average monthly advance premium tax credit, over the people who receive one.'),
        ('average_premium_after_tax_credit_of_recipients',
         'Average premium after tax credits of people receiving one', 'dollars per month',
         'The average monthly premium per person after the advance premium tax credit, over '
         || 'the people who receive one.')
)
SELECT measure.metric_key::TEXT AS metric_key,
       measure.measure_id::TEXT AS measure_id,
       measure.age::INTEGER AS age,
       measure.measure_label::TEXT AS measure_label,
       measure.unit::TEXT AS unit,
       'plan_landscape'::TEXT AS product,
       (measure.basis || ' A plan is listed in a county when it is sold in any part of it. '
           || 'States that run their own exchange are not in these files. Source: Centers for '
           || 'Medicare & Medicaid Services, HealthCare.gov plan landscape files.')::TEXT
           AS observation_basis
FROM measure
UNION ALL
SELECT enrollment.measure_id,
       enrollment.measure_id,
       NULL::INTEGER,
       enrollment.label,
       enrollment.unit,
       'open_enrollment',
       enrollment.basis || ' County figures cover states that use HealthCare.gov. State figures '
           || 'start in 2017 and include states with their own exchange, which report their own '
           || 'and may define them differently. CMS withholds a figure that would reveal ten '
           || 'people or fewer, and rounds dollars to whole dollars from 2020. Source: Centers '
           || 'for Medicare & Medicaid Services, Marketplace Open Enrollment Period Public Use '
           || 'Files.'
FROM enrollment;

-- Every published capture of every figure: a corrected file is a second row
-- with its own capture and retrieval time, never an overwrite. The predicate
-- states the served geography rule (DB-035).
CREATE OR REPLACE VIEW gold_cms_marketplace.observation_revision AS
SELECT fact.metric_key,
       measure.measure_id,
       measure.age,
       measure.measure_label,
       measure.unit,
       measure.observation_basis,
       fact.plan_year,
       fact.plan_year AS year,
       MAKE_DATE(fact.plan_year, 1, 1) AS period_start,
       MAKE_DATE(fact.plan_year, 12, 31) AS period_end,
       fact.geo_id,
       fact.geo_sk,
       fact.geo_type,
       gold_glossary.geo_grain(fact.geo_type) AS geo_level,
       fact.value_source,
       fact.value,
       fact.value_status,
       fact.missing_reason,
       fact.plan_id,
       fact.plan_name,
       fact.issuer_name,
       fact.metal_level,
       fact.source_row_index,
       fact.footnote,
       file.published_at,
       fact.retrieved_at,
       TO_CHAR(fact.retrieved_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS release_key,
       (fact.plan_year || '|' || fact.geo_id || '|' || fact.metric_key)::TEXT AS source_record_id,
       fact.capture_id,
       fact.run_id
FROM silver_cms_marketplace.fact_figure AS fact
JOIN control.cms_marketplace_file AS file ON file.run_id = fact.run_id
JOIN gold_cms_marketplace.measure_definition AS measure ON measure.metric_key = fact.metric_key
WHERE file.status = 'published'
  AND fact.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- One figure per measure, place and plan year: the newest published capture.
CREATE OR REPLACE VIEW gold_cms_marketplace.observation_latest AS
SELECT DISTINCT ON (revision.metric_key, revision.geo_id, revision.year)
       revision.*
FROM gold_cms_marketplace.observation_revision AS revision
ORDER BY revision.metric_key, revision.geo_id, revision.year,
         revision.retrieved_at DESC, revision.capture_id DESC;

-- The newest published capture of each file.
CREATE OR REPLACE VIEW gold_cms_marketplace.file_latest AS
SELECT DISTINCT ON (file.plan_year, file.file_scope)
       file.plan_year, file.file_scope, file.capture_id, file.run_id,
       file.captured_row_count, file.county_count, file.unplaced_county_count,
       file.published_at
FROM control.cms_marketplace_file AS file
WHERE file.status = 'published'
ORDER BY file.plan_year, file.file_scope, file.published_at DESC, file.run_id DESC;

-- The rating area or areas each county's plans are priced for: one row per
-- county, plan year and rating area.
CREATE OR REPLACE VIEW gold_cms_marketplace.county_rating_area AS
SELECT listing.plan_year,
       listing.geo_id,
       listing.state_code,
       listing.county_name,
       area.rating_area,
       (listing.state_code || ' Rating Area ' || area.rating_area)::TEXT AS rating_area_label,
       CARDINALITY(listing.rating_areas) AS rating_areas_in_county,
       listing.capture_id
FROM silver_cms_marketplace.county_listing AS listing
JOIN gold_cms_marketplace.file_latest AS file ON file.run_id = listing.run_id
CROSS JOIN LATERAL UNNEST(listing.rating_areas) AS area(rating_area)
WHERE listing.geography_status NOT IN ('unmapped', 'unsupported', 'ambiguous');

-- Which states a plan year's plan landscape files cover. A state absent from every file of a
-- published year ran its own exchange, whose plans CMS does not list here.
CREATE OR REPLACE VIEW gold_cms_marketplace.state_coverage AS
WITH years AS (
    SELECT DISTINCT plan_year FROM gold_cms_marketplace.file_latest
    WHERE file_scope NOT IN ('enrollment_county', 'enrollment_state')
),
states AS (
    SELECT entity.geo_id, entity.state_fips
    FROM silver_ref.dim_geo_entity AS entity
    -- The fifty states and the District of Columbia.
    WHERE entity.geo_type = 'state' AND entity.state_fips <= '56'
),
listed AS (
    SELECT listing.plan_year,
           'state:' || SPLIT_PART(SPLIT_PART(listing.geo_id, '|', 1), ':', 2) AS geo_id,
           COUNT(*)::INTEGER AS counties_listed
    FROM silver_cms_marketplace.county_listing AS listing
    JOIN gold_cms_marketplace.file_latest AS file ON file.run_id = listing.run_id
    WHERE listing.geo_id IS NOT NULL
    GROUP BY 1, 2
)
SELECT years.plan_year,
       states.geo_id,
       states.state_fips,
       CASE WHEN listed.geo_id IS NULL THEN 'not_in_files' ELSE 'listed' END::TEXT AS coverage_status,
       COALESCE(listed.counties_listed, 0) AS counties_listed
FROM years
CROSS JOIN states
LEFT JOIN listed ON listed.plan_year = years.plan_year AND listed.geo_id = states.geo_id;

CREATE OR REPLACE VIEW gold_cms_marketplace.measure_export AS
SELECT metric_key AS source_object_key, metric_key, measure_id, age,
       measure_label, unit, observation_basis,
       product,
       CASE product
           WHEN 'open_enrollment' THEN 'cms_marketplace_enrollment:v1'
           ELSE 'cms_marketplace_landscape:v1'
       END::TEXT AS schema_version
FROM gold_cms_marketplace.measure_definition;

COMMENT ON SCHEMA gold_cms_marketplace IS
    'Policy-free publication views for Marketplace plan premiums and open enrollment.';

COMMENT ON VIEW gold_cms_marketplace.observation_latest IS
    'One Marketplace figure per measure, place and plan year: the newest published capture.';
