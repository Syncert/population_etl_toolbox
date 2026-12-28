-- Capture-first FBI Uniform Crime Reporting (UCR) silver contract.
--
-- Three source distinctions are enforced structurally rather than by
-- convention: a provider-published national/state observation is a different
-- geography basis from an agency observation, an absolute total is a different
-- measure form from a rate, and a month with no report is never a zero value.
--
-- The source owns its relations: this file is applied by the bootstrap
-- manifest and re-applied by the `fbi_ucr_ingest` DAG's `ensure_fbi_schema`
-- task. Every statement is rerun-safe.
--
-- The `resolution_method`, `confidence_class` and `geography_status`
-- vocabularies are the ones
-- `sql/migrations/025_county_label_is_not_reviewed.sql` swaps onto a
-- populated warehouse; this is what a fresh one gets.

-- Capture-first FBI Uniform Crime Reporting (UCR) warehouse contract.
-- Fresh-bootstrap and idempotent rerun DDL for the disposable beta warehouse.
--
-- Three source distinctions are enforced structurally rather than by
-- convention: a provider-published national/state observation is a different
-- geography basis from an agency observation, an absolute total is a different
-- measure form from a rate, and a month with no report is never a zero value.

CREATE SCHEMA IF NOT EXISTS silver_fbi;

CREATE SCHEMA IF NOT EXISTS gold_fbi;

CREATE TABLE IF NOT EXISTS control.fbi_ucr_release (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    product_id TEXT NOT NULL CHECK (BTRIM(product_id) <> ''),
    ucr_program TEXT NOT NULL CHECK (BTRIM(ucr_program) <> ''),
    offense_code TEXT NOT NULL CHECK (offense_code ~ '^[A-Z]{1,3}$'),
    period_start TEXT NOT NULL CHECK (period_start ~ '^(0[1-9]|1[0-2])-[0-9]{4}$'),
    period_end TEXT NOT NULL CHECK (period_end ~ '^(0[1-9]|1[0-2])-[0-9]{4}$'),
    refresh_date DATE,
    max_data_month TEXT CHECK (max_data_month ~ '^(0[1-9]|1[0-2])/[0-9]{4}$'),
    parser_contract_version TEXT NOT NULL,
    subject_scope JSONB NOT NULL,
    release_capture_id UUID NOT NULL
        REFERENCES raw_capture.response_capture(capture_id),
    decision TEXT NOT NULL CHECK (decision IN (
        'unchanged', 'ingest', 'missing_release_quarantine',
        'backward_refresh_quarantine', 'period_unavailable_quarantine'
    )),
    status TEXT NOT NULL CHECK (status IN (
        'captured', 'quarantined', 'silver_ready', 'published'
    )),
    directory_slice_count INTEGER NOT NULL DEFAULT 0
        CHECK (directory_slice_count >= 0),
    observation_slice_count INTEGER NOT NULL DEFAULT 0
        CHECK (observation_slice_count >= 0),
    complete BOOLEAN NOT NULL,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (status <> 'published' OR published_at IS NOT NULL),
    CHECK (decision <> 'ingest' OR status = 'quarantined' OR complete),
    CHECK (decision = 'missing_release_quarantine' OR refresh_date IS NOT NULL),
    UNIQUE (product_id, refresh_date, run_id)
);

CREATE INDEX IF NOT EXISTS fbi_ucr_release_latest_idx
    ON control.fbi_ucr_release (product_id, refresh_date DESC, created_at DESC);

-- ---------------------------------------------------------------------------
-- Capture-scoped source revisions
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS silver_fbi.agency_revision (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL CHECK (source_row_index >= 0),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    ori TEXT NOT NULL CHECK (ori ~ '^[A-Z]{2}[A-Z0-9]{7}$'),
    agency_name TEXT NOT NULL CHECK (BTRIM(agency_name) <> ''),
    agency_type TEXT NOT NULL CHECK (BTRIM(agency_type) <> ''),
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    state_name TEXT,
    county_labels TEXT[] NOT NULL,
    is_nibrs BOOLEAN,
    nibrs_start_date TEXT,
    latitude DOUBLE PRECISION CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
    longitude DOUBLE PRECISION
        CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180),
    source_record JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_row_index),
    CHECK (NOT ('NOT SPECIFIED' = ANY (county_labels)))
);

CREATE INDEX IF NOT EXISTS fbi_agency_revision_run_idx
    ON silver_fbi.agency_revision (run_id, product_id, release_key);

CREATE TABLE IF NOT EXISTS silver_fbi.observation_revision (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL CHECK (source_row_index >= 0),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    source_record_id TEXT NOT NULL CHECK (source_record_id ~ '^[0-9a-f]{64}$'),
    source_record JSONB NOT NULL,
    ucr_program TEXT NOT NULL,
    offense_code TEXT NOT NULL,
    offense_label TEXT NOT NULL,
    measure_id TEXT NOT NULL,
    measure_form TEXT NOT NULL CHECK (measure_form IN (
        'absolute_total', 'rate', 'percentage', 'trend', 'category_count'
    )),
    counted_entity_basis TEXT NOT NULL CHECK (counted_entity_basis IN (
        'offense', 'clearance', 'arrest', 'incident', 'victim'
    )),
    unit TEXT NOT NULL,
    reported_status TEXT NOT NULL CHECK (reported_status IN (
        'reported', 'estimated', 'mixed'
    )),
    subject_type TEXT NOT NULL CHECK (
        subject_type IN ('national', 'state', 'agency')
    ),
    subject_code TEXT NOT NULL,
    subject_label TEXT NOT NULL,
    source_geo_level TEXT NOT NULL,
    period TEXT NOT NULL CHECK (period ~ '^(0[1-9]|1[0-2])-[0-9]{4}$'),
    period_start DATE NOT NULL,
    period_end DATE NOT NULL CHECK (period_end >= period_start),
    value_source TEXT,
    value NUMERIC,
    value_status TEXT NOT NULL CHECK (
        value_status IN ('reported', 'not_reported')
    ),
    population_denominator NUMERIC
        CHECK (population_denominator IS NULL OR population_denominator >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_row_index),
    -- A published zero stays a value; an absent month never becomes one.
    CHECK (value_status <> 'reported' OR value IS NOT NULL),
    CHECK (value_status <> 'not_reported' OR value IS NULL)
);

CREATE INDEX IF NOT EXISTS fbi_observation_revision_run_idx
    ON silver_fbi.observation_revision (run_id, product_id, release_key);

CREATE TABLE IF NOT EXISTS silver_fbi.participation_revision (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL CHECK (source_row_index >= 0),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    ucr_program TEXT NOT NULL,
    subject_type TEXT NOT NULL CHECK (
        subject_type IN ('national', 'state', 'agency')
    ),
    subject_code TEXT NOT NULL,
    subject_label TEXT NOT NULL,
    source_geo_level TEXT NOT NULL,
    period TEXT NOT NULL CHECK (period ~ '^(0[1-9]|1[0-2])-[0-9]{4}$'),
    period_start DATE NOT NULL,
    period_end DATE NOT NULL CHECK (period_end >= period_start),
    population NUMERIC CHECK (population IS NULL OR population >= 0),
    participated_population NUMERIC
        CHECK (participated_population IS NULL OR participated_population >= 0),
    coverage_percent NUMERIC
        CHECK (coverage_percent IS NULL OR coverage_percent BETWEEN 0 AND 100),
    coverage_basis TEXT NOT NULL CHECK (coverage_basis IN (
        'provider_population_coverage_percent', 'provider_population_only'
    )),
    participation_status TEXT NOT NULL CHECK (participation_status IN (
        'full_participation', 'partial_participation', 'no_participation',
        'unknown'
    )),
    source_record JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_row_index),
    CHECK (
        population IS NULL OR participated_population IS NULL
        OR participated_population <= population
    )
);

CREATE INDEX IF NOT EXISTS fbi_participation_revision_run_idx
    ON silver_fbi.participation_revision (run_id, product_id, release_key);

CREATE TABLE IF NOT EXISTS silver_fbi.slice_quarantine (
    quarantine_sk BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    slice_key TEXT NOT NULL,
    source_row_index BIGINT NOT NULL CHECK (source_row_index >= 0),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (
        run_id, product_id, release_key, slice_key, source_row_index, error_code
    )
);

-- ---------------------------------------------------------------------------
-- Conformed silver model
-- ---------------------------------------------------------------------------

-- Frozen provider state contract. ``state_fips`` is NULL for documented
-- provider codes that designate no canonical Census state (federal agencies
-- and other non-state groupings); those never resolve to a guessed code.
CREATE TABLE IF NOT EXISTS silver_fbi.dim_state_code (
    state_code TEXT PRIMARY KEY CHECK (state_code ~ '^[A-Z]{2}$'),
    state_label TEXT NOT NULL,
    state_fips TEXT CHECK (state_fips IS NULL OR state_fips ~ '^[0-9]{2}$'),
    is_supported BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (is_supported = (state_fips IS NOT NULL))
);

-- Reviewed, effective-dated ORI-to-place crosswalk. Content is owned by
-- checked-in Python so every entry is reviewed in code; it is materialized
-- here only so silver conformance can join against it.
CREATE TABLE IF NOT EXISTS silver_fbi.reviewed_place_crosswalk (
    ori TEXT NOT NULL CHECK (ori ~ '^[A-Z]{2}[A-Z0-9]{7}$'),
    place_geo_id TEXT NOT NULL,
    place_name TEXT NOT NULL,
    state_fips TEXT NOT NULL CHECK (state_fips ~ '^[0-9]{2}$'),
    place_fips TEXT NOT NULL CHECK (place_fips ~ '^[0-9]{5}$'),
    geography_vintage INTEGER NOT NULL,
    effective_start DATE NOT NULL,
    effective_end DATE,
    crosswalk_version TEXT NOT NULL,
    evidence_url TEXT NOT NULL,
    review_note TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ori, place_geo_id, effective_start),
    CHECK (effective_end IS NULL OR effective_end >= effective_start),
    CHECK (place_geo_id = 'state:' || state_fips || '|place:' || place_fips)
);

CREATE TABLE IF NOT EXISTS silver_fbi.dim_ucr_dataset_release (
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL CHECK (release_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    refresh_date DATE NOT NULL,
    max_data_month TEXT NOT NULL,
    ucr_program TEXT NOT NULL,
    offense_code TEXT NOT NULL,
    offense_label TEXT NOT NULL,
    period_start TEXT NOT NULL,
    period_end TEXT NOT NULL,
    documentation_url TEXT NOT NULL,
    methodology_url TEXT NOT NULL,
    parser_contract_version TEXT NOT NULL,
    reported_status TEXT NOT NULL,
    counted_entity_note TEXT NOT NULL,
    release_capture_id UUID NOT NULL
        REFERENCES raw_capture.response_capture(capture_id),
    source_run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    source_record_count BIGINT NOT NULL CHECK (source_record_count >= 0),
    quarantine_count BIGINT NOT NULL CHECK (quarantine_count >= 0),
    status TEXT NOT NULL CHECK (status IN ('replaying', 'silver_ready', 'published')),
    reconciled_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, release_key),
    CHECK (status = 'replaying' OR reconciled_at IS NOT NULL),
    CHECK (status <> 'published' OR published_at IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS silver_fbi.dim_offense_measure (
    product_id TEXT NOT NULL,
    measure_id TEXT NOT NULL,
    ucr_program TEXT NOT NULL,
    offense_code TEXT NOT NULL,
    offense_label TEXT NOT NULL,
    measure_form TEXT NOT NULL,
    counted_entity_basis TEXT NOT NULL,
    unit TEXT NOT NULL,
    reported_status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, measure_id)
);

CREATE TABLE IF NOT EXISTS silver_fbi.dim_agency (
    ori TEXT PRIMARY KEY CHECK (ori ~ '^[A-Z]{2}[A-Z0-9]{7}$'),
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    first_seen_release TEXT NOT NULL,
    last_seen_release TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver_fbi.dim_agency_version (
    ori TEXT NOT NULL REFERENCES silver_fbi.dim_agency(ori),
    release_key TEXT NOT NULL,
    agency_name TEXT NOT NULL,
    agency_type TEXT NOT NULL,
    state_name TEXT,
    county_labels TEXT[] NOT NULL,
    is_nibrs BOOLEAN,
    nibrs_start_date TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    attribute_checksum TEXT NOT NULL CHECK (attribute_checksum ~ '^[0-9a-f]{64}$'),
    evidence_capture_id UUID NOT NULL
        REFERENCES raw_capture.response_capture(capture_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (ori, release_key)
);

CREATE TABLE IF NOT EXISTS silver_fbi.agency_geography_relationship (
    relationship_sk BIGSERIAL PRIMARY KEY,
    ori TEXT NOT NULL REFERENCES silver_fbi.dim_agency(ori),
    relationship_type TEXT NOT NULL CHECK (
        relationship_type IN ('state', 'county', 'place')
    ),
    source_label TEXT NOT NULL,
    geo_id TEXT,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    resolution_method TEXT CHECK (resolution_method IS NULL OR resolution_method IN (
        'exact_state_code', 'county_label_match', 'reviewed_place_crosswalk',
        'fbi_county_code'
    )),
    resolution_status TEXT NOT NULL CHECK (resolution_status IN (
        'resolved', 'unresolved', 'ambiguous', 'unsupported'
    )),
    confidence_class TEXT NOT NULL CHECK (
        confidence_class IN ('exact', 'reviewed', 'derived', 'unresolved')
    ),
    reason_code TEXT,
    effective_start DATE NOT NULL,
    effective_end DATE NOT NULL CHECK (effective_end >= effective_start),
    geography_vintage INTEGER NOT NULL,
    evidence_source TEXT NOT NULL,
    evidence_capture_id UUID NOT NULL
        REFERENCES raw_capture.response_capture(capture_id),
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fbi_agency_relationship_product_key UNIQUE (
        product_id, ori, relationship_type, source_label,
        geography_vintage, effective_start
    ),
    CHECK (resolution_status <> 'resolved' OR geo_id IS NOT NULL),
    CHECK (resolution_status = 'resolved' OR geo_sk IS NULL)
);

-- Migration 030 widens the legacy cross-product key on populated warehouses.
-- Replay stored product releases afterwards to recover missing relationships.

CREATE INDEX IF NOT EXISTS fbi_agency_relationship_geo_idx
    ON silver_fbi.agency_geography_relationship (relationship_type, geo_id)
    WHERE resolution_status = 'resolved';

CREATE TABLE IF NOT EXISTS silver_fbi.fact_reporting_participation (
    participation_sk BIGSERIAL PRIMARY KEY,
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    ucr_program TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_code TEXT NOT NULL,
    subject_label TEXT NOT NULL,
    source_geo_level TEXT NOT NULL,
    period TEXT NOT NULL,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    geo_id TEXT,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN (
        'provider_geo_exact', 'agency_only', 'agency_county_bridged',
        'agency_place_bridged', 'agency_county_unresolved', 'ambiguous',
        'unsupported'
    )),
    population NUMERIC,
    participated_population NUMERIC,
    coverage_percent NUMERIC,
    coverage_basis TEXT NOT NULL,
    participation_status TEXT NOT NULL,
    source_run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL,
    transformation_version TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (product_id, release_key)
        REFERENCES silver_fbi.dim_ucr_dataset_release(product_id, release_key),
    UNIQUE (product_id, release_key, subject_type, subject_code, period)
);

CREATE TABLE IF NOT EXISTS silver_fbi.fact_crime_observation (
    observation_sk BIGSERIAL PRIMARY KEY,
    product_id TEXT NOT NULL,
    release_key TEXT NOT NULL,
    source_record_id TEXT NOT NULL CHECK (source_record_id ~ '^[0-9a-f]{64}$'),
    measure_id TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_code TEXT NOT NULL,
    subject_label TEXT NOT NULL,
    source_geo_level TEXT NOT NULL,
    period TEXT NOT NULL,
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    geo_id TEXT,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN (
        'provider_geo_exact', 'agency_only', 'agency_county_bridged',
        'agency_place_bridged', 'agency_county_unresolved', 'ambiguous',
        'unsupported'
    )),
    value_source TEXT,
    value NUMERIC,
    value_status TEXT NOT NULL CHECK (
        value_status IN ('reported', 'not_reported')
    ),
    population_denominator NUMERIC,
    source_run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL,
    transformation_version TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (product_id, release_key)
        REFERENCES silver_fbi.dim_ucr_dataset_release(product_id, release_key),
    FOREIGN KEY (product_id, measure_id)
        REFERENCES silver_fbi.dim_offense_measure(product_id, measure_id),
    -- Every observation must resolve to a coverage interpretation; a value
    -- without its participation companion cannot be published.
    FOREIGN KEY (product_id, release_key, subject_type, subject_code, period)
        REFERENCES silver_fbi.fact_reporting_participation(
            product_id, release_key, subject_type, subject_code, period
        ),
    UNIQUE (product_id, release_key, source_record_id),
    CHECK (value_status <> 'reported' OR value IS NOT NULL),
    CHECK (value_status <> 'not_reported' OR value IS NULL)
);

CREATE INDEX IF NOT EXISTS fbi_fact_measure_subject_period_idx
    ON silver_fbi.fact_crime_observation (
        product_id, measure_id, subject_type, subject_code, period
    );

CREATE INDEX IF NOT EXISTS fbi_fact_capture_idx
    ON silver_fbi.fact_crime_observation (capture_id, source_row_index);

COMMENT ON SCHEMA silver_fbi IS
    'Source-faithful FBI UCR release history, agency reference, and reconciliation.';

COMMENT ON COLUMN silver_fbi.observation_revision.source_record IS
    'Exact provider series, period, and value text; a missing month is never a zero.';

COMMENT ON COLUMN silver_fbi.agency_revision.county_labels IS
    'Provider county-name evidence only; never a canonical county code or a rollup key.';

-- ---------------------------------------------------------------------------
-- Return A master files (every agency's monthly offenses, one file a year)
-- ---------------------------------------------------------------------------

-- Seeded from agency_codes.csv. Permanent even when a whole release is removed.
CREATE TABLE IF NOT EXISTS control.fbi_return_a_agency_code (
    ori7 TEXT NOT NULL CHECK (ori7 ~ '^[A-Z]{2}[A-Z0-9]{5}$'),
    agency_key TEXT NOT NULL,
    ori TEXT NOT NULL UNIQUE,
    canonical_name TEXT NOT NULL,
    source_names TEXT[] NOT NULL,
    first_data_year INTEGER NOT NULL CHECK (first_data_year BETWEEN 1960 AND 2100),
    first_group TEXT NOT NULL,
    first_counties INTEGER[] NOT NULL,
    first_line BIGINT NOT NULL CHECK (first_line > 0),
    first_sha256 TEXT NOT NULL CHECK (first_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (ori7, agency_key),
    CONSTRAINT return_a_owner_shape CHECK (
        substr(ori, 1, 7) = ori7 AND ori ~ '^[A-Z]{2}[A-Z0-9]{5}(00|[ZY][0-9A-Z])$'
    )
);

-- One row per release and data year once that year's file is fully in silver.
-- A load skips a year already here with the same payload, so a run that stops
-- part way resumes at the first year it had not finished, and a rerun of a
-- finished year changes nothing.
CREATE TABLE IF NOT EXISTS control.fbi_return_a_year (
    release_key TEXT NOT NULL CHECK (release_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    data_year INTEGER NOT NULL CHECK (data_year BETWEEN 1960 AND 2100),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    payload_checksum TEXT NOT NULL CHECK (payload_checksum ~ '^[0-9a-f]{64}$'),
    record_count INTEGER NOT NULL CHECK (record_count >= 0),
    observation_count BIGINT NOT NULL CHECK (observation_count >= 0),
    participation_count BIGINT NOT NULL CHECK (participation_count >= 0),
    unresolved_county_codes INTEGER NOT NULL CHECK (unresolved_county_codes >= 0),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (release_key, data_year)
);

-- A replay reinterprets the same immutable capture. Legacy years fall
-- back to the capture schema until their next successful load.
ALTER TABLE control.fbi_return_a_year ADD COLUMN IF NOT EXISTS parser_contract TEXT;

-- Decisions are immutable per interpretation. A later ledger capture or
-- parser contract leaves the earlier pairs available for review. Neither
-- physical index needs to be referenced by a newly written fact.
CREATE TABLE IF NOT EXISTS control.fbi_return_a_dropped_line (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    parser_contract TEXT NOT NULL,
    source_row_index BIGINT NOT NULL CHECK (source_row_index > 0),
    data_year INTEGER NOT NULL CHECK (data_year BETWEEN 1960 AND 2100),
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    ori7 TEXT NOT NULL,
    agency_name TEXT NOT NULL,
    line_checksum TEXT NOT NULL CHECK (line_checksum ~ '^[0-9a-f]{64}$'),
    covered_by TEXT,
    kept_row_index BIGINT NOT NULL CHECK (kept_row_index > 0),
    kept_checksum TEXT NOT NULL CHECK (kept_checksum ~ '^[0-9a-f]{64}$'),
    kept_covered_by TEXT,
    reason TEXT NOT NULL
        CHECK (reason IN ('reporting', 'population', 'covered_by_sibling')),
    PRIMARY KEY (capture_id, parser_contract, source_row_index),
    CONSTRAINT return_a_distinct_lines CHECK (
        source_row_index <> kept_row_index AND line_checksum <> kept_checksum
    )
);

-- DQ-FBI-016 counts the ledger's dropped lines once per product and state.
-- File lines = agencies + byte-identical repeats + these documented drops.
CREATE TABLE IF NOT EXISTS control.fbi_return_a_state_total (
    release_key TEXT NOT NULL CHECK (release_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    data_year INTEGER NOT NULL CHECK (data_year BETWEEN 1960 AND 2100),
    product_id TEXT NOT NULL,
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    line_count INTEGER NOT NULL CHECK (line_count >= 0),
    repeated_lines INTEGER NOT NULL CHECK (repeated_lines >= 0),
    agency_count INTEGER NOT NULL CHECK (agency_count >= 0),
    reported_offenses BIGINT NOT NULL,
    PRIMARY KEY (release_key, data_year, product_id, state_code),
    FOREIGN KEY (release_key, data_year)
        REFERENCES control.fbi_return_a_year (release_key, data_year)
        ON DELETE CASCADE
);

-- The FBI numbers a state's counties 1, 2, 3 ... in its own order, not by
-- FIPS. Each code is resolved from the file itself where it can be: a
-- sheriff's or county police record names its county (`county_agency_name`).
-- A code no county agency names takes the code-th county in FIPS order
-- (`fips_order_rank`), and only in a state where every name-resolved code
-- agrees with that order; otherwise it stays unresolved and its agencies are
-- left out of county views rather than guessed.
CREATE TABLE IF NOT EXISTS silver_fbi.return_a_county_crosswalk (
    release_key TEXT NOT NULL,
    data_year INTEGER NOT NULL,
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    fbi_county_code INTEGER NOT NULL CHECK (fbi_county_code > 0),
    geo_id TEXT,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    method TEXT CHECK (method IS NULL OR method IN (
        'county_agency_name', 'fips_order_rank'
    )),
    status TEXT NOT NULL CHECK (status IN ('resolved', 'unresolved')),
    reason_code TEXT,
    evidence TEXT,
    PRIMARY KEY (release_key, data_year, state_code, fbi_county_code),
    CHECK (status <> 'resolved' OR (geo_id IS NOT NULL AND method IS NOT NULL))
);


-- Every Return A fact's source row. The CDE products' facts each name the
-- observation_revision or participation_revision row they were built from;
-- a Return A fact is built straight from one line of a year's master file,
-- and that one line yields up to 48 offense facts and 24 participation facts
-- (two products, twelve months, two cards), all naming the same
-- (capture_id, source_row_index = line number). So the line is the source
-- row, stored once: which capture, which line, which ori7, and the line's
-- SHA-256, so the exact bytes can be checked against raw_capture. A per-fact
-- revision copy would have been ~20 million rows repeating the facts
-- themselves. DQ-FBI-015 holds every fact to a source row of either kind.
CREATE TABLE IF NOT EXISTS silver_fbi.return_a_source_row (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index BIGINT NOT NULL CHECK (source_row_index > 0),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    release_key TEXT NOT NULL CHECK (release_key ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'),
    data_year INTEGER NOT NULL CHECK (data_year BETWEEN 1960 AND 2100),
    ori7 TEXT NOT NULL,
    line_checksum TEXT NOT NULL CHECK (line_checksum ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_row_index)
);

-- Upgrade the v1/v2 representation in place. Both assignments appended
-- exactly two characters. Keep capture IDs, physical indices and hashes.
DO $physical$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
         WHERE table_schema = 'silver_fbi' AND table_name = 'return_a_source_row'
           AND column_name = 'ori'
    ) THEN
        ALTER TABLE silver_fbi.return_a_source_row RENAME COLUMN ori TO ori7;
        UPDATE silver_fbi.return_a_source_row SET ori7 = LEFT(ori7, 7);
        ALTER TABLE silver_fbi.return_a_source_row DROP COLUMN IF EXISTS parser_contract_version;
    END IF;
END;
$physical$;
