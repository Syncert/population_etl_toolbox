-- Control and silver relations for Marketplace plan premiums and enrollment
-- (health-insurance-premiums). Applied by the bootstrap manifest in the
-- `silver` phase and re-applied by the `cms_marketplace_ingest` DAG's
-- `ensure_cms_marketplace_schema` task. Every statement is rerun-safe.

CREATE SCHEMA IF NOT EXISTS silver_cms_marketplace;

CREATE SCHEMA IF NOT EXISTS gold_cms_marketplace;

-- One run per captured file: a plan year and what the file covers. A plan
-- landscape file is `federal` or one state; an open enrollment file is
-- `enrollment_county` or `enrollment_state`.
CREATE TABLE IF NOT EXISTS control.cms_marketplace_file (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    file_scope TEXT NOT NULL CHECK (
        file_scope ~ '^(federal|[A-Z]{2}|enrollment_county|enrollment_state)$'
    ),
    plan_year INTEGER NOT NULL CHECK (plan_year BETWEEN 2014 AND 2100),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    -- Plan rows (or enrollment places) read, and the count the file's own banner states (2019, 2022 on).
    captured_row_count INTEGER NOT NULL DEFAULT 0 CHECK (captured_row_count >= 0),
    stated_row_count INTEGER CHECK (stated_row_count >= 0),
    -- The places the file names: counties, or for `enrollment_state` the states
    -- and the nation.
    county_count INTEGER NOT NULL DEFAULT 0 CHECK (county_count >= 0),
    unplaced_county_count INTEGER NOT NULL DEFAULT 0 CHECK (unplaced_county_count >= 0),
    -- `unchanged`: the bytes repeat the file's last published capture, so the
    -- read is recorded and replays nothing (utility/unchanged.py).
    status TEXT NOT NULL CONSTRAINT cms_marketplace_file_status_check
        CHECK (status IN ('captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT cms_marketplace_file_unplaced_within_counties CHECK (unplaced_county_count <= county_count),
    CONSTRAINT cms_marketplace_file_published_has_time CHECK (status <> 'published' OR published_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS cms_marketplace_file_capture_idx
    ON control.cms_marketplace_file (capture_id);
CREATE INDEX IF NOT EXISTS cms_marketplace_file_period_idx
    ON control.cms_marketplace_file (file_scope, plan_year, status);

-- Every county a file lists plans for, as the file names it, with the county
-- it was placed on and how. Files before plan year 2017 name a county without
-- a code; one that matches no single county of its state stays unplaced and
-- its figures are not stored (the captured file still holds them).
CREATE TABLE IF NOT EXISTS silver_cms_marketplace.county_listing (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    state_code TEXT NOT NULL CHECK (state_code ~ '^[A-Z]{2}$'),
    -- The file's five-digit code, or its county name where it has no code.
    source_county TEXT NOT NULL,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    plan_year INTEGER NOT NULL,
    county_name TEXT NOT NULL,
    geo_id TEXT,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'ambiguous', 'unmapped')),
    county_match TEXT CHECK (
        county_match IN ('code', 'name', 'independent_city', 'source_spelling')
    ),
    -- The numbers of the rating areas the county's listed plans are priced for.
    rating_areas INTEGER[] NOT NULL CHECK (CARDINALITY(rating_areas) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, state_code, source_county),
    CONSTRAINT cms_marketplace_listing_resolved_has_key CHECK (
        geography_status <> 'resolved'
        OR (geo_id IS NOT NULL AND geo_sk IS NOT NULL AND county_match IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS cms_marketplace_listing_geo_idx
    ON silver_cms_marketplace.county_listing (geo_id, plan_year);
CREATE INDEX IF NOT EXISTS cms_marketplace_listing_run_idx
    ON silver_cms_marketplace.county_listing (run_id);

-- Every place an open enrollment file names. A county code the shared geography
-- lacks stays unplaced and its figures are not stored.
CREATE TABLE IF NOT EXISTS silver_cms_marketplace.enrollment_place (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    -- The file's five-digit county code or postal code; `US` for the nation.
    source_code TEXT NOT NULL,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    plan_year INTEGER NOT NULL,
    place_name TEXT,
    -- `HC.gov`, or `SBM`/`SBE` for a state's own exchange; empty for the nation.
    platform TEXT CHECK (platform IN ('HC.gov', 'SBM', 'SBE')),
    geo_type TEXT NOT NULL CHECK (geo_type IN ('county', 'state', 'nation')),
    geo_id TEXT NOT NULL,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'unmapped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_code),
    CONSTRAINT cms_marketplace_place_resolved_has_key CHECK (
        geography_status <> 'resolved' OR geo_sk IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS cms_marketplace_place_run_idx
    ON silver_cms_marketplace.enrollment_place (run_id);

-- Rows the parser could not read, and files it refused whole (row 0).
CREATE TABLE IF NOT EXISTS silver_cms_marketplace.quarantine (
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index INTEGER NOT NULL CHECK (source_row_index >= 0),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, source_row_index, error_code)
);

-- One figure per measure, place, plan year and capture, with the file's own
-- text and row. A premium read from the plan landscape names its plan.
CREATE TABLE IF NOT EXISTS silver_cms_marketplace.fact_figure (
    metric_key TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    plan_year INTEGER NOT NULL,
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    geo_sk BIGINT NOT NULL REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geo_type TEXT NOT NULL CHECK (geo_type IN ('county', 'state', 'nation')),
    geography_status TEXT NOT NULL CHECK (geography_status = 'resolved'),
    value NUMERIC,
    value_source TEXT,
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'missing')),
    missing_reason TEXT CHECK (
        missing_reason IN (
            'no_plan_listed', 'one_silver_plan_listed', 'not_a_dollar_amount',
            -- Open enrollment: `*` and `NR` in the file.
            'suppressed', 'not_reported'
        )
    ),
    -- Empty for a count and for every open enrollment figure.
    plan_id TEXT CHECK (plan_id ~ '^[0-9]{5}[A-Z]{2}[0-9]{7}$'),
    plan_name TEXT,
    issuer_name TEXT,
    metal_level TEXT,
    source_row_index INTEGER CHECK (source_row_index >= 1),
    footnote TEXT,
    retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_key, geo_id, plan_year, capture_id),
    CONSTRAINT cms_marketplace_fact_valid_value_present CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT cms_marketplace_fact_missing_value_absent CHECK (
        value_status <> 'missing' OR (value IS NULL AND missing_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS cms_marketplace_fact_run_idx
    ON silver_cms_marketplace.fact_figure (run_id);
CREATE INDEX IF NOT EXISTS cms_marketplace_fact_capture_idx
    ON silver_cms_marketplace.fact_figure (capture_id);
