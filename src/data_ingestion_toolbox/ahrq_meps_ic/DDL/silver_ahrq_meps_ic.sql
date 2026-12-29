-- Control and silver relations for employer premiums from the MEPS Insurance
-- Component (health-insurance-premiums). Applied by the bootstrap manifest in
-- the `silver` phase and re-applied by the `ahrq_meps_ic_ingest` DAG's
-- `ensure_ahrq_meps_ic_schema` task. Every statement is rerun-safe.

CREATE SCHEMA IF NOT EXISTS silver_ahrq_meps_ic;

CREATE SCHEMA IF NOT EXISTS gold_ahrq_meps_ic;

-- One run per captured file: a survey year and either a table page (`tiic1`,
-- 1996 to 2020) or a place's workbook (`WI`, 2021 on).
CREATE TABLE IF NOT EXISTS control.ahrq_meps_ic_file (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    file_scope TEXT NOT NULL CHECK (file_scope ~ '^(tii[a-z][0-9]+|[A-Z]{2})$'),
    -- The survey was not held for 2007.
    survey_year INTEGER NOT NULL CHECK (survey_year BETWEEN 1996 AND 2100 AND survey_year <> 2007),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    -- Places the file states figures for, and figures read from it, with those
    -- of states it does not show separately.
    place_count INTEGER NOT NULL DEFAULT 0 CHECK (place_count >= 0),
    figure_count INTEGER NOT NULL DEFAULT 0 CHECK (figure_count >= 0),
    -- `unchanged`: the bytes repeat the file's last published capture, so the
    -- read is recorded and replays nothing (utility/unchanged.py).
    status TEXT NOT NULL CONSTRAINT ahrq_meps_ic_file_status_check
        CHECK (status IN ('captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT ahrq_meps_ic_file_published_has_time CHECK (status <> 'published' OR published_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS ahrq_meps_ic_file_capture_idx
    ON control.ahrq_meps_ic_file (capture_id);
CREATE INDEX IF NOT EXISTS ahrq_meps_ic_file_period_idx
    ON control.ahrq_meps_ic_file (file_scope, survey_year, status);

-- Every place a file covers. A place the shared geography lacks stays
-- unplaced and its figures are not stored (the captured file still holds them).
CREATE TABLE IF NOT EXISTS silver_ahrq_meps_ic.figure_place (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    geo_id TEXT NOT NULL,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    survey_year INTEGER NOT NULL,
    place_name TEXT NOT NULL,
    geo_type TEXT NOT NULL CHECK (geo_type IN ('state', 'nation')),
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'unmapped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, geo_id),
    CONSTRAINT ahrq_meps_ic_place_resolved_has_key CHECK (
        geography_status <> 'resolved' OR geo_sk IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS ahrq_meps_ic_place_run_idx
    ON silver_ahrq_meps_ic.figure_place (run_id);

-- Files the parser refused whole, and why.
CREATE TABLE IF NOT EXISTS silver_ahrq_meps_ic.quarantine (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, error_code)
);

-- One figure per measure, place, survey year and capture, with AHRQ's own text
-- and the standard error it states.
CREATE TABLE IF NOT EXISTS silver_ahrq_meps_ic.fact_figure (
    metric_key TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    survey_year INTEGER NOT NULL,
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    geo_sk BIGINT NOT NULL REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geo_type TEXT NOT NULL CHECK (geo_type IN ('state', 'nation')),
    geography_status TEXT NOT NULL CHECK (geography_status = 'resolved'),
    value NUMERIC,
    value_source TEXT,
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'missing')),
    missing_reason TEXT CHECK (missing_reason IN ('suppressed', 'not_shown_separately')),
    standard_error NUMERIC CHECK (standard_error >= 0),
    standard_error_source TEXT,
    footnote TEXT,
    retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_key, geo_id, survey_year, capture_id),
    CONSTRAINT ahrq_meps_ic_fact_valid_value_present CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT ahrq_meps_ic_fact_missing_value_absent CHECK (
        value_status <> 'missing' OR (value IS NULL AND missing_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS ahrq_meps_ic_fact_run_idx
    ON silver_ahrq_meps_ic.fact_figure (run_id);
CREATE INDEX IF NOT EXISTS ahrq_meps_ic_fact_capture_idx
    ON silver_ahrq_meps_ic.fact_figure (capture_id);
