-- Control and silver relations for the American Time Use Survey series
-- (american-time-use). Applied by the bootstrap manifest in the `silver`
-- phase and re-applied by the `bls_atus_ingest` DAG's `ensure_bls_atus_schema`
-- task. Every statement is rerun-safe.

CREATE SCHEMA IF NOT EXISTS silver_bls_atus;

CREATE SCHEMA IF NOT EXISTS gold_bls_atus;

-- One run per API request: up to 50 series over one 20-year window.
CREATE TABLE IF NOT EXISTS control.bls_atus_request (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    window_start INTEGER NOT NULL CHECK (window_start BETWEEN 2003 AND 2100),
    window_end INTEGER NOT NULL CHECK (window_end >= window_start),
    batch_no INTEGER NOT NULL CHECK (batch_no >= 1),
    -- The series the request asked for, and their digest: the replay reads
    -- these, never the registry as it stands later.
    series_digest TEXT NOT NULL CHECK (series_digest ~ '^[0-9a-f]{16}$'),
    series_ids TEXT[] NOT NULL CHECK (CARDINALITY(series_ids) BETWEEN 1 AND 50),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    series_count INTEGER NOT NULL DEFAULT 0 CHECK (series_count >= 0),
    figure_count INTEGER NOT NULL DEFAULT 0 CHECK (figure_count >= 0),
    -- `unchanged`: the bytes repeat the request's last published capture, so
    -- the read is recorded and replays nothing (utility/unchanged.py).
    status TEXT NOT NULL CONSTRAINT bls_atus_request_status_check
        CHECK (status IN ('captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT bls_atus_request_published_has_time CHECK (status <> 'published' OR published_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS bls_atus_request_capture_idx
    ON control.bls_atus_request (capture_id);
CREATE INDEX IF NOT EXISTS bls_atus_request_slice_idx
    ON control.bls_atus_request (window_start, batch_no, series_digest, status);

-- What BLS's catalog says each series measures, per captured answer.
CREATE TABLE IF NOT EXISTS silver_bls_atus.series_catalog (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    series_id TEXT NOT NULL CHECK (series_id ~ '^TU[A-Z0-9]+$'),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    series_title TEXT NOT NULL,
    measure_data_type TEXT,
    catalog JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, series_id)
);

CREATE INDEX IF NOT EXISTS bls_atus_catalog_run_idx
    ON silver_bls_atus.series_catalog (run_id);

-- Answers the parser refused whole, and why.
CREATE TABLE IF NOT EXISTS silver_bls_atus.quarantine (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, error_code)
);

-- One national annual estimate per series, year and capture, with BLS's own
-- text and footnote. The survey publishes no state or local estimates.
CREATE TABLE IF NOT EXISTS silver_bls_atus.fact_figure (
    series_id TEXT NOT NULL,
    year INTEGER NOT NULL CHECK (year BETWEEN 2003 AND 2100),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    geo_id TEXT NOT NULL CHECK (geo_id = 'us:1'),
    geo_sk BIGINT NOT NULL REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geo_type TEXT NOT NULL CHECK (geo_type = 'nation'),
    geography_status TEXT NOT NULL CHECK (geography_status = 'resolved'),
    value NUMERIC,
    value_source TEXT,
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'missing')),
    missing_reason TEXT CHECK (missing_reason IN ('not_published')),
    footnote TEXT,
    retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (series_id, year, capture_id),
    CONSTRAINT bls_atus_fact_valid_value_present CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT bls_atus_fact_missing_value_absent CHECK (
        value_status <> 'missing' OR (value IS NULL AND missing_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS bls_atus_fact_run_idx
    ON silver_bls_atus.fact_figure (run_id);
CREATE INDEX IF NOT EXISTS bls_atus_fact_capture_idx
    ON silver_bls_atus.fact_figure (capture_id);
