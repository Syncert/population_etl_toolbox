-- Control and silver relations for household debt from the New York Fed's
-- Household Debt and Credit workbooks (household-debt). Applied by the
-- bootstrap manifest in the `silver` phase and re-applied by the
-- `nyfed_hhdc_ingest` DAG's `ensure_nyfed_hhdc_schema` task. Every statement
-- is rerun-safe.

CREATE SCHEMA IF NOT EXISTS silver_nyfed_hhdc;

CREATE SCHEMA IF NOT EXISTS gold_nyfed_hhdc;

-- One run per captured workbook: a quarter's report (`report`, `2026Q3`) or
-- the state workbook (`state`, `current`), whose one address is replaced
-- each year.
CREATE TABLE IF NOT EXISTS control.nyfed_hhdc_file (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    file_scope TEXT NOT NULL CHECK (file_scope IN ('report', 'state')),
    release_label TEXT NOT NULL CONSTRAINT nyfed_hhdc_file_release_check CHECK (
        (file_scope = 'report' AND release_label ~ '^[0-9]{4}Q[1-4]$')
        OR (file_scope = 'state' AND release_label = 'current')
    ),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    -- The edition as the file names it, and the year of its copyright notice.
    edition TEXT,
    edition_year INTEGER CHECK (edition_year BETWEEN 2003 AND 2100),
    place_count INTEGER NOT NULL DEFAULT 0 CHECK (place_count >= 0),
    figure_count INTEGER NOT NULL DEFAULT 0 CHECK (figure_count >= 0),
    -- `unchanged`: the bytes repeat the file's last published capture, so the
    -- read is recorded and replays nothing (utility/unchanged.py).
    status TEXT NOT NULL CONSTRAINT nyfed_hhdc_file_status_check
        CHECK (status IN ('captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT nyfed_hhdc_file_published_has_time CHECK (status <> 'published' OR published_at IS NOT NULL),
    CONSTRAINT nyfed_hhdc_file_published_has_edition CHECK (
        status <> 'published' OR (edition IS NOT NULL AND edition_year IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS nyfed_hhdc_file_capture_idx
    ON control.nyfed_hhdc_file (capture_id);
CREATE INDEX IF NOT EXISTS nyfed_hhdc_file_release_idx
    ON control.nyfed_hhdc_file (file_scope, release_label, status);

-- Every place a file covers. A place the shared geography lacks stays
-- unplaced and its figures are not stored (the captured file still holds them).
CREATE TABLE IF NOT EXISTS silver_nyfed_hhdc.figure_place (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    geo_id TEXT NOT NULL,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    place_code TEXT NOT NULL,
    geo_type TEXT NOT NULL CHECK (geo_type IN ('state', 'nation')),
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'unmapped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, geo_id),
    CONSTRAINT nyfed_hhdc_place_resolved_has_key CHECK (
        geography_status <> 'resolved' OR geo_sk IS NOT NULL
    )
);

CREATE INDEX IF NOT EXISTS nyfed_hhdc_place_run_idx
    ON silver_nyfed_hhdc.figure_place (run_id);

-- Files the parser refused whole, and why.
CREATE TABLE IF NOT EXISTS silver_nyfed_hhdc.quarantine (
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (capture_id, error_code)
);

-- One figure per measure, place, quarter and capture, with the file's own text.
CREATE TABLE IF NOT EXISTS silver_nyfed_hhdc.fact_figure (
    metric_key TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    period_year INTEGER NOT NULL CHECK (period_year BETWEEN 2003 AND 2100),
    period_quarter SMALLINT NOT NULL CHECK (period_quarter BETWEEN 1 AND 4),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    geo_sk BIGINT NOT NULL REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geo_type TEXT NOT NULL CHECK (geo_type IN ('state', 'nation')),
    geography_status TEXT NOT NULL CHECK (geography_status = 'resolved'),
    value NUMERIC,
    value_source TEXT,
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'missing')),
    missing_reason TEXT CHECK (missing_reason IN ('not_published')),
    retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_key, geo_id, period_year, period_quarter, capture_id),
    CONSTRAINT nyfed_hhdc_fact_valid_value_present CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT nyfed_hhdc_fact_missing_value_absent CHECK (
        value_status <> 'missing' OR (value IS NULL AND missing_reason IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS nyfed_hhdc_fact_run_idx
    ON silver_nyfed_hhdc.fact_figure (run_id);
CREATE INDEX IF NOT EXISTS nyfed_hhdc_fact_capture_idx
    ON silver_nyfed_hhdc.fact_figure (capture_id);
