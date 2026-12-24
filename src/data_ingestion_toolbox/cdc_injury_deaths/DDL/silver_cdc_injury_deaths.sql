-- Control and silver relations for CDC's suicide, homicide and firearm
-- injury death figures (Mapping Injury, Overdose, and Violence). Applied by
-- the bootstrap manifest in the `silver` phase and re-applied by the
-- `cdc_injury_deaths_ingest` DAG's `ensure_cdc_injury_deaths_schema` task.
-- Every statement is rerun-safe.

CREATE SCHEMA IF NOT EXISTS silver_cdc_injury_deaths;

CREATE SCHEMA IF NOT EXISTS gold_cdc_injury_deaths;

-- One run per read of one dataset (county, state or nation): the view
-- document first, then every page of rows in row-id order.
CREATE TABLE IF NOT EXISTS control.cdc_injury_deaths_snapshot (
    run_id UUID PRIMARY KEY REFERENCES control.ingestion_run(run_id),
    dataset_level TEXT NOT NULL CHECK (dataset_level IN ('county', 'state', 'nation')),
    dataset_id TEXT NOT NULL CHECK (dataset_id ~ '^[a-z0-9]{4}-[a-z0-9]{4}$'),
    view_capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    -- The dataset's own `rowsUpdatedAt` (seconds since 1970) when read.
    rows_updated_at BIGINT NOT NULL,
    page_count INTEGER NOT NULL DEFAULT 0 CHECK (page_count >= 0),
    row_count INTEGER NOT NULL DEFAULT 0 CHECK (row_count >= 0),
    -- Drug overdose rows: in the file, not asked for.
    set_aside_count INTEGER NOT NULL DEFAULT 0 CHECK (set_aside_count >= 0),
    -- Figures read (two per row read), and of those the ones new or changed
    -- since the newest published figure, which are the ones stored.
    figure_count INTEGER NOT NULL DEFAULT 0 CHECK (figure_count >= 0),
    stored_count INTEGER NOT NULL DEFAULT 0 CHECK (stored_count >= 0),
    -- `unchanged`: the dataset's rowsUpdatedAt and the parser contract equal
    -- the last published read, so no page is asked for.
    status TEXT NOT NULL CONSTRAINT cdc_injury_deaths_snapshot_status_check
        CHECK (status IN ('capturing', 'captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    parser_contract TEXT NOT NULL,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT cdc_injury_deaths_snapshot_published_has_time CHECK (status <> 'published' OR published_at IS NOT NULL),
    CONSTRAINT cdc_injury_deaths_snapshot_stored_within_read CHECK (stored_count <= figure_count)
);

CREATE INDEX IF NOT EXISTS cdc_injury_deaths_snapshot_level_idx
    ON control.cdc_injury_deaths_snapshot (dataset_level, status, created_at);

-- Every page of a read, in order, each its own committed capture.
CREATE TABLE IF NOT EXISTS control.cdc_injury_deaths_page (
    run_id UUID NOT NULL REFERENCES control.cdc_injury_deaths_snapshot(run_id),
    page_number INTEGER NOT NULL CHECK (page_number >= 0),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, page_number)
);

CREATE INDEX IF NOT EXISTS cdc_injury_deaths_page_capture_idx
    ON control.cdc_injury_deaths_page (capture_id);

-- Every place a read names. A place the shared geography lacks stays
-- unmapped and its figures are not stored (the captured pages still hold them).
CREATE TABLE IF NOT EXISTS silver_cdc_injury_deaths.figure_place (
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    geo_id TEXT NOT NULL,
    geo_type TEXT NOT NULL CHECK (geo_type IN ('county', 'state', 'nation')),
    source_geo_code TEXT NOT NULL,
    place_name TEXT NOT NULL,
    geo_sk BIGINT REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'unmapped')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, geo_id),
    CONSTRAINT cdc_injury_deaths_place_resolved_has_key CHECK (
        geography_status <> 'resolved' OR geo_sk IS NOT NULL
    )
);

-- Reads the parser refused whole, and why.
CREATE TABLE IF NOT EXISTS silver_cdc_injury_deaths.quarantine (
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, error_code)
);

-- One figure (a count or a rate) per intent, place and period, stored by the
-- read that first published it or changed it; a later read that repeats it
-- stores nothing (CHURN RULE). CDC's own text is kept beside the number.
CREATE TABLE IF NOT EXISTS silver_cdc_injury_deaths.fact_figure (
    metric_key TEXT NOT NULL,
    geo_id TEXT NOT NULL,
    period_type TEXT NOT NULL CHECK (period_type IN ('year', 'month', 'trailing_12_months')),
    period_start DATE NOT NULL,
    period_end DATE NOT NULL,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    -- The page the row was read from.
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_id TEXT NOT NULL,
    geo_sk BIGINT NOT NULL REFERENCES silver_ref.dim_geo_entity(geo_sk),
    geo_type TEXT NOT NULL CHECK (geo_type IN ('county', 'state', 'nation')),
    geography_status TEXT NOT NULL CHECK (geography_status = 'resolved'),
    value NUMERIC CHECK (value >= 0),
    value_source TEXT NOT NULL,
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'missing')),
    missing_reason TEXT CHECK (missing_reason IN ('suppressed', 'range_only', 'modeled', 'unstable')),
    data_as_of DATE NOT NULL,
    period_label TEXT,
    retrieved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (metric_key, geo_id, period_type, period_start, period_end, run_id),
    CONSTRAINT cdc_injury_deaths_fact_period_order CHECK (period_end >= period_start),
    CONSTRAINT cdc_injury_deaths_fact_valid_value_present CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT cdc_injury_deaths_fact_valid_has_no_reason CHECK (value_status <> 'valid' OR missing_reason IS NULL),
    CONSTRAINT cdc_injury_deaths_fact_missing_value_absent CHECK (
        value_status <> 'missing' OR (value IS NULL AND missing_reason IS NOT NULL)
    ),
    -- A modeled rate carries no number, not even as text: only CDC's flag.
    CONSTRAINT cdc_injury_deaths_fact_modeled_not_carried CHECK (
        missing_reason IS DISTINCT FROM 'modeled'
        OR (value IS NULL AND value_source = 'rate_m=1')
    )
);

CREATE INDEX IF NOT EXISTS cdc_injury_deaths_fact_run_idx
    ON silver_cdc_injury_deaths.fact_figure (run_id);
CREATE INDEX IF NOT EXISTS cdc_injury_deaths_fact_capture_idx
    ON silver_cdc_injury_deaths.fact_figure (capture_id);
-- Place-page reads: one place's figures (prevention list).
CREATE INDEX IF NOT EXISTS cdc_injury_deaths_fact_metric_geo_idx
    ON silver_cdc_injury_deaths.fact_figure (metric_key, geo_id);
CREATE INDEX IF NOT EXISTS cdc_injury_deaths_fact_geo_idx
    ON silver_cdc_injury_deaths.fact_figure (geo_id);
