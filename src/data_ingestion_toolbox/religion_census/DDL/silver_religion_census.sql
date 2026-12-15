-- Control, silver and lineage tables for the religious congregations and
-- membership studies, 1952-2020 (religious-congregations-and-membership).
-- Applied by the bootstrap manifest in the `silver` phase and re-applied by
-- the DAG's `ensure_religion_census_schema` task.

CREATE SCHEMA IF NOT EXISTS control;
CREATE SCHEMA IF NOT EXISTS silver_religion_census;

-- One read of every registered study file. A release whose files all repeat
-- the published release's bytes (under the same parser contract) is
-- `unchanged` and replays nothing.
CREATE TABLE IF NOT EXISTS control.religion_census_release (
    release_id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    area_row_count INTEGER NOT NULL DEFAULT 0 CHECK (area_row_count >= 0),
    figure_count INTEGER NOT NULL DEFAULT 0 CHECK (figure_count >= 0),
    changed_value_count INTEGER NOT NULL DEFAULT 0 CHECK (changed_value_count >= 0),
    status TEXT NOT NULL CHECK (status IN ('capturing', 'failed', 'captured', 'unchanged', 'silver_ready', 'quarantined', 'published')),
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT religion_census_release_published_has_time
        CHECK (status <> 'published' OR published_at IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS religion_census_release_status_idx
    ON control.religion_census_release (status, created_at);

-- One captured file per release: an ARDA Stata file, its codebook, or an
-- ASARB workbook.
CREATE TABLE IF NOT EXISTS control.religion_census_file (
    release_id UUID NOT NULL REFERENCES control.religion_census_release(release_id),
    file_key TEXT NOT NULL,
    study_key TEXT NOT NULL,
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    payload_checksum TEXT NOT NULL CHECK (payload_checksum ~ '^[0-9a-f]{64}$'),
    text_encoding TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (release_id, file_key)
);

CREATE INDEX IF NOT EXISTS religion_census_file_capture_idx
    ON control.religion_census_file (capture_id);

-- The registered figures, written from `religion_census.registry`.
CREATE TABLE IF NOT EXISTS silver_religion_census.dim_measure (
    measure_id TEXT PRIMARY KEY,
    measure_label TEXT NOT NULL,
    unit TEXT NOT NULL,
    basis TEXT NOT NULL,
    parser_contract_version TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Each registered study: its year, publisher, who took part, and whether its
-- figures may be served (`served`) or are kept for analysis only until the
-- publisher's permission is recorded (`awaiting_permission`).
CREATE TABLE IF NOT EXISTS silver_religion_census.study (
    study_key TEXT PRIMARY KEY,
    study_year SMALLINT NOT NULL CHECK (study_year BETWEEN 1900 AND 2100),
    title TEXT NOT NULL,
    publisher TEXT NOT NULL,
    publication TEXT NOT NULL CHECK (publication IN ('served', 'awaiting_permission')),
    participation_note TEXT NOT NULL,
    group_count INTEGER,
    adherent_group_count INTEGER,
    parser_contract_version TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Each group a study names, as that study names it. Groups are not matched
-- across studies. `all` is the study's own total of every reporting group.
CREATE TABLE IF NOT EXISTS silver_religion_census.study_group (
    study_key TEXT NOT NULL REFERENCES silver_religion_census.study(study_key),
    group_key TEXT NOT NULL,
    group_label TEXT NOT NULL,
    group_kind TEXT NOT NULL CHECK (group_kind IN ('all', 'family', 'body')),
    group_note TEXT,
    denomination_code TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (study_key, group_key)
);

-- Each area a study reports, placed on the shared geography by its FIPS
-- code. `unmapped` keeps an area the shared geography lacks (a county since
-- merged or renamed); its figures are still served on its published code.
CREATE TABLE IF NOT EXISTS silver_religion_census.area (
    study_key TEXT NOT NULL REFERENCES silver_religion_census.study(study_key),
    geo_level TEXT NOT NULL CHECK (geo_level IN ('nation', 'state', 'county')),
    source_area TEXT NOT NULL,
    area_name TEXT,
    geo_id TEXT NOT NULL,
    geography_status TEXT NOT NULL CHECK (geography_status IN ('resolved', 'unmapped')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (study_key, geo_level, source_area)
);

CREATE TABLE IF NOT EXISTS silver_religion_census.quarantine (
    quarantine_sk BIGSERIAL PRIMARY KEY,
    release_id UUID NOT NULL REFERENCES control.religion_census_release(release_id),
    run_id UUID NOT NULL REFERENCES control.ingestion_run(run_id),
    study_key TEXT NOT NULL,
    file_key TEXT NOT NULL,
    source_row_index INTEGER NOT NULL CHECK (source_row_index >= 0),
    error_code TEXT NOT NULL,
    error_summary TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (release_id, file_key, source_row_index, error_code)
);

-- One row per study, area, group and figure for each release in which the
-- published text first appeared or changed (CHURN RULE). `valid` with its
-- value; `not_reported` where the group published no such figure for the
-- area (a 2020 group that reported congregations only).
CREATE TABLE IF NOT EXISTS silver_religion_census.figure (
    study_key TEXT NOT NULL,
    geo_level TEXT NOT NULL,
    source_area TEXT NOT NULL,
    group_key TEXT NOT NULL,
    measure_id TEXT NOT NULL REFERENCES silver_religion_census.dim_measure(measure_id),
    release_id UUID NOT NULL REFERENCES control.religion_census_release(release_id),
    capture_id UUID NOT NULL REFERENCES raw_capture.response_capture(capture_id),
    source_row_index INTEGER NOT NULL CHECK (source_row_index > 0),
    source_variable TEXT NOT NULL,
    value_source TEXT,
    value NUMERIC CHECK (value >= 0),
    value_status TEXT NOT NULL CHECK (value_status IN ('valid', 'not_reported')),
    PRIMARY KEY (study_key, geo_level, source_area, group_key, measure_id, release_id),
    FOREIGN KEY (study_key, group_key)
        REFERENCES silver_religion_census.study_group(study_key, group_key),
    FOREIGN KEY (study_key, geo_level, source_area)
        REFERENCES silver_religion_census.area(study_key, geo_level, source_area),
    CONSTRAINT religion_census_figure_valid_value_present
        CHECK (value_status <> 'valid' OR value IS NOT NULL),
    CONSTRAINT religion_census_figure_other_value_absent
        CHECK (value_status = 'valid' OR value IS NULL)
);

CREATE INDEX IF NOT EXISTS religion_census_figure_capture_idx
    ON silver_religion_census.figure (capture_id);
CREATE INDEX IF NOT EXISTS religion_census_figure_release_idx
    ON silver_religion_census.figure (release_id);
CREATE INDEX IF NOT EXISTS religion_census_figure_measure_idx
    ON silver_religion_census.figure (measure_id, group_key);
CREATE INDEX IF NOT EXISTS religion_census_area_geo_idx
    ON silver_religion_census.area (geo_id);

COMMENT ON TABLE silver_religion_census.figure IS
    'Religious congregations and membership studies 1952-2020: each group''s congregations, members and adherents by county, state and (2020) nation, as each study published them, one row per figure per release in which it first appeared or changed.';
