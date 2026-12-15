-- raw_bls.sql
-- BLS source metadata. Immutable responses live in raw_capture and parsed
-- observations live in silver_bls.observation_revision.

CREATE SCHEMA IF NOT EXISTS raw_bls;

-- -----------------------------
-- Dataset/program availability table
-- -----------------------------
CREATE TABLE IF NOT EXISTS raw_bls.bls_datasets (
    program          TEXT NOT NULL,             -- 'laus', 'ces', ...
    year             INTEGER NOT NULL,

    title            TEXT,
    is_available     BOOLEAN NOT NULL DEFAULT TRUE,

    first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_checked_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_ingested_at TIMESTAMPTZ,

    PRIMARY KEY (program, year)
);

-- -----------------------------
-- 3) Series metadata table
-- -----------------------------
CREATE TABLE IF NOT EXISTS raw_bls.bls_series (
    program          TEXT NOT NULL,
    series_id        TEXT NOT NULL,

    -- Common descriptive fields (store what you can)
    title            TEXT,
    seasonal         TEXT,
    measure          TEXT,
    area_code        TEXT,                      -- if applicable
    area_text        TEXT,                      -- if applicable

    raw_metadata     JSONB,                     -- store the raw series metadata payload if you want

    first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_checked_at  TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (program, series_id)
);

CREATE INDEX IF NOT EXISTS bls_series_program_idx
    ON raw_bls.bls_series (program);

-- -----------------------------

-- -----------------------------
-- When each BLS list was last refreshed (ADR-0015)
-- -----------------------------
-- download.bls.gov refuses the scheduler for stretches, and the loaders then
-- keep the list already stored. A kept list is true to source but dated;
-- this table records when each list last refreshed, and since when it has
-- been refused, so DQ-BLS-010 can warn once a list goes six months without
-- a refresh. One row per list: a heartbeat, not a fact table. A list the
-- owner downloaded by hand (manual_downloads/bls/) is `manual`, dated by the
-- file's modified time, so the warning asks for a fresh download.
CREATE TABLE IF NOT EXISTS raw_bls.bls_list_refresh (
    list_name          TEXT PRIMARY KEY
                       CHECK (list_name ~ '^[a-z]{2}\.(series|area)$'),
    refreshed_via      TEXT CHECK (refreshed_via IN ('download', 'api_catalog', 'manual')),
    last_refreshed_at  TIMESTAMPTZ,
    refused_since      TIMESTAMPTZ,
    last_refusal       TEXT,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (last_refreshed_at IS NOT NULL OR refused_since IS NOT NULL)
);
