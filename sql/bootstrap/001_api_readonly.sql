-- The public analytical serving role: what the API and Martin may read.
--
-- ETL continues to connect as the warehouse owner; `api_reader` receives
-- SELECT on the gold schemas and nothing anywhere else.
--
-- Applied twice in a warehouse's life and then on every deploy: first by the
-- Compose initdb mount, before any gold schema exists, and again as the last
-- manifest asset (`api-readonly-grants`), which `apply_warehouse_manifest
-- --only-flagged` re-applies whatever the ledger says. A schema created after
-- the first pass is granted by the second; without it `/public-money` and
-- `/governor-terms` answered 503 on OFFICE_LAB on 2026-11-06 because
-- `gold_elections`, `gold_census_govfin` and `gold_irs_soi` were created
-- after this file last ran. This file is the one
-- statement of that policy -- `scripts/provision_api_readonly.py` applies it
-- rather than repeating it, because two copies of a privilege policy drift and
-- the copy that drifts is the one nobody reads.
--
-- Nothing here names a database or an owning role. Both are derived, for the
-- reason `002_app_api.sql` gives beside its own `current_database()`: one
-- reviewed bootstrap has to serve the Compose stack, an externally hosted
-- deployment whose owner is `airflow_admin` and whose database is named per
-- deployment, and the disposable test database. A literal `population_etl` or
-- `analytics` here is a file that cannot be applied to two of those three, and
-- that is what made the second copy necessary.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'api_reader') THEN
        -- A login role with a placeholder secret. Deployments set a real one
        -- through `scripts/provision_api_readonly.py`, which owns password
        -- handling; this exists so the Compose stack and the disposable test
        -- database come up without one.
        CREATE ROLE api_reader LOGIN PASSWORD 'api_reader';
    END IF;
END
$$;

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO api_reader', current_database()
    );
END
$$;

-- Belt and braces beside the grants below: even if a future schema is added to
-- the list and a write privilege is granted by mistake, this role's sessions
-- cannot write.
--
-- Guarded, because this file is re-applied on every deploy (the manifest's
-- `api-readonly-grants` asset) and `ALTER ROLE` needs a privilege the
-- warehouse owner of an externally hosted deployment may not hold; once the
-- setting is there, there is nothing to alter.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
          FROM pg_catalog.pg_db_role_setting AS setting
          JOIN pg_catalog.pg_roles AS role ON role.oid = setting.setrole
         WHERE role.rolname = 'api_reader'
           AND setting.setdatabase = 0
           AND 'default_transaction_read_only=on' = ANY (setting.setconfig)
    ) THEN
        ALTER ROLE api_reader SET default_transaction_read_only = on;
    END IF;
END
$$;

-- `gold` is created here because the contract views live in it and the role
-- must be able to see the schema before anything is granted in it. It is owned
-- by whoever owns this database -- the ETL identity, whatever it is called in
-- this deployment.
DO $$
DECLARE
    _owner TEXT := (
        SELECT pg_catalog.pg_get_userbyid(datdba)
          FROM pg_catalog.pg_database
         WHERE datname = current_database()
    );
BEGIN
    EXECUTE format('CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION %I', _owner);
END
$$;

-- The schema list is the policy. Everything the API and Martin may read is
-- named here and nowhere else; a relation outside these schemas is one the
-- serving role cannot reach, which is what
-- `tests/integration/database/test_api_reader_privileges.py` asserts in both
-- directions.
DO $$
DECLARE
    _schema TEXT;
    _owner TEXT := (
        SELECT pg_catalog.pg_get_userbyid(datdba)
          FROM pg_catalog.pg_database
         WHERE datname = current_database()
    );
BEGIN
    FOREACH _schema IN ARRAY ARRAY[
        'gold', 'gold_glossary', 'gold_bea', 'gold_bls', 'gold_bls_qcew',
        'gold_cdc', 'gold_census', 'gold_census_bps', 'gold_census_cbp',
        'gold_census_govfin',
        'gold_census_decennial', 'gold_cms_ltc', 'gold_cms_marketplace', 'gold_ahrq_meps_ic', 'gold_bls_atus', 'gold_nyfed_hhdc', 'gold_cdc_injury_deaths', 'gold_nces_ipeds', 'gold_hhs_hospital_capacity', 'gold_cdc_covid_cases', 'gold_cdc_ilinet', 'gold_vehicle_registrations', 'gold_religion_census', 'gold_census_lodes', 'gold_census_sae', 'gold_dol_childcare', 'gold_eia', 'gold_elections',
        'gold_epa_aqs',
        'gold_fbi', 'gold_fcc_bdc', 'gold_fema_nri', 'gold_fhfa_hpi',
        'gold_fred', 'gold_hud_fmr_il', 'gold_irs_migration', 'gold_irs_soi', 'gold_nass',
        'gold_nces_ccd', 'gold_noaa_climdiv', 'gold_noaa_normals', 'gold_noaa_storm_events', 'gold_pep', 'gold_treasury_mts', 'gold_usaspending', 'gold_usda_ers'
    ]
    LOOP
        IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = _schema) THEN
            EXECUTE format('GRANT USAGE ON SCHEMA %I TO api_reader', _schema);
            EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO api_reader', _schema);
            EXECUTE format('GRANT SELECT ON ALL SEQUENCES IN SCHEMA %I TO api_reader', _schema);
            -- Default privileges are recorded per granting role, so they must
            -- name the identity that will create the relations. That is this
            -- database's owner, derived rather than assumed: recorded against
            -- the wrong role they apply to nothing, silently, and the next
            -- relation a transform creates is unreadable by the API.
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO api_reader',
                _owner, _schema
            );
            EXECUTE format(
                'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON SEQUENCES TO api_reader',
                _owner, _schema
            );
        END IF;
    END LOOP;
END
$$;
