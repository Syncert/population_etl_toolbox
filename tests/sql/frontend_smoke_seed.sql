-- Seed for the frontend live-stack smoke tier: one measure per served source.
--
-- What the tier does with this seed. `live-stack.smoke.test.js` discovers the
-- deployment's sources from `/catalog/capabilities`, asks each one's catalog
-- for its current metrics, and requires every one of them to answer rows
-- through whichever access shape the explorer's own
-- `buildLatestObservationRequest` selects. Against this seed every source
-- resolves to the neutral `/observations` resource, because every source
-- declares it; a source falling back to its source-scoped `latest` pair is
-- legitimate but is now the exception, and a silent drift back to it is one
-- of the things the tier watches for. What it is checking is the client's
-- reading of a real deployment, which no fixture can establish.
--
-- Why this file grew. It used to publish exactly one ACS measure for one
-- county, so that loop iterated one metric of one source and the tier's own
-- summary line -- "every active catalog metric answers" -- described a check
-- over a seventh of the surface it names. Six of the seven registered sources
-- could have stopped answering entirely with this tier green: the neutral
-- dispatch's three identity strategies, the stratified envelopes, and the
-- grain vocabularies of CDC, FBI UCR and USDA NASS were all unexercised.
--
-- Three rules this file keeps, each of which has a way of going wrong:
--
-- 1. THE CATALOG ROWS ARE NOT WRITTEN HERE. Every one is selected from the
--    source's own `gold_<source>.metric_publisher` view at the bottom of this
--    file, composed exactly as `glossary/harvest.py` composes it
--    (`source_code || ':' || source_object_key`). A hand-written catalog row
--    carries a hand-written `physical_lineage`, and that is the field the
--    neutral resource resolves a metric's serving rows through: a fixture
--    spelling it independently of the publisher keeps testing whatever shape
--    was true the day it was written, which is the class of drift ARC-005 and
--    DB-034 both ended. Seed the data; let the publisher say what it means.
--
-- 2. ONLY A SOURCE WITH NO COUNTY MAY DECLARE THE `STATE` GRAIN. `spatialGrains` returns
--    ['STATE', 'COUNTY'] in that order -- the tile layer publishes both
--    attribution fields -- and the tier's tile-join test walks those grains
--    and picks the first source publishing any metric at one. The Martin seed
--    draws a single county polygon (Dane County, `state:55|county:025`) and no
--    state, so a measure advertising STATE would be chosen, decode zero
--    features, and fail a test about geography joins for a reason that is
--    purely about this seed. County-grain measures here all use that county's
--    `geo_id` for the same reason: the join must be on a real shared
--    geography, not on two fixtures agreeing.
--    The one exception is EIA, which publishes no county at all: Wisconsin is
--    seeded as a state with a polygon around the county (below), so its
--    state row joins a real STATE feature.
--
-- 3. EVERY VALUE IS DETERMINISTIC. Fixed uuids, fixed far-future dates, no
--    `NOW()`. DB-039 records why: a `NOW()` in this file made the seed encode
--    a release date unrelated to the row's ingestion, a state the refresh can
--    no longer produce, and made two runs of the same seed differ.
--
-- The far-future period (2094-2098) keeps these rows sorting after anything a
-- real ingestion could publish into the same relations.

-- ---------------------------------------------------------------------------
-- Shared: the geography identity, and one capture graph per source.
-- ---------------------------------------------------------------------------

-- The Martin seed publishes Dane County into `gold_glossary.dim_geo_latest`
-- but not into the silver identity, and Census PEP's fact table requires a
-- resolved row to carry a real `geo_sk`. Seeded here so the one county this
-- deployment can draw is a geography every layer agrees exists.
INSERT INTO silver_ref.dim_geo_entity (
    geo_id, geo_type, census_geoid, state_fips, county_fips,
    first_seen_version, last_seen_version
) VALUES (
    'state:55|county:025', 'county', '55025', '55', '025', 2098, 2098
) ON CONFLICT (geo_id) DO NOTHING;

-- Wisconsin itself, for a source that publishes no county (EIA's weekly
-- gasoline prices are by state, PADD, city and nation). The polygon is the
-- county's box grown a little, so the state contains the county and the tile
-- layer has a STATE feature to join a state-grain measure against.
INSERT INTO silver_ref.dim_geo_entity (
    geo_id, geo_type, census_geoid, state_fips, first_seen_version,
    last_seen_version
) VALUES (
    'state:55', 'state', '55', '55', 2098, 2098
) ON CONFLICT (geo_id) DO NOTHING;

INSERT INTO gold_glossary.dim_geo_latest (
    geo_id, geo_level, state_fips, state_name, latitude, longitude, geo_geom
) VALUES (
    'state:55', 'STATE', '55', 'Wisconsin', 44.5, -89.5,
    ST_Multi(ST_GeomFromText(
        'POLYGON((-90.00 42.50,-88.80 42.50,-88.80 43.60,-90.00 43.60,-90.00 42.50))',
        4326
    ))
) ON CONFLICT (geo_id) DO NOTHING;

-- One run/request/capture chain per source that records provenance on its
-- facts. The uuids are fixed and obviously synthetic: every capture-first
-- relation below carries a foreign key into this graph, and a fixture that
-- invented a run id would be citing an ingestion that never happened.
INSERT INTO control.ingestion_run (run_id, source_code, status) VALUES
    ('00000000-0000-4000-8000-000000000cdc', 'CDC', 'success'),
    ('00000000-0000-4000-8000-000000000fb1', 'FBI_UCR', 'success'),
    ('00000000-0000-4000-8000-000000000a55', 'USDA_NASS', 'success'),
    ('00000000-0000-4000-8000-000000000e70', 'CENSUS_PEP', 'success'),
    ('00000000-0000-4000-8000-000000000bea', 'BEA', 'success'),
    ('00000000-0000-4000-8000-000000000b1c', 'BLS_QCEW', 'success'),
    ('00000000-0000-4000-8000-000000000b95', 'CENSUS_BPS', 'success'),
    ('00000000-0000-4000-8000-0000000005ae', 'CENSUS_SAIPE_SAHIE', 'success'),
    ('00000000-0000-4000-8000-00000000015c', 'IRS_MIGRATION', 'success'),
    ('00000000-0000-4000-8000-000000000e1a', 'EIA', 'success'),
    ('00000000-0000-4000-8000-000000000cb9', 'CENSUS_CBP', 'success'),
    ('00000000-0000-4000-8000-00000000010d', 'CENSUS_LODES', 'success'),
    ('00000000-0000-4000-8000-000000000e9a', 'EPA_AQS', 'success'),
    ('00000000-0000-4000-8000-0000000000aa', 'NOAA_NORMALS', 'success'),
    ('00000000-0000-4000-8000-000000000cd1', 'NOAA_CLIMDIV', 'success'),
    ('00000000-0000-4000-8000-00000000075a', 'TREASURY_MTS', 'success'),
    ('00000000-0000-4000-8000-0000000005a5', 'USASPENDING', 'success'),
    ('00000000-0000-4000-8000-0000000005e1', 'NOAA_STORM_EVENTS', 'success'),
    ('00000000-0000-4000-8000-000000000fcc', 'FCC_BDC', 'success'),
    ('00000000-0000-4000-8000-000000000fe1', 'FEMA_NRI', 'success'),
    ('00000000-0000-4000-8000-000000000e1e', 'ELECTIONS', 'success'),
    ('00000000-0000-4000-8000-0000000006f1', 'CENSUS_GOVFIN', 'success'),
    ('00000000-0000-4000-8000-000000000f4f', 'FHFA_HPI', 'success'),
    ('00000000-0000-4000-8000-000000000d0d', 'HUD_FMR_IL', 'success'),
    ('00000000-0000-4000-8000-000000000ce5', 'NCES_CCD', 'success'),
    ('00000000-0000-4000-8000-000000000e45', 'USDA_ERS', 'success'),
    ('00000000-0000-4000-8000-000000000501', 'IRS_SOI', 'success'),
    ('00000000-0000-4000-8000-000000000ca5', 'CMS_MARKETPLACE', 'success'),
    ('00000000-0000-4000-8000-000000000ca6', 'AHRQ_MEPS_IC', 'success'),
    ('00000000-0000-4000-8000-00000000a705', 'BLS_ATUS', 'success'),
    ('00000000-0000-4000-8000-000000000dd1', 'NYFED_HHDC', 'success'),
    ('00000000-0000-4000-8000-000000000c1d', 'CDC_INJURY_DEATHS', 'success'),
    ('00000000-0000-4000-8000-000000000dc0', 'DOL_CHILDCARE', 'success'),
    ('00000000-0000-4000-8000-000000000dec', 'CENSUS_DECENNIAL', 'success'),
    ('00000000-0000-4000-8000-000000000c71', 'CMS_LTC', 'success'),
    ('00000000-0000-4000-8000-0000000001ed', 'NCES_IPEDS', 'success'),
    ('00000000-0000-4000-8000-00000000044b', 'HHS_HOSPITAL_CAPACITY', 'success'),
    ('00000000-0000-4000-8000-000000000c19', 'CDC_COVID_CASES', 'success'),
    ('00000000-0000-4000-8000-00000000f1e7', 'CDC_ILINET', 'success'),
    ('00000000-0000-4000-8000-000000000ec5', 'RELIGION_CENSUS', 'success'),
    ('00000000-0000-4000-8000-000000000e17', 'VEHICLE_REGISTRATIONS', 'success')
ON CONFLICT (run_id) DO NOTHING;

INSERT INTO raw_capture.payload_blob (payload_checksum, payload, payload_size)
VALUES ('44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', '\x7b7d'::BYTEA, 2)
ON CONFLICT (payload_checksum) DO NOTHING;

INSERT INTO control.ingestion_request (
    request_id, run_id, source_code, endpoint, request_parameters,
    request_fingerprint, status
) VALUES
    ('00000000-0000-4000-9000-000000000cdc', '00000000-0000-4000-8000-000000000cdc',
     'CDC', 'smoke://seed', '{}'::JSONB, 'a563afccf114b55950d2e24f6b196d55d0e63fb8937625f6f87c4e29e07a1d24', 'captured'),
    ('00000000-0000-4000-9000-000000000fb1', '00000000-0000-4000-8000-000000000fb1',
     'FBI_UCR', 'smoke://seed', '{}'::JSONB, '07735be126dc5d37c8091f510a48748544218be74b194484d721a4869d23654c', 'captured'),
    ('00000000-0000-4000-9000-000000000a55', '00000000-0000-4000-8000-000000000a55',
     'USDA_NASS', 'smoke://seed', '{}'::JSONB, 'd3210f3ccecd2dd1a0473c07b25b34fb0715c0654b7fc12a96768d3017719090', 'captured'),
    ('00000000-0000-4000-9000-000000000e70', '00000000-0000-4000-8000-000000000e70',
     'CENSUS_PEP', 'smoke://seed', '{}'::JSONB, '3f45d5d8b3eb1261ea67453de9821d7207c2c93db3965bb54a9f853a0073015a', 'captured'),
    ('00000000-0000-4000-9000-000000000bea', '00000000-0000-4000-8000-000000000bea',
     'BEA', 'smoke://seed', '{}'::JSONB, '70021e6443a882267a777f4fcb288121072a28e3c3fb1c2d11b25b4921ae167f', 'captured'),
    ('00000000-0000-4000-9000-000000000b1c', '00000000-0000-4000-8000-000000000b1c',
     'BLS_QCEW', 'smoke://seed', '{}'::JSONB, '172bff3668e0d4c3a201e34b7ea1d7340e9fb3d6c6135fef6410bdf9093d7afc', 'captured'),
    ('00000000-0000-4000-9000-000000000b95', '00000000-0000-4000-8000-000000000b95',
     'CENSUS_BPS', 'smoke://seed', '{}'::JSONB, '30627877c2451639215808defa3a3b0c4cd694c585d689849cb4043a7f6d9ed6', 'captured'),
    ('00000000-0000-4000-9000-0000000005ae', '00000000-0000-4000-8000-0000000005ae',
     'CENSUS_SAIPE_SAHIE', 'smoke://seed', '{}'::JSONB, 'd18e86b829892741b9042e06f5760490a423e7d1e3e447a145d821a0405f9d9c', 'captured'),
    ('00000000-0000-4000-9000-00000000015c', '00000000-0000-4000-8000-00000000015c',
     'IRS_MIGRATION', 'smoke://seed', '{}'::JSONB, 'aedef3c58968656b3f72cff6b2b82c475e7a2b68115b0693f74b09ef1eebb376', 'captured'),
    ('00000000-0000-4000-9000-000000000e1a', '00000000-0000-4000-8000-000000000e1a',
     'EIA', 'smoke://seed', '{}'::JSONB, '8447b6d38eee7a283fe6b223ff8dcb0db2edfab3a68f1ad98688d41cb6b5761c', 'captured'),
    ('00000000-0000-4000-9000-000000000cb9', '00000000-0000-4000-8000-000000000cb9',
     'CENSUS_CBP', 'smoke://seed', '{}'::JSONB, '144b212f4b341dba2dbac560053bbe034400e22d73b0645bf57ba10c2412bfd1', 'captured'),
    ('00000000-0000-4000-9000-00000000010d', '00000000-0000-4000-8000-00000000010d',
     'CENSUS_LODES', 'smoke://seed', '{}'::JSONB, '233c3cf1bc8f809c7efc13a8effbc7e6731dbb1ed773de6f7b20cfb7a7a6734e', 'captured'),
    ('00000000-0000-4000-9000-000000000e9a', '00000000-0000-4000-8000-000000000e9a',
     'EPA_AQS', 'smoke://seed', '{}'::JSONB, '867caaa54cc939c28f650c85e03bac20cd781d68037f65698b6061b0377a927f', 'captured'),
    ('00000000-0000-4000-9000-0000000000aa', '00000000-0000-4000-8000-0000000000aa',
     'NOAA_NORMALS', 'smoke://seed', '{}'::JSONB, '704e1b270076137d346303215f65e90f673f32938b0996e07c4b80f3f8d4acc4', 'captured'),
    ('00000000-0000-4000-9000-000000000cd1', '00000000-0000-4000-8000-000000000cd1',
     'NOAA_CLIMDIV', 'smoke://seed', '{}'::JSONB, 'b8fc3d25fa0dd97b2aad8365752f7ec1a3f6cb9d4442b92223637e3b3d6a8dd2', 'captured'),
    ('00000000-0000-4000-9000-00000000075a', '00000000-0000-4000-8000-00000000075a',
     'TREASURY_MTS', 'smoke://seed', '{}'::JSONB, 'fea5ec5e83f1121d5f5b6349684c02c22860e50f30724ea5e627df0e6f5edfa6', 'captured'),
    ('00000000-0000-4000-9000-0000000005a5', '00000000-0000-4000-8000-0000000005a5',
     'USASPENDING', 'smoke://seed', '{}'::JSONB, 'b69e7a8d84866c056fd4077433fb788fe92aca53d31093c1ba5847b1c9f0b93e', 'captured'),
    ('00000000-0000-4000-9000-0000000005e1', '00000000-0000-4000-8000-0000000005e1',
     'NOAA_STORM_EVENTS', 'smoke://seed', '{}'::JSONB, '230c6a6c4345a9b26b793deab0f1c9a61b7ce7d9670561465f7a1d702edf6153', 'captured'),
    ('00000000-0000-4000-9000-000000000fcc', '00000000-0000-4000-8000-000000000fcc',
     'FCC_BDC', 'smoke://seed', '{}'::JSONB, '8639ff5d5f7518dea854d19fc48d45e0cc1ced0bb63e230b2bf29fe6af0add6a', 'captured'),
    ('00000000-0000-4000-9000-000000000fe1', '00000000-0000-4000-8000-000000000fe1',
     'FEMA_NRI', 'smoke://seed', '{}'::JSONB, '3905b3189883473e55eb8e3576335c6c9f28854bb5b3ac4123168dcb3ec070c7', 'captured'),
    ('00000000-0000-4000-9000-000000000e1e', '00000000-0000-4000-8000-000000000e1e',
     'ELECTIONS', 'smoke://seed', '{}'::JSONB, '99b97623b9e580c7955bea51e0423fb422cdc761a0294e36a5a70e4fd3db5d47', 'captured'),
    ('00000000-0000-4000-9000-0000000006f1', '00000000-0000-4000-8000-0000000006f1',
     'CENSUS_GOVFIN', 'smoke://seed', '{}'::JSONB, '0d22fc01bcebc964591c62614b2c4e51ec6f5811014a45817ce6709b42902eb9', 'captured'),
    ('00000000-0000-4000-9000-000000000f4f', '00000000-0000-4000-8000-000000000f4f',
     'FHFA_HPI', 'smoke://seed', '{}'::JSONB, 'f2e7ee8ee51eca3509f4cfeb8fe40010dfd40869385e7de053b889d337e0c3cb', 'captured'),
    ('00000000-0000-4000-9000-000000000d0d', '00000000-0000-4000-8000-000000000d0d',
     'HUD_FMR_IL', 'smoke://seed', '{}'::JSONB, '866992fcfcf7a06d7c71f9bce906dfd29eb07ffecdaa0ffad9632968d455b120', 'captured'),
    ('00000000-0000-4000-9000-000000000ce5', '00000000-0000-4000-8000-000000000ce5',
     'NCES_CCD', 'smoke://seed', '{}'::JSONB, '8810aaf0efde64c71b93928d2098f1d062c906dae797a9469e65d04f57c39668', 'captured'),
    ('00000000-0000-4000-9000-000000000e45', '00000000-0000-4000-8000-000000000e45',
     'USDA_ERS', 'smoke://seed', '{}'::JSONB, '46c01d80a5c7b379400ed9908fef72ca8cdf1feb7a00a953356e3770eadae0c8', 'captured'),
    ('00000000-0000-4000-9000-000000000501', '00000000-0000-4000-8000-000000000501',
     'IRS_SOI', 'smoke://seed', '{}'::JSONB, '6312db22d0a1fcd7c083326048ac1ff5ab5ea78ec8c4aa8e8f3e00870f65ddda', 'captured'),
    ('00000000-0000-4000-9000-000000000ca5', '00000000-0000-4000-8000-000000000ca5',
     'CMS_MARKETPLACE', 'smoke://seed', '{}'::JSONB, '215e86f8c381a4786d0092bb3e5a960ec04ef6c658241b7e64aae1e02be66ea5', 'captured'),
    ('00000000-0000-4000-9000-000000000ca6', '00000000-0000-4000-8000-000000000ca6',
     'AHRQ_MEPS_IC', 'smoke://seed', '{}'::JSONB, '782b52e15984f43dea2d07c18fb3ae20283ccbc76011becb4e2c3fd8a1e27a50', 'captured'),
    ('00000000-0000-4000-9000-00000000a705', '00000000-0000-4000-8000-00000000a705',
     'BLS_ATUS', 'smoke://seed', '{}'::JSONB, '27c88980ab8d11821e382365b8d169ca00b219666e6fc2d00f626eb445d33b30', 'captured'),
    ('00000000-0000-4000-9000-000000000dd1', '00000000-0000-4000-8000-000000000dd1',
     'NYFED_HHDC', 'smoke://seed', '{}'::JSONB, 'df05653b75a6dec6e5d3957c8ab4e8f52195d50a95cd15a813bd91626983e2f5', 'captured'),
    ('00000000-0000-4000-9000-000000000c1d', '00000000-0000-4000-8000-000000000c1d',
     'CDC_INJURY_DEATHS', 'smoke://seed', '{}'::JSONB, 'd95ef1b294086e11b49411558dda59bb36b46ca2046d1586900e784a70008f56', 'captured'),
    ('00000000-0000-4000-9000-000000000dc0', '00000000-0000-4000-8000-000000000dc0',
     'DOL_CHILDCARE', 'smoke://seed', '{}'::JSONB, 'd01c4a5e7b2f9083c6e1a4d7b0f3e6c9a2d5f8b1e4c7a0d3f6b9e2c5a8d1f4b7', 'captured'),
    ('00000000-0000-4000-9000-000000000dec', '00000000-0000-4000-8000-000000000dec',
     'CENSUS_DECENNIAL', 'smoke://seed', '{}'::JSONB, 'fb5a6a07b1ba26ca2587481c803e47dc44475ef9a499cf359757e0fec52d85c9', 'captured'),
    ('00000000-0000-4000-9000-000000000c71', '00000000-0000-4000-8000-000000000c71',
     'CMS_LTC', 'smoke://seed', '{}'::JSONB, '4f2d20998a80f1e3c1252cb75e66e3f0c3a1425f6f055a7eba7ba185ae97697e', 'captured'),
    ('00000000-0000-4000-9000-0000000001ed', '00000000-0000-4000-8000-0000000001ed',
     'NCES_IPEDS', 'smoke://seed', '{}'::JSONB, 'd5667b1a38628d217f02e1eb9b600acde09812c5ffc9d9953e677d23813fb950', 'captured'),
    ('00000000-0000-4000-9000-00000000044b', '00000000-0000-4000-8000-00000000044b',
     'HHS_HOSPITAL_CAPACITY', 'smoke://seed', '{}'::JSONB, '8b4de6708e7e19ceb03930abb3f71c52b1377f6c229b6b2d0630f90321cf7120', 'captured'),
    ('00000000-0000-4000-9000-000000000c19', '00000000-0000-4000-8000-000000000c19',
     'CDC_COVID_CASES', 'smoke://seed', '{}'::JSONB, '4282adb525d6e1b6157c4d22daff4f0b913d6f5c232b17382e93c01a7bc279b2', 'captured'),
    ('00000000-0000-4000-9000-00000000f1e7', '00000000-0000-4000-8000-00000000f1e7',
     'CDC_ILINET', 'smoke://seed', '{}'::JSONB, 'c52b9d174262440b590513fbae0cf804fa1c33767f6d28d42243e18b56be65a1', 'captured'),
    ('00000000-0000-4000-9000-000000000ec5', '00000000-0000-4000-8000-000000000ec5',
     'RELIGION_CENSUS', 'smoke://seed', '{}'::JSONB, '5f0c3a9e7d1b4c68a2e0f9d3b7c5a1e84d6f2b0a9c7e5d3f1b8a6c4e2d0f9b7a', 'captured'),
    ('00000000-0000-4000-9000-000000000e17', '00000000-0000-4000-8000-000000000e17',
     'VEHICLE_REGISTRATIONS', 'smoke://seed', '{}'::JSONB, 'e4a1d2c3b5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90', 'captured')
ON CONFLICT (request_id) DO NOTHING;

INSERT INTO raw_capture.response_capture (
    capture_id, request_id, run_id, source_code, endpoint, request_parameters,
    request_fingerprint, retrieved_at, http_status, response_headers,
    media_type, payload_checksum
) VALUES
    ('00000000-0000-4000-a000-000000000cdc', '00000000-0000-4000-9000-000000000cdc',
     '00000000-0000-4000-8000-000000000cdc', 'CDC', 'smoke://seed', '{}'::JSONB,
     'a563afccf114b55950d2e24f6b196d55d0e63fb8937625f6f87c4e29e07a1d24', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000fb1', '00000000-0000-4000-9000-000000000fb1',
     '00000000-0000-4000-8000-000000000fb1', 'FBI_UCR', 'smoke://seed', '{}'::JSONB,
     '07735be126dc5d37c8091f510a48748544218be74b194484d721a4869d23654c', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000a55', '00000000-0000-4000-9000-000000000a55',
     '00000000-0000-4000-8000-000000000a55', 'USDA_NASS', 'smoke://seed', '{}'::JSONB,
     'd3210f3ccecd2dd1a0473c07b25b34fb0715c0654b7fc12a96768d3017719090', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e70', '00000000-0000-4000-9000-000000000e70',
     '00000000-0000-4000-8000-000000000e70', 'CENSUS_PEP', 'smoke://seed', '{}'::JSONB,
     '3f45d5d8b3eb1261ea67453de9821d7207c2c93db3965bb54a9f853a0073015a', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000bea', '00000000-0000-4000-9000-000000000bea',
     '00000000-0000-4000-8000-000000000bea', 'BEA', 'smoke://seed', '{}'::JSONB,
     '70021e6443a882267a777f4fcb288121072a28e3c3fb1c2d11b25b4921ae167f', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000b1c', '00000000-0000-4000-9000-000000000b1c',
     '00000000-0000-4000-8000-000000000b1c', 'BLS_QCEW', 'smoke://seed', '{}'::JSONB,
     '172bff3668e0d4c3a201e34b7ea1d7340e9fb3d6c6135fef6410bdf9093d7afc', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000b95', '00000000-0000-4000-9000-000000000b95',
     '00000000-0000-4000-8000-000000000b95', 'CENSUS_BPS', 'smoke://seed', '{}'::JSONB,
     '30627877c2451639215808defa3a3b0c4cd694c585d689849cb4043a7f6d9ed6', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000005ae', '00000000-0000-4000-9000-0000000005ae',
     '00000000-0000-4000-8000-0000000005ae', 'CENSUS_SAIPE_SAHIE', 'smoke://seed', '{}'::JSONB,
     'd18e86b829892741b9042e06f5760490a423e7d1e3e447a145d821a0405f9d9c', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000015c', '00000000-0000-4000-9000-00000000015c',
     '00000000-0000-4000-8000-00000000015c', 'IRS_MIGRATION', 'smoke://seed', '{}'::JSONB,
     'aedef3c58968656b3f72cff6b2b82c475e7a2b68115b0693f74b09ef1eebb376', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e1a', '00000000-0000-4000-9000-000000000e1a',
     '00000000-0000-4000-8000-000000000e1a', 'EIA', 'smoke://seed', '{}'::JSONB,
     '8447b6d38eee7a283fe6b223ff8dcb0db2edfab3a68f1ad98688d41cb6b5761c', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000cb9', '00000000-0000-4000-9000-000000000cb9',
     '00000000-0000-4000-8000-000000000cb9', 'CENSUS_CBP', 'smoke://seed', '{}'::JSONB,
     '144b212f4b341dba2dbac560053bbe034400e22d73b0645bf57ba10c2412bfd1', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000010d', '00000000-0000-4000-9000-00000000010d',
     '00000000-0000-4000-8000-00000000010d', 'CENSUS_LODES', 'smoke://seed', '{}'::JSONB,
     '233c3cf1bc8f809c7efc13a8effbc7e6731dbb1ed773de6f7b20cfb7a7a6734e', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e9a', '00000000-0000-4000-9000-000000000e9a',
     '00000000-0000-4000-8000-000000000e9a', 'EPA_AQS', 'smoke://seed', '{}'::JSONB,
     '867caaa54cc939c28f650c85e03bac20cd781d68037f65698b6061b0377a927f', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000000aa', '00000000-0000-4000-9000-0000000000aa',
     '00000000-0000-4000-8000-0000000000aa', 'NOAA_NORMALS', 'smoke://seed', '{}'::JSONB,
     '704e1b270076137d346303215f65e90f673f32938b0996e07c4b80f3f8d4acc4', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000cd1', '00000000-0000-4000-9000-000000000cd1',
     '00000000-0000-4000-8000-000000000cd1', 'NOAA_CLIMDIV', 'smoke://seed', '{}'::JSONB,
     'b8fc3d25fa0dd97b2aad8365752f7ec1a3f6cb9d4442b92223637e3b3d6a8dd2', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000075a', '00000000-0000-4000-9000-00000000075a',
     '00000000-0000-4000-8000-00000000075a', 'TREASURY_MTS', 'smoke://seed', '{}'::JSONB,
     'fea5ec5e83f1121d5f5b6349684c02c22860e50f30724ea5e627df0e6f5edfa6', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000005a5', '00000000-0000-4000-9000-0000000005a5',
     '00000000-0000-4000-8000-0000000005a5', 'USASPENDING', 'smoke://seed', '{}'::JSONB,
     'b69e7a8d84866c056fd4077433fb788fe92aca53d31093c1ba5847b1c9f0b93e', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000005e1', '00000000-0000-4000-9000-0000000005e1',
     '00000000-0000-4000-8000-0000000005e1', 'NOAA_STORM_EVENTS', 'smoke://seed', '{}'::JSONB,
     '230c6a6c4345a9b26b793deab0f1c9a61b7ce7d9670561465f7a1d702edf6153', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000fcc', '00000000-0000-4000-9000-000000000fcc',
     '00000000-0000-4000-8000-000000000fcc', 'FCC_BDC', 'smoke://seed', '{}'::JSONB,
     '8639ff5d5f7518dea854d19fc48d45e0cc1ced0bb63e230b2bf29fe6af0add6a', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000fe1', '00000000-0000-4000-9000-000000000fe1',
     '00000000-0000-4000-8000-000000000fe1', 'FEMA_NRI', 'smoke://seed', '{}'::JSONB,
     '3905b3189883473e55eb8e3576335c6c9f28854bb5b3ac4123168dcb3ec070c7', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e1e', '00000000-0000-4000-9000-000000000e1e',
     '00000000-0000-4000-8000-000000000e1e', 'ELECTIONS', 'smoke://seed', '{}'::JSONB,
     '99b97623b9e580c7955bea51e0423fb422cdc761a0294e36a5a70e4fd3db5d47', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000006f1', '00000000-0000-4000-9000-0000000006f1',
     '00000000-0000-4000-8000-0000000006f1', 'CENSUS_GOVFIN', 'smoke://seed', '{}'::JSONB,
     '0d22fc01bcebc964591c62614b2c4e51ec6f5811014a45817ce6709b42902eb9', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/zip',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000f4f', '00000000-0000-4000-9000-000000000f4f',
     '00000000-0000-4000-8000-000000000f4f', 'FHFA_HPI', 'smoke://seed', '{}'::JSONB,
     'f2e7ee8ee51eca3509f4cfeb8fe40010dfd40869385e7de053b889d337e0c3cb', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000d0d', '00000000-0000-4000-9000-000000000d0d',
     '00000000-0000-4000-8000-000000000d0d', 'HUD_FMR_IL', 'smoke://seed', '{}'::JSONB,
     '866992fcfcf7a06d7c71f9bce906dfd29eb07ffecdaa0ffad9632968d455b120', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000ce5', '00000000-0000-4000-9000-000000000ce5',
     '00000000-0000-4000-8000-000000000ce5', 'NCES_CCD', 'smoke://seed', '{}'::JSONB,
     '8810aaf0efde64c71b93928d2098f1d062c906dae797a9469e65d04f57c39668', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e45', '00000000-0000-4000-9000-000000000e45',
     '00000000-0000-4000-8000-000000000e45', 'USDA_ERS', 'smoke://seed', '{}'::JSONB,
     '46c01d80a5c7b379400ed9908fef72ca8cdf1feb7a00a953356e3770eadae0c8', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000501', '00000000-0000-4000-9000-000000000501',
     '00000000-0000-4000-8000-000000000501', 'IRS_SOI', 'smoke://seed', '{}'::JSONB,
     '6312db22d0a1fcd7c083326048ac1ff5ab5ea78ec8c4aa8e8f3e00870f65ddda', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'text/csv',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000ca5', '00000000-0000-4000-9000-000000000ca5',
     '00000000-0000-4000-8000-000000000ca5', 'CMS_MARKETPLACE', 'smoke://seed', '{}'::JSONB,
     '215e86f8c381a4786d0092bb3e5a960ec04ef6c658241b7e64aae1e02be66ea5', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/zip',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000ca6', '00000000-0000-4000-9000-000000000ca6',
     '00000000-0000-4000-8000-000000000ca6', 'AHRQ_MEPS_IC', 'smoke://seed', '{}'::JSONB,
     '782b52e15984f43dea2d07c18fb3ae20283ccbc76011becb4e2c3fd8a1e27a50', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'text/html',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000a705', '00000000-0000-4000-9000-00000000a705',
     '00000000-0000-4000-8000-00000000a705', 'BLS_ATUS', 'smoke://seed', '{}'::JSONB,
     '27c88980ab8d11821e382365b8d169ca00b219666e6fc2d00f626eb445d33b30', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000dd1', '00000000-0000-4000-9000-000000000dd1',
     '00000000-0000-4000-8000-000000000dd1', 'NYFED_HHDC', 'smoke://seed', '{}'::JSONB,
     'df05653b75a6dec6e5d3957c8ab4e8f52195d50a95cd15a813bd91626983e2f5', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000c1d', '00000000-0000-4000-9000-000000000c1d',
     '00000000-0000-4000-8000-000000000c1d', 'CDC_INJURY_DEATHS', 'smoke://seed', '{}'::JSONB,
     'd95ef1b294086e11b49411558dda59bb36b46ca2046d1586900e784a70008f56', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000dc0', '00000000-0000-4000-9000-000000000dc0',
     '00000000-0000-4000-8000-000000000dc0', 'DOL_CHILDCARE', 'smoke://seed', '{}'::JSONB,
     'd01c4a5e7b2f9083c6e1a4d7b0f3e6c9a2d5f8b1e4c7a0d3f6b9e2c5a8d1f4b7', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000dec', '00000000-0000-4000-9000-000000000dec',
     '00000000-0000-4000-8000-000000000dec', 'CENSUS_DECENNIAL', 'smoke://seed', '{}'::JSONB,
     'fb5a6a07b1ba26ca2587481c803e47dc44475ef9a499cf359757e0fec52d85c9', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000c71', '00000000-0000-4000-9000-000000000c71',
     '00000000-0000-4000-8000-000000000c71', 'CMS_LTC', 'smoke://seed', '{}'::JSONB,
     '4f2d20998a80f1e3c1252cb75e66e3f0c3a1425f6f055a7eba7ba185ae97697e', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-0000000001ed', '00000000-0000-4000-9000-0000000001ed',
     '00000000-0000-4000-8000-0000000001ed', 'NCES_IPEDS', 'smoke://seed', '{}'::JSONB,
     'd5667b1a38628d217f02e1eb9b600acde09812c5ffc9d9953e677d23813fb950', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000044b', '00000000-0000-4000-9000-00000000044b',
     '00000000-0000-4000-8000-00000000044b', 'HHS_HOSPITAL_CAPACITY', 'smoke://seed', '{}'::JSONB,
     '8b4de6708e7e19ceb03930abb3f71c52b1377f6c229b6b2d0630f90321cf7120', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000c19', '00000000-0000-4000-9000-000000000c19',
     '00000000-0000-4000-8000-000000000c19', 'CDC_COVID_CASES', 'smoke://seed', '{}'::JSONB,
     '4282adb525d6e1b6157c4d22daff4f0b913d6f5c232b17382e93c01a7bc279b2', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-00000000f1e7', '00000000-0000-4000-9000-00000000f1e7',
     '00000000-0000-4000-8000-00000000f1e7', 'CDC_ILINET', 'smoke://seed', '{}'::JSONB,
     'c52b9d174262440b590513fbae0cf804fa1c33767f6d28d42243e18b56be65a1', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/json',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000ec5', '00000000-0000-4000-9000-000000000ec5',
     '00000000-0000-4000-8000-000000000ec5', 'RELIGION_CENSUS', 'smoke://seed', '{}'::JSONB,
     '5f0c3a9e7d1b4c68a2e0f9d3b7c5a1e84d6f2b0a9c7e5d3f1b8a6c4e2d0f9b7a', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/octet-stream',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'),
    ('00000000-0000-4000-a000-000000000e17', '00000000-0000-4000-9000-000000000e17',
     '00000000-0000-4000-8000-000000000e17', 'VEHICLE_REGISTRATIONS', 'smoke://seed', '{}'::JSONB,
     'e4a1d2c3b5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90', '2098-12-31 00:00:00+00', 200, '{}'::JSONB, 'application/pdf',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a')
ON CONFLICT (capture_id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census ACS -- the survey family: dataset/vintage identity and a margin of error.
-- ---------------------------------------------------------------------------

INSERT INTO gold_census.dim_acs_table (
    dataset_code, vintage_year, table_id, table_title, survey_span_years
) VALUES (
    'acs5', 2098, 'B01003', 'Total population (smoke fixture)', 5
) ON CONFLICT DO NOTHING;

INSERT INTO gold_census.dim_acs_variable (
    acs_table_sk, dataset_code, vintage_year, variable_code, variable_label,
    value_role
)
SELECT acs_table_sk, 'acs5', 2098, 'B01003_001_SMOKE',
       'Total population (smoke fixture)', 'ESTIMATE'
FROM gold_census.dim_acs_table
WHERE dataset_code = 'acs5' AND vintage_year = 2098 AND table_id = 'B01003'
ON CONFLICT DO NOTHING;

-- The serving row, keyed on the code the publisher composes for the variable
-- above. The geography is the county the Martin seed draws, so a discovered
-- tile layer and a served observation join on a real shared geo_id.
INSERT INTO gold_census.rpt_acs_observations (
    source_code, observation_date, duration_start, duration_end, time_sk,
    as_of_date, updated_at, geo_id, geo_level, state_fips, county_fips,
    state_name, county_name, geo_latitude, geo_longitude, value,
    dataset_code, vintage_year, table_id, variable_code, estimate_value,
    value_type, units, metric_code, metric_display_name
) VALUES (
    'CENSUS_ACS', '2098-01-01', '2094-01-01', '2098-12-31', 20980101,
    -- `as_of_date` and `updated_at` are one fact about this row, not
    -- two: the serving refresh derives the release date from the silver
    -- row's `ingested_at`, which is what `updated_at` publishes (DB-039).
    '2098-12-31', '2098-12-31 00:00:00+00', 'state:55|county:025', 'COUNTY', '55', '025',
    'Wisconsin', 'Dane County', 43.0667, -89.4000, 561504,
    'acs5', 2098, 'B01003', 'B01003_001_SMOKE', 561504,
    'ESTIMATE', 'people', 'CENSUS_ACS:acs5:B01003_001_SMOKE',
    'Total population (smoke fixture)'
) ON CONFLICT DO NOTHING;

INSERT INTO gold_census.mv_acs_latest
SELECT * FROM gold_census.rpt_acs_observations
WHERE metric_code = 'CENSUS_ACS:acs5:B01003_001_SMOKE'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- FRED -- the national macro family: one series, no geography dimension.
-- ---------------------------------------------------------------------------

INSERT INTO gold_fred.dim_fred_series (
    series_id, series_title, units, frequency, seasonal_adjustment,
    reference_url, updated_at
) VALUES (
    'SMOKE_UNRATE', 'Unemployment rate (smoke fixture)', 'Percent', 'Monthly',
    'Seasonally Adjusted', 'https://fred.stlouisfed.org/series/SMOKE_UNRATE',
    '2098-12-31 00:00:00+00'
) ON CONFLICT (series_id) DO NOTHING;

INSERT INTO gold_fred.rpt_fred_observations (
    source_code, observation_date, duration_start, duration_end, time_sk,
    as_of_date, updated_at, geo_id, geo_level, series_id, series_title,
    value, units, frequency, seasonal_adjustment_status, metric_code,
    metric_display_name
) VALUES (
    'FRED', '2098-01-01', '2098-01-01', '2098-01-31', 20980101,
    '2098-12-31', '2098-12-31 00:00:00+00', 'us:1', 'NATIONAL',
    'SMOKE_UNRATE', 'Unemployment rate (smoke fixture)', 4.2, 'Percent',
    'Monthly', 'Seasonally Adjusted', 'FRED:SMOKE_UNRATE',
    'Unemployment rate (smoke fixture)'
) ON CONFLICT DO NOTHING;

INSERT INTO gold_fred.mv_fred_latest
SELECT * FROM gold_fred.rpt_fred_observations
WHERE metric_code = 'FRED:SMOKE_UNRATE'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- BLS -- the labour family: a survey/series identity carrying seasonal adjustment.
--
-- `gold_bls.metric_publisher` publishes a series only where no measure
-- identity claims its program (the LAUS measure-identity migration, ETL-047).
-- `gold_bls.dim_bls_measure` is empty in this deployment, so the series
-- branch is the one that publishes here -- which is also the branch the
-- source-scoped `/bls/observations/latest` pair reads.
-- ---------------------------------------------------------------------------

INSERT INTO gold_bls.dim_bls_survey (
    program_code, survey_name, observation_basis
) VALUES (
    'SM', 'Smoke survey (fixture)', 'JOBS'
) ON CONFLICT DO NOTHING;

INSERT INTO gold_bls.dim_bls_series (
    bls_survey_sk, program_code, series_id, series_title, measure_category,
    value_type, unit_of_measure, seasonal_adjustment_status
)
SELECT bls_survey_sk, 'SM', 'SMOKE_SERIES_0001',
       'Smoke employment level (fixture)', 'EMPLOYMENT', 'LEVEL', 'persons',
       'Seasonally Adjusted'
FROM gold_bls.dim_bls_survey WHERE program_code = 'SM'
ON CONFLICT DO NOTHING;

INSERT INTO gold_bls.rpt_bls_observations (
    source_code, observation_date, duration_start, duration_end, time_sk,
    as_of_date, updated_at, geo_id, geo_level, state_fips, county_fips,
    state_name, county_name, series_id, program_code, series_title, value,
    units, seasonal_adjustment_status, metric_code, metric_display_name
) VALUES (
    'BLS', '2098-01-01', '2098-01-01', '2098-01-31', 20980101,
    '2098-12-31', '2098-12-31 00:00:00+00', 'state:55|county:025', 'COUNTY',
    '55', '025', 'Wisconsin', 'Dane County', 'SMOKE_SERIES_0001', 'SM',
    'Smoke employment level (fixture)', 375000, 'persons',
    'Seasonally Adjusted', 'BLS:SMOKE_SERIES_0001',
    'Smoke employment level (fixture)'
) ON CONFLICT DO NOTHING;

INSERT INTO gold_bls.mv_bls_latest
SELECT * FROM gold_bls.rpt_bls_observations
WHERE metric_code = 'BLS:SMOKE_SERIES_0001'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census PEP -- the vintage family, and the `lineage_key_column` identity
-- strategy: the serving revision keys rows by the bare measure code while the
-- catalog publishes a composed one. DB-034 is the defect that gets exercised
-- here -- matching only the lineage key made the route refuse the identity it
-- had just published.
-- ---------------------------------------------------------------------------

INSERT INTO silver_pep.dim_measure (
    metric_code, display_name, unit, is_component, allows_negative
) VALUES (
    'SMOKEPOP', 'Resident population estimate (smoke fixture)', 'persons',
    FALSE, FALSE
) ON CONFLICT (metric_code) DO NOTHING;

INSERT INTO silver_pep.pep_dataset (
    dataset_code, title, transport, geography_levels, summary_levels,
    variable_families, parser_version, release_page_url, decennial_base
) VALUES (
    'pep_smoke', 'Population estimates (smoke fixture)', 'bulk_csv',
    ARRAY['county'], ARRAY['050'], ARRAY['POP'], '1',
    'https://www.census.gov/programs-surveys/popest.html', 2090
) ON CONFLICT (dataset_code) DO NOTHING;

INSERT INTO silver_pep.pep_release (
    dataset_code, vintage_year, product_code, data_url, layout_url,
    release_date, observation_start_year, observation_end_year,
    geography_basis_date, schema_version, status
) VALUES (
    'pep_smoke', 2098, 'alldata',
    'https://www2.census.gov/programs-surveys/popest/smoke/alldata.csv',
    'https://www2.census.gov/programs-surveys/popest/smoke/layout.txt',
    '2098-12-31', 2098, 2098, '2098-01-01', '1', 'published'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_pep.release_load (
    capture_id, dataset_code, release_vintage, product_code,
    source_record_count, observation_count, completeness_status
) VALUES (
    '00000000-0000-4000-a000-000000000e70', 'pep_smoke', 2098, 'alldata',
    1, 1, 'complete'
) ON CONFLICT DO NOTHING;

-- The parsed revision the fact row is a resolved projection of: PEP's
-- as-released surface is the revision, and `gold_pep.population_estimate_revision`
-- reads it, so the fact table keys into it rather than standing alone.
INSERT INTO silver_pep.observation_revision (
    capture_id, source_row_index, source_column_index, source_header,
    dataset_code, release_vintage, product_code, observation_year,
    metric_code, unit, summary_level, state_fips_source, county_fips_source,
    name_source, state_name_source, value_source, value, value_status
) VALUES (
    '00000000-0000-4000-a000-000000000e70', 0, 0, 'POPESTIMATE2098',
    'pep_smoke', 2098, 'alldata', 2098, 'SMOKEPOP', 'persons', '050',
    '55', '025', 'Dane County', 'Wisconsin', '561504', 561504, 'valid'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_pep.fact_population_estimate (
    capture_id, source_row_index, source_column_index, dataset_code,
    release_vintage, product_code, metric_code, observation_year,
    estimate_date, geo_id, geo_sk, geo_type, geography_basis_date,
    resolution_status, summary_level, source_geo_code, value_source, value,
    unit
)
SELECT '00000000-0000-4000-a000-000000000e70', 0, 0, 'pep_smoke', 2098,
       'alldata', 'SMOKEPOP', 2098, '2098-07-01', 'state:55|county:025',
       geo_sk, 'county', '2098-01-01', 'resolved', '050', '55025',
       '561504', 561504, 'persons'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- CDC -- the `identity_columns` strategy (asset/measure/value-type), and the
-- first of the stratified envelopes: rows carry a stratum and an adjustment
-- status that an aligned single-value analysis would collapse.
-- ---------------------------------------------------------------------------

INSERT INTO silver_cdc.dim_dataset_release (
    asset_id, release_watermark, socrata_id, title, methodology_url,
    geography_basis, parser_contract_version, estimate_method,
    population_basis, metadata_capture_id, source_run_id, source_record_count,
    quarantine_count, status, reconciled_at, published_at
) VALUES (
    'cdi', '20980101', 'smok-0001', 'Chronic disease indicators (smoke fixture)',
    'https://www.cdc.gov/cdi', 'county', '1', 'model-based', 'adults',
    '00000000-0000-4000-a000-000000000cdc', '00000000-0000-4000-8000-000000000cdc',
    1, 0, 'published', '2098-12-31 00:00:00+00', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc.dim_measure (
    asset_id, measure_id, value_type_id, measure_label, topic,
    value_type_label, unit, adjustment_status, estimate_method,
    population_basis
) VALUES (
    'cdi', 'SMOKE_CDI_01', 'crude', 'Smoke health indicator (fixture)',
    'Smoke topic', 'Crude prevalence', 'percent', 'crude', 'model-based',
    'adults'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc.dim_stratum (stratum_id, strata) VALUES (
    '23deed5745968020bb282f7742ddab6a9bed872684e14f8983d89b02dc203ad7', '[["OVERALL", "Overall", "OVR", "Overall"]]'::JSONB
) ON CONFLICT (stratum_id) DO NOTHING;

INSERT INTO silver_cdc.fact_health_observation (
    asset_id, release_watermark, source_record_id, source_run_id, capture_id,
    source_row_index, measure_id, value_type_id, stratum_id, period_start,
    period_end, geo_id, geo_sk, geo_type, geography_status, value_source,
    value, value_status, unit, adjustment_status, estimate_method,
    population_basis, transformation_version
)
SELECT 'cdi', '20980101', 'e542fa20911eb14e6a74ce7bc00bc84ee2834abff9d2ccf4ef0a5d99e6aa1069',
       '00000000-0000-4000-8000-000000000cdc',
       '00000000-0000-4000-a000-000000000cdc', 0, 'SMOKE_CDI_01', 'crude',
       '23deed5745968020bb282f7742ddab6a9bed872684e14f8983d89b02dc203ad7', 2098, 2098, 'state:55|county:025',
       geo_sk, 'county', 'resolved', '12.5', 12.5, 'valid', 'percent',
       'crude', 'model-based', 'adults', '1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- FBI UCR -- the participation family. Its rows carry a reporting basis this
-- API deliberately does not flatten into the source-scoped row shape, so the
-- neutral `/observations` resource is its only observation surface: exactly
-- the access-shape choice this tier exists to check the client makes.
--
-- `subject_type` is the grain expression (`UPPER(subject_type)`), so `county`
-- here publishes the COUNTY grain and joins the drawn boundary.
-- ---------------------------------------------------------------------------

INSERT INTO silver_fbi.dim_ucr_dataset_release (
    product_id, release_key, refresh_date, max_data_month, ucr_program,
    offense_code, offense_label, period_start, period_end, documentation_url,
    methodology_url, parser_contract_version, reported_status,
    counted_entity_note, release_capture_id, source_run_id,
    source_record_count, quarantine_count, status, reconciled_at, published_at
) VALUES (
    'estimates', '2098-12-31', '2098-12-31', '2098-12', 'summary',
    'V', 'Violent crime (smoke fixture)', '2098-01-01', '2098-12-31',
    'https://cde.ucr.cjis.gov/', 'https://cde.ucr.cjis.gov/methodology', '1',
    'reported', 'Counted offences, smoke fixture',
    '00000000-0000-4000-a000-000000000fb1',
    '00000000-0000-4000-8000-000000000fb1', 1, 0, 'published',
    '2098-12-31 00:00:00+00', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_fbi.dim_offense_measure (
    product_id, measure_id, ucr_program, offense_code, offense_label,
    measure_form, counted_entity_basis, unit, reported_status
) VALUES (
    'estimates', 'SMOKE_V_COUNT', 'summary', 'V',
    'Violent crime (smoke fixture)', 'count', 'offense', 'offenses',
    'reported'
) ON CONFLICT DO NOTHING;

-- The participation basis every crime observation is keyed to. FBI UCR
-- counts what reporting agencies submitted, so a value without its coverage
-- is not a fact this warehouse will store: the fact table's foreign key says
-- so, and the neutral envelope publishes the coverage beside the value.
INSERT INTO silver_fbi.fact_reporting_participation (
    product_id, release_key, ucr_program, subject_type, subject_code,
    subject_label, source_geo_level, period, period_start, period_end,
    geo_id, geo_sk, geography_status, population, participated_population,
    coverage_percent, coverage_basis, participation_status, source_run_id,
    capture_id, source_row_index, transformation_version
)
SELECT 'estimates', '2098-12-31', 'summary', 'county', '55025',
       'Dane County', 'county', '2098', '2098-01-01', '2098-12-31',
       'state:55|county:025', geo_sk, 'provider_geo_exact', 561504, 561504,
       100.0, 'agency_reported_months', 'full_year',
       '00000000-0000-4000-8000-000000000fb1',
       '00000000-0000-4000-a000-000000000fb1', 0, '1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

INSERT INTO silver_fbi.fact_crime_observation (
    product_id, release_key, source_record_id, measure_id, subject_type,
    subject_code, subject_label, source_geo_level, geo_id, geo_sk, period,
    period_start, period_end, geography_status, value_source, value,
    value_status, source_run_id, capture_id, source_row_index,
    transformation_version
)
SELECT 'estimates', '2098-12-31', 'ccf93d8d198bb4d68f2264e0624fefe83b6511b82169556899eb68b7eb049690', 'SMOKE_V_COUNT',
       'county', '55025', 'Dane County', 'county', 'state:55|county:025',
       geo_sk, '2098', '2098-01-01', '2098-12-31', 'provider_geo_exact',
       '1234', 1234, 'reported', '00000000-0000-4000-8000-000000000fb1',
       '00000000-0000-4000-a000-000000000fb1', 0, '1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- USDA NASS -- the widest `identity_columns` tuple and its own grain
-- vocabulary (`UPPER(agg_level_desc)`), which published NATION from one column
-- while filtering on another whose word is NATIONAL (DB-028). COUNTY here, so
-- the grain the catalog advertises is one the tier can send straight back.
-- ---------------------------------------------------------------------------

INSERT INTO silver_nass.dim_dataset_release (
    product_id, release_watermark, label, source_desc, slice_mode,
    methodology_url, parser_contract_version, incremental_field,
    release_expectation, registered_years, source_run_id, source_record_count,
    quarantine_count, slice_count, status, reconciled_at, published_at
) VALUES (
    'crops', '2098', 'Crops (smoke fixture)', 'SURVEY', 'full',
    'https://www.nass.usda.gov/', '1', 'year', 'annual',
    '[2098]'::JSONB, '00000000-0000-4000-8000-000000000a55', 1, 0, 1,
    'published', '2098-12-31 00:00:00+00', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nass.dim_commodity (
    commodity_sk, sector_desc, group_desc, commodity_desc, class_desc,
    prodn_practice_desc, util_practice_desc
) VALUES (
    'c5084f7c89d9d1128b54fd91f0d8ac2b0aca74ff2cb2c41c56e4fc7609a15cc4', 'CROPS', 'FIELD CROPS', 'CORN', 'ALL CLASSES',
    'ALL PRODUCTION PRACTICES', 'ALL UTILIZATION PRACTICES'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nass.dim_domain (domain_sk, domain_desc, domaincat_desc)
VALUES ('f2912ead6f4ce0d029af5662376d793d691cdf6906a4161a103e4a4a983cfd26', 'TOTAL', 'NOT SPECIFIED')
ON CONFLICT DO NOTHING;

INSERT INTO silver_nass.dim_statistic (
    statistic_sk, source_desc, statisticcat_desc, short_desc, unit_desc,
    freq_desc, value_kind, calculation_basis, additive_behavior,
    additive_behavior_known
) VALUES (
    'f41a8794e3844f67adf4c587312401ece4d8538b8f791fba5bdfc2b7fbf0ebeb', 'SURVEY', 'YIELD',
    'CORN, GRAIN - YIELD, MEASURED IN BU / ACRE (SMOKE FIXTURE)',
    'BU / ACRE', 'ANNUAL', 'ratio', 'per-acre', 'non_additive', TRUE
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nass.fact_crop_observation (
    product_id, release_watermark, source_record_id, source_run_id,
    capture_id, source_row_index, slice_key, commodity_sk, statistic_sk,
    domain_sk, geo_id, geo_sk, geo_type, geography_status, geo_source_code,
    agg_level_desc, location_desc, state_fips, county_fips, year, freq_desc, begin_code, end_code,
    reference_period_desc, value_source, value, value_status, unit_desc,
    cv_source, cv_status, source_desc, transformation_version
)
SELECT 'crops', '2098', 'f65bd325f32b0a4b12726509ce34ce28cdaeb93e0c92d57bba9318c57d1be559',
       '00000000-0000-4000-8000-000000000a55',
       '00000000-0000-4000-a000-000000000a55', 0, '2098', 'c5084f7c89d9d1128b54fd91f0d8ac2b0aca74ff2cb2c41c56e4fc7609a15cc4',
       'f41a8794e3844f67adf4c587312401ece4d8538b8f791fba5bdfc2b7fbf0ebeb', 'f2912ead6f4ce0d029af5662376d793d691cdf6906a4161a103e4a4a983cfd26', 'state:55|county:025', geo_sk, 'county',
       'resolved', '55025', 'COUNTY', 'DANE', '55', '025', 2098, 'ANNUAL', '00', '00',
       'YEAR', '185.4', 185.4, 'valid', 'BU / ACRE', '', 'not_available',
       'SURVEY', '1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- BEA regional accounts -- one table line for one county and year, served
-- from views over a published table capture. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.bea_table_capture (
    run_id, table_code, capture_id, member_name, release_date,
    captured_row_count, in_scope_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000bea', 'CAINC1', '00000000-0000-4000-a000-000000000bea', 'CAINC1__ALL_AREAS_SMOKE.csv', '2098-11-15',
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bea.dim_line (
    table_code, line_code, table_title, description, unit, dollar_basis,
    observation_basis, methodology_url, parser_contract_version
) VALUES (
    'CAINC1', '3', 'Personal income summary (smoke fixture)',
    'Per capita personal income', 'Dollars', 'per_capita_current_dollars',
    'place of residence (smoke fixture)',
    'https://www.bea.gov/resources/methodologies/local-area-personal-income',
    'smoke:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bea.fact_observation (
    table_code, line_code, geo_id, year, capture_id, run_id, release_date,
    retrieved_at, geo_sk, geo_type, geography_status, value_source, value,
    value_status, source_record_id
)
SELECT 'CAINC1', '3', 'state:55|county:025', 2098, '00000000-0000-4000-a000-000000000bea', '00000000-0000-4000-8000-000000000bea',
       '2098-11-15', '2098-12-31 00:00:00+00', geo_sk, 'county', 'resolved',
       '71234', 71234, 'valid',
       '9bae0c4c5a6f7e8d9caabecfd0e1f203142536475869708192a3b4c5d6e7f809'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- BLS QCEW -- the establishment-count family: jobs located in the county,
-- keyed by (measure, industry, ownership), served from views over a
-- published slice. COUNTY only, per rule 2.
-- ---------------------------------------------------------------------------

INSERT INTO control.bls_qcew_slice (
    run_id, year, period, industry_code, capture_id, captured_row_count,
    in_scope_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000b1c', 2098, 'a', '10', '00000000-0000-4000-a000-000000000b1c', 1, 1, 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bls_qcew.dim_measure (
    measure_id, measure_label, unit, period_kind, observation_basis,
    methodology_url, parser_contract_version
) VALUES (
    'annual_avg_employment', 'Employment, annual average', 'jobs', 'year',
    'establishment-based: jobs located in the area (smoke fixture)',
    'https://www.bls.gov/opub/hom/cew/home.htm', 'bls_qcew_csv:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bls_qcew.dim_industry (industry_code, industry_title, industry_level)
VALUES ('10', 'Total, all industries', 'total')
ON CONFLICT DO NOTHING;

INSERT INTO silver_bls_qcew.fact_observation (
    measure_id, industry_code, own_code, geo_id, period_start, capture_id,
    run_id, retrieved_at, period_end, year, period, geo_sk, geo_type,
    geography_status, value_source, value, value_status, source_record_id
)
SELECT 'annual_avg_employment', '10', '0', 'state:55|county:025', '2098-01-01',
       '00000000-0000-4000-a000-000000000b1c', '00000000-0000-4000-8000-000000000b1c', '2098-12-31 00:00:00+00', '2098-12-31', 2098, 'a',
       geo_sk, 'county', 'resolved', '345678', 345678, 'valid',
       '5d6a7f0e1c2b3a4958677a8b9cadbecf0d1e2f30415263748596a7b8c9dadbec'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census BPS -- housing units authorized, keyed by (measure, structure type,
-- frequency) and served from views over a published slice. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_bps_slice (
    run_id, slice_key, frequency, year, month, capture_id,
    captured_row_count, in_scope_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000b95', 'county', 'annual', 2098, 12, '00000000-0000-4000-a000-000000000b95', 1, 1, 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_bps.dim_measure (
    measure_id, structure_type, measure_label, structure_label, unit,
    observation_basis, methodology_url, parser_contract_version
) VALUES (
    'units', '1_unit', 'Housing units authorized', '1-unit structures',
    'housing units', 'authorized by building permit (smoke fixture)',
    'https://www.census.gov/construction/bps/methodology.html', 'smoke:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_bps.fact_observation (
    measure_id, structure_type, frequency, geo_id, period_start, capture_id,
    run_id, retrieved_at, period_end, geo_sk, geo_type, geography_status,
    value_source, value, reported_value, value_status, months_reported,
    source_record_id
)
SELECT 'units', '1_unit', 'annual', 'state:55|county:025', '2098-01-01',
       '00000000-0000-4000-a000-000000000b95', '00000000-0000-4000-8000-000000000b95', '2098-12-31 00:00:00+00', '2098-12-31', geo_sk,
       'county', 'resolved', '1234', 1234, 1234, 'valid', 12,
       '6e7b8f1f2d3c4b5a69788b9cadbecfd01e2f3041526374859607a8b9cadbecfd'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census SAIPE/SAHIE -- model-based annual estimates with published
-- confidence bounds, served from views over a published slice. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_sae_slice (
    run_id, dataset_id, estimate_year, geo_level, capture_id,
    captured_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000005ae', 'saipe', 2098, 'county', '00000000-0000-4000-a000-0000000005ae', 1, 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_sae.dim_measure (
    dataset_id, measure_id, measure_label, unit, universe, estimate_method,
    methodology_url, parser_contract_version
) VALUES (
    'saipe', 'SAEPOVRTALL_PT', 'Poverty rate, all ages (smoke fixture)',
    'percent', 'all ages', 'model-based small-area estimate',
    'https://www.census.gov/programs-surveys/saipe/technical-documentation/methodology.html',
    'smoke:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_sae.fact_estimate (
    dataset_id, measure_id, estimate_year, geo_id, capture_id, run_id,
    retrieved_at, geo_sk, geo_type, geography_status, value_source, value,
    value_status, confidence_lower, confidence_upper, source_record_id
)
SELECT 'saipe', 'SAEPOVRTALL_PT', 2098, 'state:55|county:025', '00000000-0000-4000-a000-0000000005ae',
       '00000000-0000-4000-8000-0000000005ae', '2098-12-31 00:00:00+00', geo_sk, 'county', 'resolved',
       '9.8', 9.8, 'valid', 8.9, 10.7,
       '7f8c9a2a3e4d5c6b7a899cadbecfd0e12f30415263748596a7b8c9dadbecfd0e'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- IRS SOI migration -- one county's total US inflow for a year pair, which
-- the total views publish as returns, individuals and AGI. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.irs_migration_file (
    run_id, direction, year_pair, year1, year2, capture_id,
    captured_row_count, parsed_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-00000000015c', 'inflow', '2097-2098', 2097, 2098, '00000000-0000-4000-a000-00000000015c', 1, 1, 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_irs_migration.fact_flow (
    direction, year_pair, subject_geo_id, counterpart_code, capture_id,
    run_id, year1, year2, retrieved_at, category, counterpart_label,
    subject_geo_sk, returns, individuals, agi, value_status, value_source,
    source_record_id
)
SELECT 'inflow', '2097-2098', 'state:55|county:025', '97:000', '00000000-0000-4000-a000-00000000015c',
       '00000000-0000-4000-8000-00000000015c', 2097, 2098, '2098-12-31 00:00:00+00', 'total_us',
       'Total Migration-US (smoke fixture)', geo_sk, 12345, 23456, 987654,
       'valid', '12345,23456,987654',
       '8a9dab3b4f5e6d7c8b9aadbecfd0e1f2304152637485960718293a4b5c6d7e8f'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- IRS SOI income -- one county's returns from a county totals file. COUNTY
-- only, like the migration rows above.
-- ---------------------------------------------------------------------------

INSERT INTO control.irs_soi_file (
    run_id, file_kind, tax_year, capture_id, captured_row_count,
    quarantined_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000501', 'county_total', 2098, '00000000-0000-4000-a000-000000000501', 1, 0, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_irs_soi.dim_measure (measure_id, soi_column, measure_label, unit, parser_contract_version)
VALUES ('returns', 'N1', 'Number of returns', 'returns', 'irs_soi_income:v1')
ON CONFLICT DO NOTHING;

INSERT INTO silver_irs_soi.dim_agi_band (agi_band, band_label, lower_dollars, upper_dollars)
VALUES ('all', 'All returns', NULL, NULL)
ON CONFLICT DO NOTHING;

INSERT INTO silver_irs_soi.fact_observation (
    file_kind, metric_key, tax_year, geo_id, capture_id, run_id, measure_id,
    agi_band, agi_stub, retrieved_at, geo_sk, geo_type, geography_status,
    value_source, value, value_status, source_record_id
)
SELECT 'county_total', 'returns', 2098, 'state:55|county:025', '00000000-0000-4000-a000-000000000501',
       '00000000-0000-4000-8000-000000000501', 'returns', 'all', 0, '2098-12-31 00:00:00+00', geo_sk, 'county', 'resolved',
       '289000.0000', 289000, 'valid',
       '9b0c1d2e3f405162738495a6b7c8d9eafb0c1d2e3f405162738495a6b7c8d9ea'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- EIA weekly retail gasoline -- a state's regular-grade price for one week.
-- EIA publishes no county, so this is the STATE exception to rule 2. EIA
-- does not publish Wisconsin; the state is a fixture, like every value here.
-- ---------------------------------------------------------------------------

INSERT INTO control.eia_read (
    run_id, start_week, end_week, page_count, row_total, payload_checksum,
    parsed_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000e1a', '2098-12-29', '2098-12-29', 1, 1,
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.eia_page (run_id, page_index, capture_id, payload_checksum)
VALUES (
    '00000000-0000-4000-8000-000000000e1a', 0, '00000000-0000-4000-a000-000000000e1a',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_eia.fact_retail_price (
    series_id, week_start, capture_id, run_id, retrieved_at, product, duoarea,
    area_name, geo_type, geo_id, geo_sk, geography_status, value_source, value,
    value_status, source_record_id
)
SELECT 'EMM_EPMR_PTE_SWI_DPG', '2098-12-29', '00000000-0000-4000-a000-000000000e1a', '00000000-0000-4000-8000-000000000e1a',
       '2098-12-31 00:00:00+00', 'EPMR', 'SWI', 'Wisconsin (smoke fixture)',
       'state', 'state:55', geo_sk, 'resolved', '3.215', 3.215, 'valid',
       'a226939d214efafafb13b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f809'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census CBP -- establishments for one county and year, with the noise
-- flag CBP publishes, served from views over a published file. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_cbp_file (
    run_id, kind, year, capture_id, captured_row_count, in_scope_row_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000cb9', 'county', 2098, '00000000-0000-4000-a000-000000000cb9', 1, 1, 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_cbp.fact_observation (
    measure, naics_key, geo_id, year, capture_id, run_id, naics_code,
    retrieved_at, geo_sk, geo_type, geography_status, value_source, value,
    value_status, noise_flag, source_record_id
)
SELECT 'est', 'total', 'state:55|county:025', 2098, '00000000-0000-4000-a000-000000000cb9', '00000000-0000-4000-8000-000000000cb9', '------',
       '2098-12-31 00:00:00+00', geo_sk, 'county', 'resolved', '12345', 12345,
       'valid', 'G',
       'acbf1d5d6b7a8f9eadbbcfd0e1f2031425364758697a8192a3b4c5d6e7f8091a'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Census LEHD LODES -- workplace jobs summed from census blocks to one
-- county, served from the sums computed when the state slice publishes.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_lodes_slice (
    run_id, state, year, data_vintage, format_version, version_capture_id,
    checksum_capture_id, status, published_at
) VALUES (
    '00000000-0000-4000-8000-00000000010d', 'wi', 2098, '20981231', 'LODES8', '00000000-0000-4000-a000-00000000010d', '00000000-0000-4000-a000-00000000010d', 'published',
    '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.census_lodes_file (
    run_id, family, file_name, capture_id, listed_sha256, status, row_count
) VALUES (
    '00000000-0000-4000-8000-00000000010d', 'wac', 'wi_wac_S000_JT00_2098.csv.gz', '00000000-0000-4000-a000-00000000010d',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
    'captured', 1
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_lodes.fact_area (
    run_id, family, column_code, geo_id, year, capture_id, geo_sk,
    geography_status, block_count, value_source, value, value_status
)
SELECT '00000000-0000-4000-8000-00000000010d', 'wac', 'C000', 'state:55|county:025', 2098, '00000000-0000-4000-a000-00000000010d', geo_sk,
       'resolved', 1, '345678', 345678, 'valid'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- The served sums are computed at publish, as `publish_run` does.
SELECT gold_census_lodes.refresh_observation_fact(
    ARRAY['00000000-0000-4000-8000-00000000010d']::UUID[]
);

-- ---------------------------------------------------------------------------
-- EPA AirData -- one complete monitor's PM2.5 annual mean, which the county
-- view keeps as the county's highest complete monitor. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.epa_aqs_file (
    run_id, year, capture_id, payload_checksum, row_count, in_scope_row_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000e9a', 2098, '00000000-0000-4000-a000-000000000e9a',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_epa_aqs.monitor_fact (
    run_id, monitor_id, sample_duration, pollutant_standard, event_type, year,
    capture_id, source_row_index, measure, parameter_code, poc, site_number,
    geo_id, geo_sk, geography_status, completeness, certification,
    observation_count, units, value_source, value, value_status,
    source_record_id
)
SELECT '00000000-0000-4000-8000-000000000e9a', '55025-0041-88101-1', '24 HOUR', 'PM25 Annual 2024',
       'No Events', 2098, '00000000-0000-4000-a000-000000000e9a', 1, 'pm25_annual_mean', '88101', 1, '0041',
       'state:55|county:025', geo_sk, 'resolved', 'Y', 'Certified', 120,
       'Micrograms/cubic meter (LC)', '7.4', 7.4, 'valid',
       'bdc02e6e7c8b9a0fbecbdfe1f2031425364758697a8b9c0d1e2f3a4b5c6d7e8f'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- NOAA Climate Normals -- one standard-flagged station inside the county,
-- whose 1991-2020 normal the county view averages. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.noaa_normals_file (
    run_id, archive_version, capture_id, payload_checksum, station_file_count,
    station_count, boundary_vintage, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000000aa', 'smoke-2098', '00000000-0000-4000-a000-0000000000aa',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    2098, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_normals.station (
    run_id, station_id, capture_id, source_row_index, latitude, longitude,
    elevation_m, station_name, geo_id, geo_sk, boundary_vintage,
    geography_status
)
SELECT '00000000-0000-4000-8000-0000000000aa', 'USW00014837', '00000000-0000-4000-a000-0000000000aa', 1, 43.14, -89.35, 262.1,
       'MADISON DANE CO RGNL AP (smoke fixture)', 'state:55|county:025', geo_sk,
       2098, 'resolved'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_normals.station_normal (
    run_id, station_id, variable, measure, capture_id, value_source, value,
    value_status, completeness_flag, years, source_record_id
) VALUES (
    '00000000-0000-4000-8000-0000000000aa', 'USW00014837', 'ANN-TAVG-NORMAL', 'annual_mean_temperature',
    '00000000-0000-4000-a000-0000000000aa', '46.6', 46.6, 'valid', 'S', 30, 'ced13f7f8d9cab1acfdce0f203142536'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- NOAA nClimDiv -- one published county month of one element, as NCEI
-- writes it. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.noaa_climdiv_file (
    run_id, file_element, file_name, version, release_stamp, capture_id,
    payload_checksum, line_count, value_count, written_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000cd1', 'pcpn', 'climdiv-pcpncy-v1.0.0-20981231', '1.0.0', '20981231',
    '00000000-0000-4000-a000-000000000cd1', '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_climdiv.county_month (
    ncei_state_code, county_fips, measure, year, month, state_fips, geo_id, geo_sk,
    geography_status, value_source, value, value_status, run_id, capture_id,
    source_line, source_record_id
)
SELECT '47', '025', 'monthly_precipitation_total', 2098, 7, '55', 'state:55|county:025', geo_sk,
       'resolved', '4.12', 4.12, 'valid', '00000000-0000-4000-8000-000000000cd1', '00000000-0000-4000-a000-000000000cd1', 1,
       'b64f3958a8808f44a79cc8b2bb97f72c'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Treasury MTS -- one published September statement line (total outlays),
-- whose fiscal-year-to-date column is the fiscal year's total. NATIONAL only.
-- ---------------------------------------------------------------------------

INSERT INTO control.treasury_mts_page (
    run_id, page_number, since_record_date, capture_id, payload_checksum,
    row_count, written_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-00000000075a', 1, '2098-09-30', '00000000-0000-4000-a000-00000000075a',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_treasury_mts.statement_line (
    record_date, line_code, classification_id, parent_id, classification_desc,
    sequence_level, sequence_number_cd, src_line_nbr, print_order_nbr, data_type_cd,
    record_type_cd, fiscal_year, fiscal_quarter, calendar_month, current_month_source,
    current_month_amount, value_source, current_fytd_amount, prior_fytd_source,
    prior_fytd_amount, value_status, run_id, capture_id, source_row_index, source_record_id
) VALUES (
    '2098-09-30', '340', '59498966', '59498945', 'Total', 2, '2.20', 33, '33', 'T',
    'SL', 2098, 4, 9, '584774866340.26', 584774866340.26, '7395799983313.23',
    7395799983313.23, '7009985661849.26', 7009985661849.26, 'valid',
    '00000000-0000-4000-8000-00000000075a', '00000000-0000-4000-a000-00000000075a', 1,
    '0c7d6f6f1b1e4b5a9a3d2e7f8c9b0a12'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- USAspending -- one published county answer (all awards) for Dane County.
-- STATE and COUNTY are served by the pipeline; the seed holds the county only.
-- ---------------------------------------------------------------------------

INSERT INTO control.usaspending_request (
    run_id, fiscal_year, geo_layer, cut_kind, cut_key, capture_id,
    payload_checksum, row_count, written_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000005a5', 2098, 'county', 'all', '', '00000000-0000-4000-a000-0000000005a5',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_usaspending.geography_amount (
    fiscal_year, geo_layer, cut_kind, cut_key, shape_code, display_name, value_source,
    amount, value_status, population_source, geo_id, geography_status, run_id,
    capture_id, source_row_index, source_record_id
) VALUES (
    2098, 'county', 'all', '', '55025', 'Dane County', '53600000000.00', 53600000000.00,
    'valid', '561504', 'state:55|county:025', 'resolved', '00000000-0000-4000-8000-0000000005a5',
    '00000000-0000-4000-a000-0000000005a5', 1, '5a5e7c0d9b1f4a2e8c3d6f7a0b1c2d3e'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- NOAA Storm Events -- one published county-reported tornado and its counts.
-- NATIONAL, STATE and COUNTY are served by the pipeline; the seed holds the
-- county count only.
-- ---------------------------------------------------------------------------

INSERT INTO control.noaa_storm_events_file (
    run_id, file_kind, file_name, data_year, stamp, capture_id, payload_checksum,
    row_count, written_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000005e1', 'details', 'StormEvents_details-ftp_v1.0_d2098_c20981231.csv.gz',
    2098, '20981231', '00000000-0000-4000-a000-0000000005e1',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_storm_events.event (
    event_id, year, begin_date, begin_time, end_time, begin_date_time, end_date_time,
    cz_timezone, state_name, state_fips, event_type, event_type_key, cz_type, cz_fips,
    cz_name, cz_name_key, wfo, deaths_direct, damage_property_published, damage_property_usd,
    damage_property_status, damage_crops_status, source, magnitude_type, flood_cause,
    category, tor_f_scale, begin_location, end_location, episode_narrative, event_narrative,
    data_source, event_status, placement_status, row_hash, run_id, capture_id, source_line,
    source_record_id
) VALUES (
    209800001, 2098, '2098-06-01', '1500', '1510', '01-JUN-98 15:00:00', '01-JUN-98 15:10:00',
    'CST-6', 'WISCONSIN', '55', 'Tornado', 'tornado', 'C', '025', 'DANE', 'DANE', 'MKX', 0,
    '6.00K', 6000, 'reported', 'not_reported', 'Public', '', '', '', 'EF0', '', '', '', '',
    'CSV', 'current', 'county', '0f3b5e9a2c7d4e1f8a6b0c9d2e7f4a1b',
    '00000000-0000-4000-8000-0000000005e1', '00000000-0000-4000-a000-0000000005e1', 2,
    'c3e1a5b7d9f0e2c4a6b8d0f1e3c5a7b9'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_storm_events.event_place (event_id, geo_id, geo_sk, year, metric_key, basis)
SELECT 209800001, geo_id, geo_sk, 2098, 'storm_events_tornado', 'county_reported'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_storm_events.event_type (event_type_key, event_type, first_seen_run_id)
VALUES ('tornado', 'Tornado', '00000000-0000-4000-8000-0000000005e1')
ON CONFLICT DO NOTHING;

INSERT INTO silver_noaa_storm_events.place_year (
    metric_key, geo_type, geo_id, geo_sk, year, event_type, value, events_counted,
    county_reported, zone_reported, run_id
)
SELECT counted.metric_key, 'county', entity.geo_id, entity.geo_sk, 2098, counted.event_type,
       1, 1, 1, 0, '00000000-0000-4000-8000-0000000005e1'
FROM silver_ref.dim_geo_entity AS entity
CROSS JOIN (VALUES ('storm_events_tornado', 'Tornado'), ('storm_events_all_types', NULL)) AS counted(metric_key, event_type)
WHERE entity.geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- FCC Broadband Data Collection -- one county's availability shares for
-- one technology, served from views over a published read. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.fcc_bdc_read (
    run_id, as_of_date, listing_capture_id, payload_checksum, file_count,
    row_count, kept_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000fcc', '2098-06-30', '00000000-0000-4000-a000-000000000fcc',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.fcc_bdc_file (
    run_id, slice_key, subcategory, file_id, file_name, revision, capture_id,
    payload_checksum
) VALUES (
    '00000000-0000-4000-8000-000000000fcc', 'other_geographies', 'other_geographies', 1,
    'bdc_us_fixed_broadband_summary_by_geography_J98.csv', '1', '00000000-0000-4000-a000-000000000fcc',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_fcc_bdc.availability_row (
    run_id, geo_id, technology, capture_id, source_row_index, geography_type,
    geography_id, geo_sk, geography_status, total_units, speed_02_02,
    speed_10_1, speed_25_3, speed_100_20, speed_250_25, speed_1000_100,
    value_source, value_status
)
SELECT '00000000-0000-4000-8000-000000000fcc', 'state:55|county:025', 'Any Technology', '00000000-0000-4000-a000-000000000fcc', 1, 'county',
       '55025', geo_sk, 'resolved', 250000, 0.999, 0.998, 0.995, 0.962, 0.901,
       0.655, 'smoke fixture', 'valid'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- FEMA National Risk Index -- one county's composite expected annual loss
-- from a published NRI run. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.fema_nri_run (
    run_id, stream, status, run_checksum, nri_version, page_count,
    record_count, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000fe1', 'nri', 'published',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
    'November 2098', 1, 1, '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.fema_nri_page (run_id, page_index, capture_id, record_count)
VALUES ('00000000-0000-4000-8000-000000000fe1', 0, '00000000-0000-4000-a000-000000000fe1', 1)
ON CONFLICT DO NOTHING;

INSERT INTO silver_fema_nri.nri_fact (
    run_id, geo_id, field, measure, capture_id, stcofips, county_type,
    nri_version, geo_sk, geography_status, value_source, value, value_status,
    rating, source_record_id
)
SELECT '00000000-0000-4000-8000-000000000fe1', 'state:55|county:025', 'EAL_VALT', 'expected_annual_loss',
       '00000000-0000-4000-a000-000000000fe1', '55025', 'County', 'November 2098', geo_sk, 'resolved',
       '12345678.9', 12345678.9, 'valid', 'Relatively Low',
       'cee25f8f9d0cabcbdcfe0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Elections (MEDSL) -- one county's 2096 presidential TOTAL lines from a
-- published county read. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.elections_run (
    run_id, stream, status, run_checksum, source_file, file_count, record_count, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000e1e', 'county_president', 'published',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
    'countypres_2000-2096.csv', 1, 2, '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.elections_file (run_id, file_index, file_key, file_kind, capture_id)
VALUES ('00000000-0000-4000-8000-000000000e1e', 0, 'data', 'results', '00000000-0000-4000-a000-000000000e1e')
ON CONFLICT DO NOTHING;

INSERT INTO silver_elections.candidate_result (
    run_id, result_key, office, election_year, stage, special, state_code, state_fips,
    county_fips, district, candidate, party_text, party_code, writein, mode, candidate_votes,
    total_votes, geo_level, geo_id, geo_sk, geography_status, source_record_id, capture_id,
    record_index
)
SELECT '00000000-0000-4000-8000-000000000e1e', candidate.result_key, 'president', 2096, 'GEN', FALSE,
       'WI', '55', '55025', NULL, candidate.name, candidate.party_text, candidate.party_code, FALSE,
       'TOTAL', candidate.votes, 300000, 'county', 'state:55|county:025', entity.geo_sk, 'resolved',
       candidate.result_key, '00000000-0000-4000-a000-000000000e1e', candidate.record_index
FROM silver_ref.dim_geo_entity AS entity
CROSS JOIN (VALUES
    ('e1e0000000000000000000000000000000000000000000000000000000000001', 'SMOKE REPUBLICAN', 'REPUBLICAN', 'REP', 100000::BIGINT, 1),
    ('e1e0000000000000000000000000000000000000000000000000000000000002', 'SMOKE DEMOCRAT', 'DEMOCRAT', 'DEM', 190000::BIGINT, 2)
) AS candidate(result_key, name, party_text, party_code, votes, record_index)
WHERE entity.geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- What publish_run does after marking a read published: store its contests.
SELECT gold_elections.sync_contest_result();

-- ---------------------------------------------------------------------------
-- Census government finance -- one county area's local government taxes
-- from a published Census of Governments unit file. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_govfin_slice (
    run_id, dataset_id, period, slice_key, capture_id, captured_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000006f1', 'cog_units', 2097, 'bundle',
    '00000000-0000-4000-a000-0000000006f1', 3, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_govfin.dim_measure (
    dataset_id, measure_id, measure_label, definition, unit, cadence, methodology_url,
    parser_contract_version
) VALUES (
    'cog_units', 'taxes_total', 'Taxes (smoke fixture)', 'All taxes collected.',
    'thousands of dollars', 'annual',
    'https://www.census.gov/programs-surveys/cog/technical-documentation.html', 'smoke:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_govfin.fact_observation (
    dataset_id, measure_id, government_level, fiscal_year, quarter, geo_id, capture_id, run_id,
    retrieved_at, geo_sk, geo_type, geography_status, value_source, value, value_status,
    government_count, derivation, record_coverage, source_record_id
)
SELECT 'cog_units', 'taxes_total', 'local', 2097, 0, 'state:55|county:025',
       '00000000-0000-4000-a000-0000000006f1', '00000000-0000-4000-8000-0000000006f1',
       '2098-12-31 00:00:00+00', geo_sk, 'county', 'resolved', '746500', 746500, 'valid',
       3, 'county_area_rollup', 'reported_and_imputed',
       '6f10000000000000000000000000000000000000000000000000000000000001'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- FHFA House Price Index -- one county's annual index from a published
-- county workbook. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.fhfa_hpi_file (
    run_id, kind, capture_id, payload_checksum, provider_vintage, row_count,
    county_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000f4f', 'county', '00000000-0000-4000-a000-000000000f4f',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
    '2098-11-30', 1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_fhfa_hpi.fact_observation (
    measure, geo_id, year, capture_id, run_id, provider_vintage, retrieved_at,
    fips_code, geo_sk, geography_status, value_source, value, value_status,
    source_record_id
)
SELECT 'hpi_base_2000', 'state:55|county:025', 2098, '00000000-0000-4000-a000-000000000f4f', '00000000-0000-4000-8000-000000000f4f', '2098-11-30',
       '2098-12-31 00:00:00+00', '55025', geo_sk, 'resolved', '312.34', 312.34,
       'valid',
       'dff3609fae1bdcdcedf0f1a2b3c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- HUD Fair Market Rents -- one county's two-bedroom FMR from a published
-- workbook edition. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.hud_fmr_il_file (
    run_id, channel, dataset, fiscal_year, edition, effective_date,
    capture_id, payload_checksum, row_count, county_row_count, status,
    published_at
) VALUES (
    '00000000-0000-4000-8000-000000000d0d', 'workbook', 'fmr', 2098, 'original', '2097-10-01', '00000000-0000-4000-a000-000000000d0d',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_hud_fmr_il.fact_observation (
    measure, geo_id, fiscal_year, capture_id, run_id, dataset, edition,
    effective_date, retrieved_at, fips_code, geo_type, geo_sk,
    geography_status, hud_area_code, hud_area_name, metro, value_source,
    value, value_status, source_record_id
)
SELECT 'fmr_2br', 'state:55|county:025', 2098, '00000000-0000-4000-a000-000000000d0d', '00000000-0000-4000-8000-000000000d0d', 'fmr',
       'original', '2097-10-01', '2098-12-31 00:00:00+00', '5502599999',
       'county', geo_sk, 'resolved', 'METRO31540M31540',
       'Madison, WI MSA (smoke fixture)', TRUE, '1650', 1650, 'valid',
       'e00471a0bf2cedededf1f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- NCES Common Core of Data -- one school's membership, placed in the county
-- by the geocode file and summed to it. Two files, so a second run carries
-- the geocode file; both cite the same seeded capture. COUNTY only (the
-- state roll-up needs a state identity this seed does not publish).
-- ---------------------------------------------------------------------------

INSERT INTO control.ingestion_run (run_id, source_code, status)
VALUES ('00000000-0000-4000-8000-000000001ce5', 'NCES_CCD', 'success')
ON CONFLICT (run_id) DO NOTHING;

INSERT INTO control.nces_ccd_file (
    run_id, component, school_year, file_stem, release_version, version_rank,
    capture_id, payload_checksum, row_count, kept_row_count, status,
    published_at
) VALUES
    ('00000000-0000-4000-8000-000000001ce5', 'geocode', '2097-2098',
     'EDGE_GEOCODE_PUBLICSCH_2098', '1a', 1, '00000000-0000-4000-a000-000000000ce5',
     '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
     'published', '2098-12-31 00:00:00+00'),
    ('00000000-0000-4000-8000-000000000ce5', 'membership', '2097-2098', 'ccd_sch_052_2098', '1a', 1,
     '00000000-0000-4000-a000-000000000ce5', '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
     1, 1, 'published', '2098-12-31 00:00:00+00')
ON CONFLICT DO NOTHING;

INSERT INTO silver_nces_ccd.school_location (
    run_id, ncessch, leaid, capture_id, source_row_index, operating_state_fips,
    state_fips, county_fips, latitude, longitude, geo_id, geo_sk,
    geography_status
)
SELECT '00000000-0000-4000-8000-000000001ce5', '550852001234', '5508520',
       '00000000-0000-4000-a000-000000000ce5', 1, '55', '55', '55025', 43.07, -89.40, 'state:55|county:025',
       geo_sk, 'resolved'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

INSERT INTO silver_nces_ccd.school_count (
    run_id, ncessch, measure, leaid, capture_id, source_row_index,
    operating_state_fips, value_source, value, value_status, dms_flag
) VALUES (
    '00000000-0000-4000-8000-000000000ce5', '550852001234', 'student_membership', '5508520', '00000000-0000-4000-a000-000000000ce5', 1,
    '55', '512', 512, 'valid', 'Reported'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- USDA ERS -- one county's Rural-Urban Continuum Code from a published
-- edition. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.usda_ers_file (
    run_id, product, edition, capture_id, payload_checksum, row_count,
    in_scope_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000e45', 'rucc', '2098', '00000000-0000-4000-a000-000000000e45',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_usda_ers.fact_observation (
    attribute, geo_id, capture_id, run_id, product, edition, measure, year,
    retrieved_at, fips_code, geo_sk, geography_status, value_source, value,
    value_status, code_label, source_record_id
)
SELECT 'RUCC_2098', 'state:55|county:025', '00000000-0000-4000-a000-000000000e45', '00000000-0000-4000-8000-000000000e45', 'rucc', '2098',
       'rural_urban_continuum_code', 2098, '2098-12-31 00:00:00+00', '55025',
       geo_sk, 'resolved', '2', 2, 'valid',
       'Metro - Counties in metro areas of 250,000 to 1 million population',
       'f11582b1c03dfefefe02a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Employer health premiums -- one state's family premium from a published
-- file. STATE only.
-- ---------------------------------------------------------------------------

INSERT INTO control.ahrq_meps_ic_file (
    run_id, file_scope, survey_year, capture_id, place_count, figure_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000ca6', 'tiid1', 2098, '00000000-0000-4000-a000-000000000ca6',
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_ahrq_meps_ic.fact_figure (
    metric_key, geo_id, survey_year, capture_id, run_id, geo_sk, geo_type,
    geography_status, value, value_source, value_status, standard_error,
    standard_error_source, retrieved_at
)
SELECT 'family_premium', geo_id, 2098,
       '00000000-0000-4000-a000-000000000ca6', '00000000-0000-4000-8000-000000000ca6',
       geo_sk, geo_type, 'resolved', 27309, '27,309', 'valid', 610.76, '610.76',
       '2098-12-31 00:00:00+00'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- American Time Use Survey -- the nation's hours a day at work from a
-- published answer. NATIONAL only.
-- ---------------------------------------------------------------------------

-- The nation itself: the survey publishes no state or local estimate.
INSERT INTO silver_ref.dim_geo_entity (
    geo_id, geo_type, census_geoid, first_seen_version, last_seen_version
) VALUES (
    'us:1', 'nation', '1', 2098, 2098
) ON CONFLICT (geo_id) DO NOTHING;

INSERT INTO control.bls_atus_request (
    run_id, window_start, window_end, batch_no, series_digest, series_ids,
    capture_id, series_count, figure_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-00000000a705', 2083, 2102, 1, '0000000000000000',
    ARRAY['TUU10101AA01011987'], '00000000-0000-4000-a000-00000000a705',
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bls_atus.series_catalog (
    capture_id, series_id, run_id, series_title, measure_data_type, catalog
) VALUES (
    '00000000-0000-4000-a000-00000000a705', 'TUU10101AA01011987',
    '00000000-0000-4000-8000-00000000a705',
    'Avg hrs per day - Working and work-related activities (includes travel)',
    'Average hours per day',
    '{"cps_activity": "Working and work-related activities (includes travel)", "demographic_gender": "Both sexes", "demographic_age": "15 years and over", "day_of_week": "All days"}'::JSONB
) ON CONFLICT DO NOTHING;

INSERT INTO silver_bls_atus.fact_figure (
    series_id, year, capture_id, run_id, geo_id, geo_sk, geo_type,
    geography_status, value, value_source, value_status, retrieved_at
)
SELECT 'TUU10101AA01011987', 2098,
       '00000000-0000-4000-a000-00000000a705', '00000000-0000-4000-8000-00000000a705',
       geo_id, geo_sk, geo_type, 'resolved', 3.32, '3.32', 'valid',
       '2098-12-31 00:00:00+00'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'us:1'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Household debt -- one state's debt per consumer from a published state
-- workbook. STATE only.
-- ---------------------------------------------------------------------------

INSERT INTO control.nyfed_hhdc_file (
    run_id, file_scope, release_label, capture_id, edition, edition_year,
    place_count, figure_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000dd1', 'state', 'current', '00000000-0000-4000-a000-000000000dd1',
    'State Level Household Debt Statistics 2003-2098, February 2099', 2099,
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nyfed_hhdc.fact_figure (
    metric_key, geo_id, period_year, period_quarter, capture_id, run_id, geo_sk,
    geo_type, geography_status, value, value_source, value_status, retrieved_at
)
SELECT 'per_capita_total', geo_id, 2098, 4,
       '00000000-0000-4000-a000-000000000dd1', '00000000-0000-4000-8000-000000000dd1',
       geo_sk, geo_type, 'resolved', 49210, '49210', 'valid',
       '2098-12-31 00:00:00+00'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Injury deaths -- one county's suicide deaths in a year from a published
-- read. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.cdc_injury_deaths_snapshot (
    run_id, dataset_level, dataset_id, view_capture_id, rows_updated_at,
    page_count, row_count, figure_count, stored_count, status, parser_contract,
    published_at
) VALUES (
    '00000000-0000-4000-8000-000000000c1d', 'county', 'psx4-wq38',
    '00000000-0000-4000-a000-000000000c1d', 4070908800, 0, 0, 1, 1, 'published',
    'cdc_injury_deaths_soda:v1', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_injury_deaths.fact_figure (
    metric_key, geo_id, period_type, period_start, period_end, run_id,
    capture_id, source_row_id, geo_sk, geo_type, geography_status, value,
    value_source, value_status, data_as_of, retrieved_at
)
SELECT 'suicide_deaths', geo_id, 'year', '2098-01-01', '2098-12-31',
       '00000000-0000-4000-8000-000000000c1d', '00000000-0000-4000-a000-000000000c1d',
       'row-smoke', geo_sk, geo_type, 'resolved', 87, '87', 'valid', '2098-12-31',
       '2098-12-31 00:00:00+00'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- HealthCare.gov plan premiums -- one county's lowest silver premium at age
-- 40 from a published file. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.cms_marketplace_file (
    run_id, file_scope, plan_year, capture_id, captured_row_count, county_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000ca5', 'federal', 2098, '00000000-0000-4000-a000-000000000ca5',
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cms_marketplace.fact_figure (
    metric_key, geo_id, plan_year, capture_id, run_id, geo_sk, geo_type,
    geography_status, value, value_source, value_status, plan_id, plan_name,
    issuer_name, metal_level, source_row_index, retrieved_at
)
SELECT 'lowest_silver_premium:age_40', 'state:55|county:025', 2098,
       '00000000-0000-4000-a000-000000000ca5', '00000000-0000-4000-8000-000000000ca5',
       geo_sk, 'county', 'resolved', 542.69, '$542.69', 'valid', '12345WI0010001',
       'Smoke Silver', 'Smoke Health', 'Silver', 2, '2098-12-31 00:00:00+00'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- DOL Women's Bureau childcare prices -- one county's median weekly price
-- for center-based infant care from a published release. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.dol_childcare_file (
    run_id, release, capture_id, captured_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000dc0', 'ndcp2098', '00000000-0000-4000-a000-000000000dc0',
    1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_dol_childcare.fact_price (
    metric_key, geo_id, study_year, capture_id, run_id, release, care_type,
    age_group, retrieved_at, fips_code, county_name, geo_sk, geo_type,
    geography_status, value_source, value, value_status, imputed,
    imputation_code, source_record_id
)
SELECT 'center_infant', 'state:55|county:025', 2098, '00000000-0000-4000-a000-000000000dc0',
       '00000000-0000-4000-8000-000000000dc0', 'ndcp2098', 'center', 'infant',
       '2098-12-31 00:00:00+00', '55025', 'Dane County', geo_sk, 'county',
       'resolved', '293', 293, 'valid', FALSE, '00000',
       'c4e1f7a0b3d6e9f2a5c8b1d4e7f0a3c6b9d2e5f8a1c4b7d0e3f6a9c2b5d8e1f4'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- 2020 Census -- one county's people in group quarters, as the Bureau
-- publishes it for Census Day. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.census_decennial_slice (
    run_id, dataset_id, geo_level, scope, capture_id, captured_row_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000dec', 'pl', 'county', '*',
    '00000000-0000-4000-a000-000000000dec', 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_decennial.dim_variable (
    dataset_id, variable_id, variable_label, universe, unit, parent_variable,
    methodology_url, parser_contract_version
) VALUES (
    'pl', 'P5_001N', 'People in group quarters', 'Population in group quarters',
    'people', NULL, 'https://www.census.gov/programs-surveys/decennial-census/about/rdo/summary-files.html',
    'census_decennial_pl:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_census_decennial.fact_count (
    dataset_id, variable_id, geo_id, capture_id, run_id, retrieved_at, geo_sk,
    geo_type, geography_status, value_source, value, value_status, source_record_id
)
SELECT 'pl', 'P5_001N', 'state:55|county:025', '00000000-0000-4000-a000-000000000dec',
       '00000000-0000-4000-8000-000000000dec', '2098-12-31 00:00:00+00', geo_sk,
       'county', 'resolved', '17465', 17465, 'valid', 'd3c5a1e0f7b9d2c4e6a8b0d2f4e6a8c0'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- CMS nursing homes -- one county's residents on a published Form 671
-- quarter, summed from the facilities CMS lists there. COUNTY only. The
-- catalog capture and the file capture are the same seed capture.
-- ---------------------------------------------------------------------------

INSERT INTO control.cms_ltc_file (
    run_id, series_id, period_start, period_end, release_title, catalog_modified,
    download_url, catalog_capture_id, capture_id, payload_checksum, row_count,
    kept_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-000000000c71', 'characteristics', '2098-07-01', '2098-09-30',
    'Long-Term Care Facility Characteristics : 2098-07-01', '2098-12-31', 'smoke://seed',
    '00000000-0000-4000-a000-000000000c71', '00000000-0000-4000-a000-000000000c71',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cms_ltc.dim_measure (
    series_id, measure_id, source_column, measure_label, unit, basis, accrual,
    parser_contract_version
) VALUES (
    'characteristics', 'total_residents', 'Total Residents', 'Nursing home residents',
    'residents', 'residents counted on the facility''s CMS Form 671 at its most recent survey', 'quarterly', 'cms_ltc_form671_csv:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cms_ltc.area_total (
    run_id, measure_id, geo_id, geo_type, geo_sk, value, facility_count,
    unplaced_facility_count, geography_status, source_record_id
)
SELECT '00000000-0000-4000-8000-000000000c71', 'total_residents', 'state:55|county:025',
       'county', geo_sk, 883, 16, 0, 'resolved', 'e1b7c3d9f5a2e8c4b0d6f2a8e4c0b6d2'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- NCES IPEDS -- one county's college housing capacity, summed from the
-- institutions a published directory places there. COUNTY only.
-- ---------------------------------------------------------------------------

INSERT INTO control.nces_ipeds_file (
    run_id, component_id, collection_year, file_stem, download_url, capture_id,
    payload_checksum, csv_member, row_count, kept_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-8000-0000000001ed', 'IC', 2098, 'IC2098', 'smoke://seed',
    '00000000-0000-4000-a000-0000000001ed',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 'IC2098_RV.csv', 1, 1,
    'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nces_ipeds.dim_measure (
    measure_id, component_id, source_column, source_level, measure_label, unit, basis,
    parser_contract_version
) VALUES (
    'housing_capacity', 'IC', 'ROOMCAP', NULL, 'College housing capacity', 'students',
    'the most students an institution can house in institutionally controlled housing, on or off campus, as the institution reports it to IPEDS',
    'nces_ipeds_ic_csv:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_nces_ipeds.area_total (
    run_id, measure_id, collection_year, geo_id, geo_type, geo_sk, value,
    institution_count, unplaced_institution_count, geography_status, source_record_id
)
SELECT '00000000-0000-4000-8000-0000000001ed', 'housing_capacity', 2098, 'state:55|county:025',
       'county', geo_sk, 9484, 2, 0, 'resolved', 'a4d0c6e2f8b1d7c3e9a5b1f7d3c9e5a1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- HHS hospital capacity -- one county's weekly inpatient beds, summed from the
-- hospitals HHS places there by their published county FIPS code.
-- ---------------------------------------------------------------------------

INSERT INTO control.hhs_hospital_capacity_snapshot (
    snapshot_id, metadata_run_id, metadata_capture_id, rows_updated_at, page_size,
    page_count, row_count, kept_row_count, status, published_at
) VALUES (
    '00000000-0000-4000-b000-00000000044b', '00000000-0000-4000-8000-00000000044b', '00000000-0000-4000-a000-00000000044b', NULL, 50000,
    1, 5, 5, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_hhs_hospital_capacity.dim_measure (
    measure_id, source_column, coverage_column, measure_label, unit, basis,
    parser_contract_version
) VALUES (
    'inpatient_beds', 'inpatient_beds_7_day_avg', 'inpatient_beds_7_day_coverage',
    'Inpatient beds', 'beds',
    'the seven-day average of all staffed inpatient beds a hospital reported to HHS for the collection week',
    'hhs_anag_cw7u_json:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_hhs_hospital_capacity.area_week (
    snapshot_id, measure_id, collection_week, geo_id, geo_type, geo_sk,
    geography_status, value, value_status, facility_count, reporting_facility_count,
    suppressed_count, missing_count, unplaced_facility_count, source_record_id
)
SELECT '00000000-0000-4000-b000-00000000044b', 'inpatient_beds', DATE '2098-01-04',
       'state:55|county:025', 'county', geo_sk, 'resolved', 1335.7, 'valid', 5, 5, 0, 0, 0,
       'b6e1d4c8a2f0e7d3c9b5a1f7e3d9c5b1'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- CDC COVID-19 case counts -- one county's published case records for a month.
-- ---------------------------------------------------------------------------

INSERT INTO control.cdc_covid_cases_snapshot (
    snapshot_id, metadata_run_id, metadata_capture_id, index_run_id, index_capture_id,
    index_payload_checksum, rows_updated_at, group_limit, slice_count, index_record_count,
    group_count, captured_record_count, kept_record_count, status, published_at
) VALUES (
    '00000000-0000-4000-b000-000000000c19', '00000000-0000-4000-8000-000000000c19', '00000000-0000-4000-a000-000000000c19', '00000000-0000-4000-8000-000000000c19', '00000000-0000-4000-a000-000000000c19',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', NULL, 50000, 1, 3651,
    1, 3651, 3651, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_covid_cases.dim_measure (
    measure_id, measure_label, basis, parser_contract_version
) VALUES (
    'case_records', 'COVID-19 case records',
    'case records CDC published for the county of residence and case month',
    'cdc_n8mc_b4w4_grouped_json:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_covid_cases.area_month (
    snapshot_id, measure_id, age_key, case_month, geo_id, geo_sk, geo_type,
    geography_status, value, value_status, case_record_count, unplaced_record_count,
    source_record_id
)
SELECT '00000000-0000-4000-b000-000000000c19', 'case_records', 'all_ages', DATE '2098-01-01',
       'state:55|county:025', geo_sk, 'county', 'resolved', 3651, 'valid', 3651, 0,
       'c19d4c8a2f0e7d3c9b5a1f7e3d9c5b10'
FROM silver_ref.dim_geo_entity WHERE geo_id = 'state:55|county:025'
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- CDC FluView ILINet -- one state's weekly influenza-like illness percentage.
-- ---------------------------------------------------------------------------

INSERT INTO control.cdc_ilinet_release (
    release_id, run_id, init_capture_id, row_count, kept_row_count,
    changed_value_count, status, published_at
) VALUES (
    '00000000-0000-4000-b000-00000000f1e7', '00000000-0000-4000-8000-00000000f1e7',
    '00000000-0000-4000-a000-00000000f1e7', 1, 1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_ilinet.dim_measure (
    measure_id, source_column, measure_label, unit, basis, parser_contract_version
) VALUES (
    'unweighted_ili_pct', '%UNWEIGHTED ILI', 'Influenza-like illness, percentage of visits',
    'percent',
    'influenza-like illness visits as a percentage of all patient visits reported by the sentinel providers',
    'cdc_fluview_ilinet_csv:v1'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_ilinet.region (
    region_type, region, geo_id, geo_type, geography_status, jurisdiction_note
) VALUES ('state', 'Wisconsin', 'state:55', 'state', 'resolved', NULL)
ON CONFLICT DO NOTHING;

INSERT INTO silver_cdc_ilinet.week_value (
    region_type, region, mmwr_year, mmwr_week, measure_id, release_id, week_start,
    capture_id, source_row_index, value_source, value, value_status
) VALUES (
    'state', 'Wisconsin', 2098, 2, 'unweighted_ili_pct', '00000000-0000-4000-b000-00000000f1e7',
    DATE '2098-01-05', '00000000-0000-4000-a000-00000000f1e7', 1, '3.04037', 3.04037, 'valid'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Religious congregations and membership studies -- one county's congregations
-- in the 1990 study (a served study), as its own total of every reporting group.
-- ---------------------------------------------------------------------------

INSERT INTO control.religion_census_release (
    release_id, run_id, area_row_count, figure_count, changed_value_count,
    status, published_at
) VALUES (
    '00000000-0000-4000-b000-000000000ec5', '00000000-0000-4000-8000-000000000ec5', 1, 1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_religion_census.dim_measure (
    measure_id, measure_label, unit, basis, parser_contract_version
) VALUES (
    'congregations', 'Congregations', 'congregations',
    'congregations (churches, in the 1952-1990 studies) the reporting groups counted in the area',
    'religion_census:smoke'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_religion_census.study (
    study_key, study_year, title, publisher, publication, participation_note,
    group_count, adherent_group_count, parser_contract_version
) VALUES (
    'cms1990_county', 1990, 'Churches and Church Membership in the United States, 1990 (Counties)',
    'smoke seed', 'served', 'smoke seed: one county, one figure', 1, 1, 'religion_census:smoke'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_religion_census.study_group (
    study_key, group_key, group_label, group_kind
) VALUES ('cms1990_county', 'all', 'All reporting groups', 'all')
ON CONFLICT DO NOTHING;

INSERT INTO silver_religion_census.area (
    study_key, geo_level, source_area, area_name, geo_id, geography_status
) VALUES (
    'cms1990_county', 'county', '55025', 'Dane County', 'state:55|county:025', 'resolved'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_religion_census.figure (
    study_key, geo_level, source_area, group_key, measure_id, release_id,
    capture_id, source_row_index, source_variable, value_source, value, value_status
) VALUES (
    'cms1990_county', 'county', '55025', 'all', 'congregations', '00000000-0000-4000-b000-000000000ec5',
    '00000000-0000-4000-a000-000000000ec5', 1, 'TOTCNG', '540', 540, 'valid'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Vehicle registrations -- one county's registered automobiles (Report 28).
-- ---------------------------------------------------------------------------

INSERT INTO control.vehicle_registrations_release (
    release_id, run_id, document_count, changed_value_count, status, published_at
) VALUES (
    '00000000-0000-4000-b000-000000000e17', '00000000-0000-4000-8000-000000000e17',
    1, 1, 'published', '2098-12-31 00:00:00+00'
) ON CONFLICT DO NOTHING;

INSERT INTO control.vehicle_registrations_document (
    release_id, document_key, document_kind, data_year, source_url, capture_id,
    payload_checksum, status, row_count, kept_row_count
) VALUES (
    '00000000-0000-4000-b000-000000000e17', 'wisdot_rpt28:cal:2098', 'rpt28', 2098,
    'smoke://seed', '00000000-0000-4000-a000-000000000e17',
    '44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a', 'parsed', 1, 1
) ON CONFLICT DO NOTHING;

INSERT INTO silver_vehicle_registrations.wisdot_county (county_code, county_name, geo_id)
VALUES ('13', 'DANE', 'state:55|county:025')
ON CONFLICT DO NOTHING;

INSERT INTO silver_vehicle_registrations.dim_measure (
    measure_id, publisher, source_column, measure_label, unit, basis, parser_contract_version
) VALUES (
    'wisdot_rpt28:auto', 'wisdot_rpt28', 'AUTO', 'WisDOT AUTO: Automobiles (passenger vehicles)',
    'vehicles',
    'vehicles WisDOT counts as valid registrations of type AUTO for the calendar year, by the owner''s county, as Report 28 prints them',
    'wisdot_rpt28_pdf_layout:v2'
) ON CONFLICT DO NOTHING;

INSERT INTO silver_vehicle_registrations.wisdot_count (
    data_year, table_part, county_code, line_key, vehicle_type, release_id, row_kind,
    county_name, cvt_name, cvt_code, cvt_kind, capture_id, page_number, source_row_index,
    value_source, value, value_status
) VALUES (
    2098, 'county', '13', 'COUNTY', 'AUTO', '00000000-0000-4000-b000-000000000e17', 'county',
    'DANE', '', '', '', '00000000-0000-4000-a000-000000000e17', 1, 1001,
    '152,184', 152184, 'valid'
) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- Publish the catalog, exactly as the glossary harvest would.
--
-- `glossary/harvest.py` reads each `gold_<source>.metric_publisher` view and
-- writes `source_code || ':' || source_object_key` as the metric code. That
-- rule, and the publisher's own `physical_lineage`, are what the neutral
-- resource resolves a metric's serving rows through -- so they are read from
-- the publishers here rather than restated. A source whose publisher stops
-- yielding a row for the data above publishes no catalog row, and the tier
-- then reports a source with no metrics instead of passing on a metric whose
-- lineage this file invented.
-- ---------------------------------------------------------------------------

CREATE TEMP VIEW smoke_published AS
-- The publisher contract's own columns, named: a publisher may append
-- optional ones (`last_value_date`), so `SELECT *` arms stop lining up.
SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_fred.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_bls.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_pep.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cdc.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_fbi.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_nass.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_bea.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_bls_qcew.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_bps.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_sae.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_irs_migration.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_irs_soi.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_eia.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_cbp.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_lodes.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_epa_aqs.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_noaa_normals.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_noaa_climdiv.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_treasury_mts.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_usaspending.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_noaa_storm_events.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_fcc_bdc.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_fema_nri.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_elections.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_govfin.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_fhfa_hpi.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_hud_fmr_il.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_nces_ccd.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_usda_ers.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cms_marketplace.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_ahrq_meps_ic.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_bls_atus.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_nyfed_hhdc.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cdc_injury_deaths.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_dol_childcare.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_census_decennial.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cms_ltc.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_nces_ipeds.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_hhs_hospital_capacity.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cdc_covid_cases.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_cdc_ilinet.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_vehicle_registrations.metric_publisher
UNION ALL SELECT source_code, publisher_contract_version, source_object_key, source_object_type, metric_display_name, units, measure_kind, valid_geo_grains, valid_time_grains, aggregation_characteristic, physical_lineage, source_watermark, source_run_id, publication_time, source_name, source_type, reference_url FROM gold_religion_census.metric_publisher;

INSERT INTO gold_glossary.dim_source_system (
    source_code, source_name, source_type, reference_url
)
SELECT DISTINCT ON (source_code)
       source_code, source_name, source_type, reference_url
FROM smoke_published
ORDER BY source_code
ON CONFLICT (source_code) DO UPDATE SET
    source_name = EXCLUDED.source_name,
    source_type = EXCLUDED.source_type,
    reference_url = EXCLUDED.reference_url;

INSERT INTO gold_glossary.dim_metric_catalog (
    metric_code, source_code, source_object_type, source_object_key,
    metric_display_name, units, measure_kind, valid_geo_grains,
    valid_time_grains, aggregation_characteristic, physical_lineage,
    publisher_contract_version, source_watermark, source_run_id,
    publication_time
)
SELECT source_code || ':' || source_object_key, source_code,
       source_object_type, source_object_key, metric_display_name, units,
       measure_kind, valid_geo_grains, valid_time_grains,
       aggregation_characteristic, physical_lineage,
       publisher_contract_version, source_watermark, source_run_id,
       publication_time
FROM smoke_published
ON CONFLICT (metric_code) DO UPDATE SET
    source_object_type = EXCLUDED.source_object_type,
    source_object_key = EXCLUDED.source_object_key,
    metric_display_name = EXCLUDED.metric_display_name,
    units = EXCLUDED.units,
    measure_kind = EXCLUDED.measure_kind,
    valid_geo_grains = EXCLUDED.valid_geo_grains,
    valid_time_grains = EXCLUDED.valid_time_grains,
    aggregation_characteristic = EXCLUDED.aggregation_characteristic,
    physical_lineage = EXCLUDED.physical_lineage;

DROP VIEW smoke_published;
