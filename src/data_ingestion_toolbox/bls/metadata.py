from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
import psycopg2
import polars as pl
import requests
from io import BytesIO
from data_ingestion_toolbox.utility.db_connection import (
    PostgresConnectionFactory,
    PostgresConnectionDetails,
    warehouse_database,
)
from .config import CONFIG
from .list_refresh import (
    ManualList,
    manual_list_dir,
    newer_manual_list,
    record_list_refreshed,
    record_list_refused,
)

logger = logging.getLogger(__name__)


# CONNECTION DETAILS #

# Which database inside the Postgres instance do you want to use?
# Change this if your metadata lives somewhere else.
# Overridable so self-contained stacks can point at their own warehouse
# database; production deployments default to the shared "public_data".
_TARGET_DATABASE = warehouse_database()

# When running inside Airflow, you can let CONFIG.postgres_conn_id drive the
# connection. In local dev (no Airflow), this will be None and the factory
# will fall back to POSTGRES_* env vars.
_AIRFLOW_CONN_ID: Optional[str] = getattr(CONFIG, "postgres_conn_id", None)


def _get_pg_conn_details() -> PostgresConnectionDetails:
    """
    Get Postgres connection details from either:

    - Airflow connection (if _AIRFLOW_CONN_ID is set and Airflow is installed)
    - Environment variables POSTGRES_HOST, POSTGRES_PORT, etc. (local dev)
    """
    return PostgresConnectionFactory.auto(
        conn_id=_AIRFLOW_CONN_ID,
        prefix="POSTGRES_",
        database=_TARGET_DATABASE,
    )


def _get_pg_connection():
    """
    Open a psycopg2 connection using the shared connection factory.
    """
    details = _get_pg_conn_details()
    return psycopg2.connect(**details.psycopg_kwargs())


# BASE_URL for BLS metadata downloads
BASE_URL = "https://download.bls.gov/pub/time.series/"

# List of programs from config
programs = CONFIG.programs

# download.bls.gov refuses anonymous clients; this names the project and
# where to reach it, never a person. Its edge also refuses some reads for a
# while (403) however the client names itself; `sync_or_keep_bls_series_metadata`
# then keeps the series list already stored rather than fail the run.
UA = "population_toolbox/1.0 (+https://github.com/Syncert/population_etl_toolbox)"

#: Answers that mean "not now" from download.bls.gov, not "no such list".
_REFUSED_FOR_NOW = frozenset({403, 429, 500, 502, 503, 504})

#: BLS API v2, which answers a registered key's ``catalog=true`` request with
#: each series' own catalog entry (title, survey, item). A curated program's
#: series are known, so their entries are read here instead of downloading
#: the program's whole list from download.bls.gov.
API_URL = "https://api.bls.gov/publicAPI/v2/timeseries/data/"


def _safe_str(value) -> str:
    """Safely convert a value to string and strip whitespace."""
    if value is None:
        return ""
    return str(value).strip()


def read_bls_tsv(url: str) -> pl.DataFrame:
    r = requests.get(
        url,
        headers={"User-Agent": UA, "Accept": "text/plain,*/*"},
        timeout=120,
    )
    r.raise_for_status()
    return parse_bls_tsv(r.content)


def parse_bls_tsv(content: bytes) -> pl.DataFrame:
    # Read all columns as strings to avoid type inference issues
    return pl.read_csv(
        BytesIO(content),
        separator="\t",
        has_header=True,
        infer_schema=False,  # Published identifiers must remain exact strings.
    )


#: Programs whose series list is far larger than what is requested, so only
#: the configured series' rows are synced.
CURATED_METADATA_PROGRAMS = frozenset({"cx"})


def fetch_bls_api_catalog(series_ids: List[str]) -> Dict[str, Dict]:
    """
    Each series' catalog entry from BLS API v2, by series id.

    One keyed request asks for the newest value only (``latest``) with the
    catalog, so it costs one of the key's daily requests. A series the API
    answers without a catalog is left out; the caller decides what that
    means. The key travels in the request body and is never printed.
    """
    if not series_ids:
        return {}
    if not CONFIG.has_api_key:
        raise RuntimeError("BLS_API_KEY is required to read the BLS API catalog")
    response = requests.post(
        API_URL,
        json={
            "seriesid": list(series_ids),
            "catalog": True,
            "latest": True,
            "registrationkey": CONFIG.bls_api_key,
        },
        headers={"User-Agent": UA, "Accept": "application/json"},
        timeout=60,
    )
    response.raise_for_status()
    body = response.json()
    if body.get("status") != "REQUEST_SUCCEEDED":
        raise RuntimeError(
            f"BLS API catalog request was not served: {body.get('status')}"
        )
    wanted = set(series_ids)
    catalogs: Dict[str, Dict] = {}
    for series in (body.get("Results") or {}).get("series") or []:
        series_id = _safe_str(series.get("seriesID", ""))
        catalog = series.get("catalog")
        if series_id in wanted and isinstance(catalog, dict) and catalog:
            catalogs[series_id] = catalog
    return catalogs


def _api_catalog_records(program: str) -> Optional[List[Dict]]:
    """
    A curated program's series records from the BLS API catalog.

    ``None`` when the API cannot give every configured series a catalog
    entry (no key, a refusal, a series without one): the caller then reads
    the program's list from download.bls.gov as before. Each record is the
    API's own catalog entry, stored as published in ``raw_metadata``; the
    item code is the one the series id carries (``CXU<item>LB...``).
    """
    wanted = list(CONFIG.curated_by_program.get(program, []))
    try:
        catalogs = fetch_bls_api_catalog(wanted)
    except Exception as error:  # noqa: BLE001 - any failure falls back
        print(
            f"BLS API catalog for {program!r} not read ({type(error).__name__}); "
            "reading the series list from download.bls.gov"
        )
        return None
    missing = [series_id for series_id in wanted if series_id not in catalogs]
    if not wanted or missing:
        print(
            f"BLS API catalog for {program!r} lacks {len(missing)} series; "
            "reading the series list from download.bls.gov"
        )
        return None
    return [dict(catalogs[series_id]) for series_id in wanted]


def _series_item_code(program: str, record: Dict) -> str:
    """The item a price or spending series measures."""
    item = _safe_str(record.get("item_code", ""))
    if item or program != "cx":
        return item
    series_id = _safe_str(record.get("series_id", ""))
    if series_id.startswith("CXU") and "LB" in series_id:
        return series_id[3 : series_id.rindex("LB")]
    return ""


def fetch_bls_metadata(program: str) -> Tuple[Dict[str, any], Dict[str, any]]:
    """
    Fetch metadata for a given BLS program.

    Returns:
        Tuple of (series_data, dataset_data)
    """
    # Build URLs for the program
    series_url = f"{BASE_URL}{program}/{program}.series"
    area_type_url = (
        f"{BASE_URL}{program}/{program}.area_type" if program == "la" else None
    )
    area_url = f"{BASE_URL}{program}/{program}.area" if program == "la" else None

    # LOGGING
    print(series_url)
    print(area_type_url)
    print(area_url)

    series_df = read_bls_tsv(series_url)
    series_data = process_series_data(series_df, program)

    # For LAUS, also get area and area_type data.
    dataset_data = {}
    if program == "la":
        area_type_df = read_bls_tsv(area_type_url)
        area_type_data = process_area_type_data(area_type_df)
        area_df = read_bls_tsv(area_url)
        area_data = process_area_data(area_df)
        dataset_data = {"area_types": area_type_data, "areas": area_data}

    return series_data, dataset_data


def process_series_data(df: pl.DataFrame, program: str) -> List[Dict]:
    """
    Process the series data from BLS metadata TSV files.

    BLS metadata files have headers, so we don't need column_0/column_1 aliasing.
    This function normalizes the schema across different programs.
    """
    # Normalize column names (strip whitespace)
    df = df.rename({col: col.strip() for col in df.columns})

    # Convert to list of dicts for easier processing
    records = df.to_dicts()

    # Return the records with normalized structure
    return records


def process_area_type_data(df: pl.DataFrame) -> List[Dict]:
    """
    Process LAUS area type data.
    """
    # Normalize column names
    df = df.rename({col: col.strip() for col in df.columns})
    return df.to_dicts()


def process_area_data(df: pl.DataFrame) -> List[Dict]:
    """
    Process LAUS area data (US, states, counties, metros, cities).
    """
    # Normalize column names
    df = df.rename({col: col.strip() for col in df.columns})
    return df.to_dicts()


def _manual_series_records(manual: ManualList) -> List[Dict]:
    """A hand-downloaded series list, read exactly as the downloaded one is."""
    df = parse_bls_tsv(manual.read())
    df = df.rename({col: col.strip() for col in df.columns})
    if "series_id" not in df.columns:
        # A saved error or block page is not a series list.
        raise ValueError(
            f"{manual.path} is not a BLS series list: it has no series_id column"
        )
    return process_series_data(df, manual.list_name.split(".", 1)[0])


def sync_bls_series_metadata(program: str, *, manual: ManualList | None = None) -> int:
    """
    Fetch and sync series metadata from BLS download.bls.gov to raw_bls.bls_series.

    Returns the number of series records synced.

    This populates the series catalog that geography.py and ingest.py will reference
    when building LAUS series IDs or looking up series attributes.

    ``manual`` is a list the owner downloaded by hand while download.bls.gov
    refused the scheduler (ADR-0015); it is read and stored exactly as the
    downloaded list would be, and recorded ``manual`` as of the file's time.
    """
    print(f"Syncing series metadata for program: {program}")

    api_records = None
    if manual is not None:
        series_data, dataset_data = _manual_series_records(manual), {}
        via, refreshed_at = "manual", manual.modified_at
    else:
        # A curated program's few series are read from the BLS API catalog,
        # so its whole list is not downloaded; download.bls.gov stays the
        # fallback.
        api_records = (
            _api_catalog_records(program)
            if program in CURATED_METADATA_PROGRAMS
            else None
        )
        if api_records is not None:
            series_data, dataset_data = api_records, {}
        else:
            series_data, dataset_data = fetch_bls_metadata(program)
        via = "api_catalog" if api_records is not None else "download"
        refreshed_at = None

    if not series_data:
        raise RuntimeError(
            f"BLS returned no series metadata for configured program {program!r}"
        )

    # The Consumer Expenditure list is about 32 MB of demographic tables of
    # which a handful of series are requested: only those are kept, never
    # the whole list (storage rule).
    if program in CURATED_METADATA_PROGRAMS:
        wanted = set(CONFIG.curated_by_program.get(program, []))
        series_data = [
            record
            for record in series_data
            if _safe_str(record.get("series_id", "")) in wanted
        ]
        if not series_data:
            raise RuntimeError(
                f"BLS series list for {program!r} holds none of the configured series"
            )

    conn = _get_pg_connection()
    count = 0

    try:
        with conn.cursor() as cur:
            for record in series_data:
                series_id = _safe_str(record.get("series_id", ""))
                if not series_id:
                    continue

                title = _safe_str(record.get("series_title") or record.get("title", ""))
                seasonal = (
                    _safe_str(record.get("seasonal", "")) if program == "la" else None
                )
                # A price program's measure is its item; its area is the area
                # the price describes (grocery-and-gasoline-prices).
                measure = _safe_str(
                    record.get("measure_code")
                    or record.get("data_type_code")
                    or (
                        _series_item_code(program, record)
                        if program in {"cu", "ap", "cx"}
                        else ""
                    )
                    or ""
                )
                area_code = (
                    _safe_str(record.get("area_code", ""))
                    if program in {"la", "cu", "ap"}
                    else None
                )
                area_text = (
                    _safe_str(record.get("area_text", "")) if program == "la" else None
                )

                # Store full record as JSONB
                raw_metadata = json.dumps(record)

                sql = """
                    INSERT INTO raw_bls.bls_series (
                        program, series_id, title, seasonal, measure,
                        area_code, area_text, raw_metadata,
                        first_seen_at, last_checked_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (program, series_id)
                    DO UPDATE SET
                        title = EXCLUDED.title,
                        seasonal = EXCLUDED.seasonal,
                        measure = EXCLUDED.measure,
                        area_code = EXCLUDED.area_code,
                        area_text = EXCLUDED.area_text,
                        raw_metadata = EXCLUDED.raw_metadata,
                        last_checked_at = EXCLUDED.last_checked_at
                -- Only a row whose content changed is rewritten
                -- (refresh-churn audit, 2026-11-06).
                WHERE (raw_bls.bls_series.title, raw_bls.bls_series.seasonal, raw_bls.bls_series.measure, raw_bls.bls_series.area_code, raw_bls.bls_series.area_text, raw_bls.bls_series.raw_metadata)
                      IS DISTINCT FROM
                      (EXCLUDED.title, EXCLUDED.seasonal, EXCLUDED.measure, EXCLUDED.area_code, EXCLUDED.area_text, EXCLUDED.raw_metadata);
                """

                now = datetime.now(timezone.utc)
                cur.execute(
                    sql,
                    (
                        program,
                        series_id,
                        title,
                        seasonal,
                        measure,
                        area_code,
                        area_text,
                        raw_metadata,
                        now,
                        now,
                    ),
                )
                count += 1

            if count <= 0:
                raise RuntimeError(
                    f"BLS metadata for {program!r} contained no usable series IDs"
                )

            # Recorded in the transaction that stores the list (ADR-0015):
            # LAUS's area and area-type files arrive with its series list.
            record_list_refreshed(
                cur, f"{program}.series", via=via, refreshed_at=refreshed_at
            )
            conn.commit()
            print(f"Synced {count} series for program {program}")

    except Exception as e:
        conn.rollback()
        print(f"Error syncing series metadata for {program}: {e}")
        raise
    finally:
        conn.close()

    # Also sync area metadata if LAUS
    if program == "la" and dataset_data:
        _sync_laus_area_metadata(dataset_data)

    return count


def _stored_series_count(program: str) -> int:
    """How many of the program's series lists rows are already stored."""
    conn = _get_pg_connection()
    try:
        with conn.cursor() as cur:
            if program in CURATED_METADATA_PROGRAMS:
                cur.execute(
                    "SELECT COUNT(*) FROM raw_bls.bls_series"
                    " WHERE program = %s AND series_id = ANY(%s)",
                    (program, list(CONFIG.curated_by_program.get(program, []))),
                )
            else:
                cur.execute(
                    "SELECT COUNT(*) FROM raw_bls.bls_series WHERE program = %s",
                    (program,),
                )
            row = cur.fetchone()
            return int(row[0]) if row else 0
    finally:
        conn.close()


def _refused_for_now(error: Exception) -> bool:
    if isinstance(error, requests.HTTPError):
        status = getattr(error.response, "status_code", None)
        return status in _REFUSED_FOR_NOW
    return isinstance(error, (requests.ConnectionError, requests.Timeout))


def _newer_manual_list(program: str) -> Optional[ManualList]:
    """A hand-downloaded series list newer than the stored one, if dropped."""
    conn = _get_pg_connection()
    try:
        with conn.cursor() as cur:
            return newer_manual_list(cur, f"{program}.series")
    finally:
        conn.close()


def _record_refused(program: str, error: Exception) -> None:
    """Note the refusal so DQ-BLS-010 can see how long the list has aged."""
    conn = _get_pg_connection()
    try:
        with conn.cursor() as cur:
            record_list_refused(cur, f"{program}.series", error)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def sync_or_keep_bls_series_metadata(program: str) -> int:
    """
    Sync a program's series list, or keep the one already stored.

    download.bls.gov's edge refuses some reads for a while (403, 429, 5xx, a
    dropped connection) and answers them again later. A program whose list
    was stored by an earlier run keeps that list and the run goes on with
    it; a program never synced has nothing to fall back on and fails, so a
    new program is never planned without its series (LOADER RULE).
    """
    try:
        return sync_bls_series_metadata(program)
    except Exception as error:
        if not _refused_for_now(error):
            raise
        manual = _newer_manual_list(program)
        if manual is not None:
            count = sync_bls_series_metadata(program, manual=manual)
            logger.warning(
                "download.bls.gov refused the %r series list (%s); loaded the "
                "manual download %s saved %s",
                program,
                error,
                manual.path,
                manual.modified_at.isoformat(),
            )
            return count
        stored = _stored_series_count(program)
        if stored <= 0:
            raise RuntimeError(
                f"download.bls.gov refused the {program!r} series list ({error}) "
                "and none is stored yet; retry the run later"
            ) from error
        _record_refused(program, error)
        logger.warning(
            "download.bls.gov refused the %r series list (%s); "
            "keeping the %d series already stored. To refresh it by hand, "
            "save %s%s/%s.series into %s",
            program,
            error,
            stored,
            BASE_URL,
            program,
            program,
            manual_list_dir(),
        )
        return stored


def _sync_laus_area_metadata(dataset_data: Dict):
    """
    Internal helper: sync LAUS area and area_type metadata.

    This creates lookup tables for geography.py to use when generating
    series IDs for different geographic levels.
    """
    conn = _get_pg_connection()

    try:
        # Area rows are already represented by the synchronized series metadata.
        # Keep this diagnostic count until dedicated lookup tables are introduced.
        area_count = len(dataset_data.get("areas", []))
        print(f"Found {area_count} LAUS areas in metadata")

        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f"Error syncing LAUS area metadata: {e}")
    finally:
        conn.close()


def sync_bls_datasets_table() -> int:
    """
    Populate raw_bls.bls_datasets with available program/year combinations.

    BLS doesn't version datasets by year the same way Census does.
    Instead, we track which programs are available and their time ranges.

    This function creates records in bls_datasets to track metadata sync status.
    """
    conn = _get_pg_connection()
    count = 0

    try:
        with conn.cursor() as cur:
            now = datetime.now(timezone.utc)

            for program in CONFIG.programs:
                # For each program, create a record indicating availability
                # Use a nominal "year" (e.g., current year) to match schema
                year = datetime.now(timezone.utc).year
                title = f"BLS {program.upper()} Program"

                sql = """
                    INSERT INTO raw_bls.bls_datasets (
                        program, year, title, is_available,
                        first_seen_at, last_checked_at
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (program, year)
                    DO UPDATE SET
                        title = EXCLUDED.title,
                        is_available = EXCLUDED.is_available,
                        last_checked_at = EXCLUDED.last_checked_at
                -- Only a row whose content changed is rewritten
                -- (refresh-churn audit, 2026-11-06).
                WHERE (raw_bls.bls_datasets.title, raw_bls.bls_datasets.is_available)
                      IS DISTINCT FROM
                      (EXCLUDED.title, EXCLUDED.is_available);
                """

                cur.execute(sql, (program, year, title, True, now, now))
                count += 1

            conn.commit()
            print(f"Synced {count} dataset records to raw_bls.bls_datasets")

    except Exception as e:
        conn.rollback()
        print(f"Error syncing bls_datasets: {e}")
        raise
    finally:
        conn.close()

    return count


# Example usage / CLI interface
if __name__ == "__main__":
    print("=== BLS Metadata Sync ===\n")

    # Sync datasets table first
    sync_bls_datasets_table()

    # Then sync series metadata for each program
    for prog in CONFIG.programs:
        try:
            sync_bls_series_metadata(prog)
        except Exception as e:
            print(f"Failed to sync {prog}: {e}")
            continue

    print("\n=== BLS Metadata Sync Complete ===")
