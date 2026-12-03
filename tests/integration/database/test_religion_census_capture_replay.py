"""Real PostgreSQL religion census capture-to-gold contract.

Covers: ETL-139
"""

from __future__ import annotations

from collections.abc import Callable

import pytest
from psycopg2.extensions import connection

from tests.support import religion_census as religion

pytestmark = [pytest.mark.integration, pytest.mark.database]

DANE = "state:55|county:025"


@pytest.fixture
def religion_warehouse(
    postgres_connection_factory: Callable[[], connection],
    request: pytest.FixtureRequest,
) -> Callable[[], connection]:
    return religion.reviewed_warehouse(postgres_connection_factory, request)


def _rows(
    factory: Callable[[], connection], sql: str, parameters: tuple = ()
) -> list[tuple]:
    reader = factory()
    try:
        with reader.cursor() as cursor:
            cursor.execute(sql, parameters)
            return list(cursor.fetchall())
    finally:
        reader.close()


def test_a_release_captures_every_study_file_before_parsing(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — every registered file once: the test registry's
    eight 1952-1990 studies, a held stand-in and the 2020 workbook pair."""
    client = religion.FixtureClient()
    release_id, changed, published = religion.load_release(
        religion_warehouse, client=client
    )
    assert release_id is not None and changed > 0 and published == 1
    assert len(client.calls) == 20 == len(set(client.calls))
    files = _rows(
        religion_warehouse,
        """
        SELECT COUNT(*), COUNT(DISTINCT study_key), COUNT(capture_id)
        FROM control.religion_census_file WHERE release_id = %s
        """,
        (str(release_id),),
    )
    assert files == [(20, 10, 20)]
    statuses = _rows(
        religion_warehouse,
        """
        SELECT request.status, COUNT(*)
        FROM control.ingestion_request AS request
        JOIN control.religion_census_release AS release
          ON release.run_id = request.run_id
        WHERE release.release_id = %s
        GROUP BY request.status
        """,
        (str(release_id),),
    )
    assert statuses == [("captured", 20)]


def test_served_studies_reach_gold_as_published_and_unpermitted_ones_stay_in_silver(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — Dane County's adherents 1971-1990 as ARDA published
    them; a study awaiting permission is loaded to silver and kept out of gold."""
    religion.load_release(religion_warehouse)
    dane = _rows(
        religion_warehouse,
        """
        SELECT study_year, measure_id, value::BIGINT, value_source, source_variable
        FROM gold_religion_census.observation_latest
        WHERE geo_id = %s AND group_key = 'ALL'
          AND measure_id IN ('adherents', 'members')
        ORDER BY study_year, measure_id
        """,
        (DANE,),
    )
    assert dane == [
        (1952, "members", 99_758, "99758", "totmemb"),
        (1971, "adherents", 170_694, "170694", "totadh"),
        (1971, "members", 66_740, "66740", "totmem"),
        (1980, "adherents", 176_944, "176944", "ADHTOT80"),
        (1980, "members", 70_575, "70575", "MEMTOT80"),
        (1990, "adherents", 203_300, "203300", "totadh"),
        (1990, "members", 73_118, "73118", "totmem"),
    ]
    held = religion.HELD_STUDY_KEY
    assert _rows(
        religion_warehouse,
        """
        SELECT COUNT(*) FROM gold_religion_census.observation_revision
        WHERE study_key IN (%s, 'usrc2020')
        """,
        (held,),
    ) == [(0,)]
    in_silver = _rows(
        religion_warehouse,
        """
        SELECT study.study_key, study.publication, COUNT(figure.*) > 0
        FROM silver_religion_census.study AS study
        LEFT JOIN silver_religion_census.figure AS figure
          ON figure.study_key = study.study_key
        WHERE study.study_key IN (%s, 'usrc2020')
        GROUP BY study.study_key, study.publication
        ORDER BY study.study_key
        """,
        (held,),
    )
    assert in_silver == [
        (held, "awaiting_permission", True),
        ("usrc2020", "awaiting_permission", True),
    ]
    (note,) = _rows(
        religion_warehouse,
        """
        SELECT DISTINCT coverage_note FROM gold_religion_census.observation_latest
        WHERE study_key = 'cms1990_county'
        """,
    )
    assert note[0].startswith("133 of 246")


def test_a_group_that_reported_congregations_only_is_not_reported_never_zero(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — an empty 2020 adherent cell is kept as not_reported."""
    religion.load_release(religion_warehouse)
    rows = _rows(
        religion_warehouse,
        """
        SELECT value_status, value, value_source
        FROM silver_religion_census.figure
        WHERE study_key = 'usrc2020' AND geo_level = 'nation'
          AND group_key = '902' AND measure_id = 'adherents'
        """,
    )
    assert rows == [("not_reported", None, None)]


def test_repeating_files_write_nothing(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — CHURN RULE: a release repeating the published bytes is unchanged."""
    first, changed, _ = religion.load_release(religion_warehouse)
    assert first is not None and changed > 0
    assert religion.load_release(religion_warehouse) == (None, 0, 0)
    assert _rows(
        religion_warehouse,
        """
        SELECT status, COUNT(*) FROM control.religion_census_release
        GROUP BY status ORDER BY status
        """,
    ) == [("published", 1), ("unchanged", 1)]


def test_a_codebook_that_disagrees_with_its_file_quarantines_the_release(
    religion_warehouse: Callable[[], connection],
) -> None:
    """Covers: ETL-139 — nothing is published and the reason is recorded."""
    broken = religion.FixtureClient(
        overrides={
            religion.url_of("CMS90ST:codebook"): religion.fixture_bytes(
                "CMS52ST_codebook.txt"
            )
        }
    )
    release_id, changed, published = religion.load_release(
        religion_warehouse, client=broken
    )
    assert release_id is not None and changed == 0 and published == 0
    assert _rows(
        religion_warehouse,
        "SELECT status FROM control.religion_census_release WHERE release_id = %s",
        (str(release_id),),
    ) == [("quarantined",)]
    assert _rows(
        religion_warehouse,
        """
        SELECT file_key, error_code FROM silver_religion_census.quarantine
        WHERE release_id = %s
        """,
        (str(release_id),),
    ) == [("CMS90ST:dta", "codebook_mismatch")]
