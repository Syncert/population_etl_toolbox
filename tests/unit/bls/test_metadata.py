"""BLS metadata synchronization failure contracts."""

from __future__ import annotations

import pytest

from data_ingestion_toolbox.bls import metadata
from data_ingestion_toolbox.bls.config import LAUS_COUNTY_PARENT_FIPS

pytestmark = pytest.mark.unit

#: The real lookup, before the autouse fixture below stubs it per test.
_ORIGINAL_NEWER_MANUAL_LIST = metadata._newer_manual_list


@pytest.fixture(autouse=True)
def _no_manual_download(monkeypatch: pytest.MonkeyPatch) -> None:
    """No hand-downloaded list is dropped unless a test drops one."""
    monkeypatch.setattr(metadata, "_newer_manual_list", lambda program: None)


def test_laus_county_scope_includes_puerto_rico_and_excludes_unassigned_fips() -> None:
    """Covers: ETL-001 — LAUS planning uses valid county-parent geographies."""
    assert len(LAUS_COUNTY_PARENT_FIPS) == 52
    assert len(set(LAUS_COUNTY_PARENT_FIPS)) == 52
    assert "72" in LAUS_COUNTY_PARENT_FIPS
    assert "52" not in LAUS_COUNTY_PARENT_FIPS


def test_fetch_metadata_propagates_download_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-026 — BLS metadata download failures remain visible."""

    def fail_download(_url: str):
        raise RuntimeError("download failed")

    monkeypatch.setattr(metadata, "read_bls_tsv", fail_download)

    with pytest.raises(RuntimeError, match="download failed"):
        metadata.fetch_bls_metadata("ce")


def test_series_sync_rejects_empty_metadata_before_opening_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-026 — empty BLS metadata cannot produce a green sync."""
    monkeypatch.setattr(metadata, "fetch_bls_metadata", lambda _program: ([], {}))
    monkeypatch.setattr(
        metadata,
        "_get_pg_connection",
        lambda: pytest.fail("database must not be opened for empty metadata"),
    )

    with pytest.raises(RuntimeError, match="no series metadata"):
        metadata.sync_bls_series_metadata("ce")


def _refused(status: int):
    import requests

    response = requests.Response()
    response.status_code = status

    def refuse(_program: str):
        raise requests.HTTPError(f"{status} Forbidden", response=response)

    return refuse


def test_a_series_list_refused_for_now_keeps_the_one_stored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-124 — a 403 from download.bls.gov keeps the stored list."""
    monkeypatch.setattr(metadata, "sync_bls_series_metadata", _refused(403))
    monkeypatch.setattr(metadata, "_stored_series_count", lambda program: 812)
    refusals: list[str] = []
    monkeypatch.setattr(
        metadata, "_record_refused", lambda program, _error: refusals.append(program)
    )
    assert metadata.sync_or_keep_bls_series_metadata("la") == 812
    # ADR-0015 / ETL-140: the refusal is recorded so DQ-BLS-010 can see the list age.
    assert refusals == ["la"]


def test_a_series_list_refused_before_any_was_stored_fails_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-124 — a program never synced is never planned without its series."""
    monkeypatch.setattr(metadata, "sync_bls_series_metadata", _refused(403))
    monkeypatch.setattr(metadata, "_stored_series_count", lambda program: 0)
    with pytest.raises(RuntimeError, match="none is stored yet; retry the run later"):
        metadata.sync_or_keep_bls_series_metadata("cx")


def test_a_list_that_is_not_refused_but_wrong_still_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-124 — only a refusal for now falls back; a 404 or a bad list fails."""
    monkeypatch.setattr(metadata, "sync_bls_series_metadata", _refused(404))
    monkeypatch.setattr(
        metadata,
        "_stored_series_count",
        lambda program: pytest.fail("a 404 must not fall back to the stored list"),
    )
    with pytest.raises(Exception, match="404"):
        metadata.sync_or_keep_bls_series_metadata("la")

    def empty(_program: str):
        raise RuntimeError("BLS returned no series metadata")

    monkeypatch.setattr(metadata, "sync_bls_series_metadata", empty)
    with pytest.raises(RuntimeError, match="no series metadata"):
        metadata.sync_or_keep_bls_series_metadata("la")


def test_every_download_bls_gov_client_names_the_project_not_a_placeholder() -> None:
    """Covers: ETL-124 — the metadata and provider-area clients send one honest User-Agent."""
    from data_ingestion_toolbox.silver_ref.provider_areas import BLS_HEADERS

    assert BLS_HEADERS["User-Agent"] == metadata.UA
    assert "example.com" not in metadata.UA


class _CountCursor:
    def __init__(self, count: int) -> None:
        self.count = count
        self.executed: list[tuple[str, tuple]] = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc) -> None:
        return None

    def execute(self, sql: str, params: tuple) -> None:
        self.executed.append((sql, params))

    def fetchone(self):
        return (self.count,)


class _CountConnection:
    def __init__(self, count: int) -> None:
        self.cursor_ = _CountCursor(count)
        self.closed = False

    def cursor(self):
        return self.cursor_

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


def test_the_stored_count_is_the_curated_rows_for_a_curated_program(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-124 — a curated program counts only its configured series."""
    from data_ingestion_toolbox.bls.config import CONFIG

    connection = _CountConnection(10)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    assert metadata._stored_series_count("cx") == 10
    sql, params = connection.cursor_.executed[0]
    assert "ANY" in sql and params == ("cx", list(CONFIG.curated_by_program["cx"]))
    assert connection.closed

    connection = _CountConnection(812)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    assert metadata._stored_series_count("la") == 812
    assert connection.cursor_.executed[0][1] == ("la",)


def test_a_dropped_connection_keeps_the_stored_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-124 — a name-resolution or reset error is a refusal for now."""
    import requests

    def drop(_program: str):
        raise requests.ConnectionError("NameResolutionError")

    monkeypatch.setattr(metadata, "sync_bls_series_metadata", drop)
    connection = _CountConnection(5)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    assert metadata.sync_or_keep_bls_series_metadata("ap") == 5
    sql, params = connection.cursor_.executed[-1]
    assert "raw_bls.bls_list_refresh" in sql and params[0] == "ap.series"
    assert "refused_since = COALESCE" in sql


# ---------------------------------------------------------------------------
# Manual downloads (owner's decision 2026-12-04, ADR-0015).
# ---------------------------------------------------------------------------

LA_SERIES = (
    b"series_id\tarea_type_code\tarea_code\tmeasure_code\tseasonal\tsrd_code\t"
    b"series_title\n"
    b"LAUCN550250000000003      \tF\tCN5502500000000\t03\tU\t55\t"
    b"Unemployment Rate: Dane County, WI (U)\n"
)


def _manual(tmp_path, name: str, content: bytes):
    from datetime import datetime, timezone

    from data_ingestion_toolbox.bls.list_refresh import ManualList

    path = tmp_path / name
    path.write_bytes(content)
    return ManualList(name, path, datetime(2026, 12, 4, 15, tzinfo=timezone.utc))


def test_a_refused_list_loads_a_newer_manual_download(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    """Covers: ETL-140 — a dropped la.series is read exactly as a download and dated by the file."""
    manual = _manual(tmp_path, "la.series", LA_SERIES)
    loaded: list[object] = []

    def sync(program: str, *, manual=None):
        if manual is None:
            return _refused(403)(program)
        loaded.append(manual)
        return 1

    monkeypatch.setattr(metadata, "sync_bls_series_metadata", sync)
    monkeypatch.setattr(metadata, "_newer_manual_list", lambda program: manual)
    monkeypatch.setattr(
        metadata,
        "_record_refused",
        lambda *_: pytest.fail("a manual load refreshed it"),
    )
    assert metadata.sync_or_keep_bls_series_metadata("la") == 1
    assert loaded == [manual]


def test_a_manual_series_list_is_parsed_like_the_downloaded_one(tmp_path) -> None:
    """Covers: ETL-140 — the published columns and values are kept as published."""
    records = metadata._manual_series_records(_manual(tmp_path, "la.series", LA_SERIES))
    assert records[0]["series_id"].strip() == "LAUCN550250000000003"
    assert records[0]["area_code"] == "CN5502500000000"


def test_a_saved_block_page_is_not_a_series_list(tmp_path) -> None:
    """Covers: ETL-140 — an HTML page saved by mistake fails loudly."""
    page = _manual(tmp_path, "la.series", b"<html>\n<body>Access Denied</body>\n")
    with pytest.raises(ValueError, match="no series_id column"):
        metadata._manual_series_records(page)


def test_a_manual_list_records_a_manual_refresh_as_of_the_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    """Covers: ETL-140 — the six-month warning counts from when the file was saved."""
    manual = _manual(tmp_path, "la.series", LA_SERIES)
    executed: list[tuple[str, tuple]] = []

    class _Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_exc) -> None:
            return None

        def execute(self, sql: str, params: tuple) -> None:
            executed.append((sql, params))

    class _Connection:
        def cursor(self):
            return _Cursor()

        def commit(self) -> None:
            return None

        def rollback(self) -> None:
            return None

        def close(self) -> None:
            return None

    monkeypatch.setattr(metadata, "_get_pg_connection", _Connection)
    monkeypatch.setattr(
        metadata,
        "fetch_bls_metadata",
        lambda program: pytest.fail("a manual load must not download"),
    )
    assert metadata.sync_bls_series_metadata("la", manual=manual) == 1
    refresh = [params for sql, params in executed if "bls_list_refresh" in sql]
    assert refresh == [("la.series", "manual", manual.modified_at)]


def test_a_dropped_file_is_found_by_its_bls_name_and_skipped_once_loaded(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    """Covers: ETL-140 — a file already loaded, or older than a later download, is not reloaded."""
    from datetime import timedelta

    from data_ingestion_toolbox.bls import list_refresh

    monkeypatch.setenv("BLS_MANUAL_LIST_DIR", str(tmp_path))
    assert list_refresh.newer_manual_list(None, "ap.series") is None
    (tmp_path / "ap.series").write_bytes(LA_SERIES)
    dropped = list_refresh.manual_list("ap.series")
    assert dropped is not None

    class _Cursor:
        def __init__(self, last):
            self.last = last

        def execute(self, _sql: str, params: tuple) -> None:
            assert params == ("ap.series",)

        def fetchone(self):
            return None if self.last is None else (self.last,)

    assert list_refresh.newer_manual_list(_Cursor(None), "ap.series") is not None
    later = dropped.modified_at + timedelta(seconds=1)
    assert list_refresh.newer_manual_list(_Cursor(later), "ap.series") is None
    earlier = dropped.modified_at - timedelta(days=1)
    assert list_refresh.newer_manual_list(_Cursor(earlier), "ap.series") is not None


def test_the_manual_folder_defaults_to_the_repository_and_can_be_moved(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    """Covers: ETL-140 — the drop folder is manual_downloads/bls in the mounted repository."""
    from pathlib import Path

    from data_ingestion_toolbox.bls import list_refresh

    monkeypatch.delenv("BLS_MANUAL_LIST_DIR", raising=False)
    root = Path(list_refresh.__file__).resolve().parents[3]
    assert list_refresh.manual_list_dir() == root / "manual_downloads" / "bls"
    assert (root / "pyproject.toml").is_file()
    monkeypatch.setenv("BLS_MANUAL_LIST_DIR", str(tmp_path))
    assert list_refresh.manual_list_dir() == tmp_path


class _RecordingConnection:
    """A connection whose cursor records statements and can be told to fail."""

    def __init__(self, *, fail: bool = False, row=None) -> None:
        self.statements: list[tuple[str, tuple]] = []
        self.fail = fail
        self.row = row
        self.commits = self.rollbacks = 0
        self.closed = False

    def cursor(self):
        connection = self

        class _Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *_exc) -> None:
                return None

            def execute(self, sql: str, params: tuple = ()) -> None:
                if connection.fail:
                    raise RuntimeError("database refused")
                connection.statements.append((sql, params))

            def fetchone(self):
                return connection.row

        return _Cursor()

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def test_a_refusal_is_recorded_and_a_failed_record_rolls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-140 — the refusal row commits on its own; a failure is not swallowed."""
    connection = _RecordingConnection()
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    metadata._record_refused("cu", RuntimeError("403 Forbidden"))
    assert connection.statements[0][1][0] == "cu.series"
    assert connection.commits == 1 and connection.closed

    broken = _RecordingConnection(fail=True)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: broken)
    with pytest.raises(RuntimeError, match="database refused"):
        metadata._record_refused("cu", RuntimeError("403"))
    assert broken.rollbacks == 1 and broken.closed


def test_the_newer_manual_list_is_asked_for_by_the_series_list_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    """Covers: ETL-140 — a program's drop file is `<program>.series`."""
    monkeypatch.setenv("BLS_MANUAL_LIST_DIR", str(tmp_path))
    (tmp_path / "ce.series").write_bytes(LA_SERIES)
    connection = _RecordingConnection(row=None)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    result = _ORIGINAL_NEWER_MANUAL_LIST("ce")
    assert result is not None and result.list_name == "ce.series"
    assert connection.statements[-1][1] == ("ce.series",)
    assert connection.closed


def test_a_bls_list_is_read_from_its_published_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-140 — a download and a manual file share one parser."""

    class _Response:
        content = LA_SERIES

        def raise_for_status(self) -> None:
            return None

    asked: list[str] = []

    def get(url, **_kwargs):
        asked.append(url)
        return _Response()

    monkeypatch.setattr(metadata.requests, "get", get)
    frame = metadata.read_bls_tsv(f"{metadata.BASE_URL}la/la.series")
    assert asked == [f"{metadata.BASE_URL}la/la.series"]
    assert frame.columns[0] == "series_id"
    assert frame.equals(metadata.parse_bls_tsv(LA_SERIES))


def test_the_laus_area_count_and_dataset_rows_close_their_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Covers: ETL-026 — the dataset sync writes one row per program and closes."""
    from data_ingestion_toolbox.bls.config import CONFIG

    connection = _RecordingConnection()
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    metadata._sync_laus_area_metadata({"areas": [{}, {}]})
    assert connection.commits == 1 and connection.closed

    connection = _RecordingConnection()
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: connection)
    assert metadata.sync_bls_datasets_table() == len(CONFIG.programs)
    assert connection.commits == 1 and connection.closed

    broken = _RecordingConnection(fail=True)
    monkeypatch.setattr(metadata, "_get_pg_connection", lambda: broken)
    with pytest.raises(RuntimeError, match="database refused"):
        metadata.sync_bls_datasets_table()
    assert broken.rollbacks == 1 and broken.closed
