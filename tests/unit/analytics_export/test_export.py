"""Gold exported to Parquet: nothing unchanged is rewritten, nothing held or
inexact is published, and the catalog reads exactly one snapshot (ADR-0016).

Covers: ETL-141
"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import (
    AnalyticsExportError,
    build_catalog,
    export_datasets,
    read_current_manifest,
    resolve_export_root,
)
from data_ingestion_toolbox.analytics_export.decimals import (
    declared_size,
    sized_decimal,
    widest_decimal,
)
from data_ingestion_toolbox.analytics_export.export import (
    WRITTEN_LIST,
    unrecorded_files,
)
from data_ingestion_toolbox.analytics_export.manifest import MANIFEST_DIRECTORY
from data_ingestion_toolbox.analytics_export.registry import (
    DATASETS,
    DERIVED,
    Dataset,
)
from data_ingestion_toolbox.analytics_export.target import (
    ExportTargetError,
    open_target,
    sha256_of,
)

pytestmark = pytest.mark.unit

FACTS = Dataset(
    source="fixture",
    name="observations",
    relation="gold_fixture.observation_latest",
    publisher_schema="gold_fixture",
    partition_by=("year", "state_fips"),
    sort_by=("metric_code", "geo_id"),
    period_column="year",
    must_be_empty="year >= 2000 AND held",
)
COLUMNS = [
    ("year", "INTEGER"),
    ("state_fips", "VARCHAR"),
    ("geo_id", "VARCHAR"),
    ("metric_code", "VARCHAR"),
    ("value", "DECIMAL(38,6)"),
    ("note", "VARCHAR"),
    ("held", "BOOLEAN"),
]


class StandInGold:
    """Gold as a local table, printed the way Postgres prints `COPY ... CSV`."""

    def __init__(self) -> None:
        self.db = duckdb.connect()
        self.db.execute(
            "CREATE TABLE gold (year INTEGER, state_fips VARCHAR, geo_id VARCHAR, "
            "metric_code VARCHAR, value DECIMAL(38,6), note VARCHAR, held BOOLEAN)"
        )
        self.state: tuple[str | None, str | None] | None = ("2023", "t1")
        self.csv_writes = 0
        self.miscount = 0
        self.sum_offset = Decimal(0)

    def add(self, *rows: tuple) -> None:
        self.db.executemany("INSERT INTO gold VALUES (?,?,?,?,?,?,?)", rows)

    def begin(self) -> None: ...

    def end(self) -> None: ...

    def publisher_state(self, schema: str):
        return self.state

    def columns(self, dataset: Dataset, only=None):
        return list(getattr(self, "offered", COLUMNS))

    def _where(self, keys: Mapping[str, Any]) -> str:
        parts = [
            f"{name} IS NULL" if value is None else f"{name} = '{value}'"
            for name, value in keys.items()
        ]
        return " AND ".join(parts) or "true"

    def partitions(self, dataset: Dataset):
        if not dataset.partition_by:
            return [{}]
        names = ", ".join(dataset.partition_by)
        rows = self.db.execute(
            f"SELECT DISTINCT {names} FROM gold ORDER BY ALL"
        ).fetchall()
        return [dict(zip(dataset.partition_by, row)) for row in rows]

    def write_csv(self, dataset, columns: Sequence, keys, path: Path) -> None:
        self.csv_writes += 1
        rows = self.db.execute(
            f"SELECT * FROM gold WHERE {self._where(keys)}"
        ).fetchall()
        lines = [",".join(name for name, _ in columns)]
        for row in rows:
            cells = []
            for value in row:
                if value is None:
                    cells.append("")  # NULL: unquoted and empty
                elif isinstance(value, bool):
                    cells.append("t" if value else "f")
                elif isinstance(value, str):
                    cells.append('"' + value.replace('"', '""') + '"')
                else:
                    cells.append(str(value))
            lines.append(",".join(cells))
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def figures(self, dataset, exact_columns, keys):
        where = self._where(keys)
        count = self.db.execute(f"SELECT count(*) FROM gold WHERE {where}").fetchone()[
            0
        ]
        sums = {}
        for name in exact_columns:
            text = self.db.execute(
                f"SELECT sum({name})::VARCHAR FROM gold WHERE {where}"
            ).fetchone()[0]
            sums[name] = None if text is None else Decimal(text)
        if "value" in sums and sums["value"] is not None:
            sums["value"] += self.sum_offset
        return count + self.miscount, sums


@pytest.fixture
def gold() -> StandInGold:
    reader = StandInGold()
    reader.add(
        (
            1990,
            "55",
            "state:55|county:025",
            "m:a",
            Decimal("54397237577.34"),
            "",
            False,
        ),
        (1990, "55", "state:55|county:025", "m:b", None, None, False),
        (
            1990,
            "27",
            "state:27|county:053",
            "m:a",
            Decimal("0.000001"),
            'say "hi", ok',
            False,
        ),
        (1980, "55", "state:55|county:025", "m:a", Decimal(12), "line\nbreak", False),
        (1990, None, "nation", "m:a", Decimal(7), None, False),
    )
    return reader


def _clock():
    moment = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    ticks = iter(range(10_000))
    return lambda: moment + timedelta(seconds=next(ticks))


def _run(gold, root, **options):
    return export_datasets(gold, root, [FACTS], now=_clock(), **options)


def _files(root: Path) -> dict[str, float]:
    return {
        str(path.relative_to(root)): path.stat().st_mtime_ns
        for path in sorted((root / "data").rglob("*.parquet"))
    }


def _read(root: Path, sql: str):
    catalog = build_catalog(root)
    connection = duckdb.connect(str(catalog), read_only=True)
    try:
        connection.execute(f"SET file_search_path = '{root.as_posix()}'")
        return connection.execute(sql).fetchall()
    finally:
        connection.close()


def test_values_arrive_exactly_and_null_stays_null(gold, tmp_path):
    """Covers: ETL-141 — values arrive exactly and null stays null."""
    summary = _run(gold, tmp_path)
    assert summary.outcomes[0].status == "changed"
    assert summary.files_written == 4

    rows = _read(
        tmp_path,
        "SELECT year, state_fips, metric_code, value, note FROM fixture.observations "
        "ORDER BY year, state_fips NULLS FIRST, metric_code",
    )
    assert rows == [
        (1980, "55", "m:a", Decimal("12.000000"), "line\nbreak"),
        (1990, None, "m:a", Decimal("7.000000"), None),
        (1990, "27", "m:a", Decimal("0.000001"), 'say "hi", ok'),
        # An empty string is a value; a null is missing. Both survive as such.
        (1990, "55", "m:a", Decimal("54397237577.340000"), ""),
        (1990, "55", "m:b", None, None),
    ]


def test_the_catalog_carries_the_metric_definitions_with_their_status(gold, tmp_path):
    """Covers: ETL-141 — the catalog carries the metric definitions with their status."""
    _run(gold, tmp_path)
    rows = _read(
        tmp_path,
        "SELECT label, unit, status FROM meta.metric_definitions "
        "WHERE metric_code = 'CENSUS_ACS:acs5:B01002_001'",
    )
    assert rows == [("Median age", "years", "draft")]


def test_an_unchanged_source_is_not_read_at_all(gold, tmp_path):
    """Covers: ETL-141 — an unchanged source is not read at all."""
    _run(gold, tmp_path)
    before, reads = _files(tmp_path), gold.csv_writes
    first = read_current_manifest(tmp_path).snapshot_id

    summary = _run(gold, tmp_path)

    assert summary.outcomes[0].status == "skipped"
    assert summary.snapshot_id is None
    assert gold.csv_writes == reads
    assert _files(tmp_path) == before
    assert read_current_manifest(tmp_path).snapshot_id == first


def test_a_republished_source_with_identical_rows_keeps_every_file(gold, tmp_path):
    """Covers: ETL-141 — a republished source with identical rows keeps every file."""
    _run(gold, tmp_path)
    before = _files(tmp_path)
    gold.state = ("2023", "t2")  # published again; no figure differs

    summary = _run(gold, tmp_path)

    assert summary.outcomes[0].status == "unchanged"
    assert summary.files_written == 0
    assert _files(tmp_path) == before
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.gold_published_at == "t2"


def test_one_changed_row_replaces_one_partition_file_only(gold, tmp_path):
    """Covers: ETL-141 — one changed row replaces one partition file only."""
    _run(gold, tmp_path)
    before = _files(tmp_path)
    gold.db.execute("UPDATE gold SET value = 13 WHERE year = 1980")
    gold.state = ("2023", "t2")

    summary = _run(gold, tmp_path, full=False)

    after = _files(tmp_path)
    assert summary.files_written == 1
    added, gone = set(after) - set(before), set(before) - set(after)
    assert len(added) == 1 and "year=1980" in next(iter(added))
    # Every other file is untouched, and the replaced one was moved aside
    # under the same path, not deleted (rule 10).
    assert all(after[path] == before[path] for path in set(after) & set(before))
    assert len(gone) == 1
    moved = tmp_path / "superseded" / Path(next(iter(gone))).relative_to("data")
    assert moved.is_file()
    # The catalog reads the new snapshot only: the old 1980 file is not counted.
    assert _read(tmp_path, "SELECT count(*), sum(value) FROM fixture.observations") == [
        (5, Decimal("54397237597.340001"))
    ]


def test_a_full_run_still_rewrites_nothing_unchanged(gold, tmp_path):
    """Covers: ETL-141 — a full run still rewrites nothing unchanged."""
    _run(gold, tmp_path)
    before = _files(tmp_path)
    summary = _run(gold, tmp_path, full=True)
    assert summary.outcomes[0].status == "unchanged"
    assert _files(tmp_path) == before


def test_row_order_does_not_change_a_fingerprint_but_a_null_does(gold, tmp_path):
    """Covers: ETL-141 — row order does not change a fingerprint but a null does."""
    _run(gold, tmp_path)
    before = _files(tmp_path)
    rows = gold.db.execute("SELECT * FROM gold ORDER BY metric_code DESC").fetchall()
    gold.db.execute("DELETE FROM gold")
    gold.add(*rows)
    assert _run(gold, tmp_path, full=True).files_written == 0

    gold.db.execute("UPDATE gold SET note = NULL WHERE note = ''")
    assert _run(gold, tmp_path, full=True).files_written == 1
    assert len(_files(tmp_path)) == len(before)
    assert len(list((tmp_path / "superseded").rglob("*.parquet"))) == 1


def test_a_held_row_fails_the_dataset_and_publishes_nothing(gold, tmp_path):
    """Covers: ETL-141 — a held row fails the dataset and publishes nothing."""
    gold.add((2020, "55", "state:55|county:025", "m:a", Decimal(1), None, True))
    with pytest.raises(AnalyticsExportError, match="held condition"):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path) is None
    assert not any("year=2020" in path for path in _files(tmp_path))


def test_a_sum_that_differs_from_gold_publishes_nothing(gold, tmp_path):
    """Covers: ETL-141 — a sum that differs from gold publishes nothing."""
    gold.sum_offset = Decimal("0.0000001")
    with pytest.raises(AnalyticsExportError, match="did not survive"):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path) is None


def test_a_row_count_that_differs_from_gold_publishes_nothing(gold, tmp_path):
    """Covers: ETL-141 — a row count that differs from gold publishes nothing."""
    gold.miscount = 1
    with pytest.raises(AnalyticsExportError, match="gold has"):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path) is None


def test_a_failed_run_leaves_the_previous_snapshot_current(gold, tmp_path):
    """Covers: ETL-141 — a failed run leaves the previous snapshot current."""
    _run(gold, tmp_path)
    first = read_current_manifest(tmp_path)
    gold.add((2020, "55", "x", "m:a", Decimal(1), None, True))
    gold.state = ("2023", "t2")
    with pytest.raises(AnalyticsExportError):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path).snapshot_id == first.snapshot_id
    assert _read(tmp_path, "SELECT count(*) FROM fixture.observations") == [(5,)]


def test_a_moved_folder_reads_the_same_rows_without_a_rebuild(gold, tmp_path):
    """Covers: ETL-141 — a moved folder reads the same rows without a rebuild."""
    origin, moved = tmp_path / "h", tmp_path / "w"
    _run(gold, origin)
    build_catalog(origin)
    os.rename(origin, moved)

    connection = duckdb.connect(
        str(moved / "catalog" / "warehouse.duckdb"), read_only=True
    )
    try:
        connection.execute(f"SET file_search_path = '{moved.as_posix()}'")
        assert connection.execute(
            "SELECT count(*) FROM fixture.observations"
        ).fetchone() == (5,)
        fresh = connection.execute(
            "SELECT rows, files, newest_period, gold_published_at, kind "
            "FROM meta.freshness WHERE dataset = 'observations'"
        ).fetchone()
    finally:
        connection.close()
    assert fresh == (5, 4, "1990", "t1", "published")


def test_a_dataset_with_no_rows_is_an_empty_relation_not_an_error(tmp_path):
    """Covers: ETL-141 — a dataset with no rows is an empty relation not an error."""
    empty = StandInGold()
    _run(empty, tmp_path)
    assert _read(tmp_path, "SELECT count(*) FROM fixture.observations") == [(0,)]


def test_an_unset_root_is_refused(tmp_path):
    """Covers: ETL-141 — an unset root is refused."""
    with pytest.raises(AnalyticsExportError, match="ANALYTICS_EXPORT_ROOT is not set"):
        resolve_export_root(environment={})
    assert (
        resolve_export_root(environment={"ANALYTICS_EXPORT_ROOT": str(tmp_path)})
        == tmp_path
    )


def test_the_registry_reads_gold_only_and_names_no_dataset_twice():
    """Covers: ETL-141 — the registry reads gold only and names no dataset twice."""
    keys = [entry.key for entry in DATASETS]
    assert len(keys) == len(set(keys))
    assert all(entry.relation.startswith("gold") for entry in DATASETS)
    with pytest.raises(ValueError, match="gold only"):
        Dataset("x", "y", "silver_census.fact_demographics", None)
    with pytest.raises(ValueError, match="names its ADR"):
        Dataset("x", "y", "gold_x.y", None, kind=DERIVED)


def test_the_held_religion_studies_carry_their_lock():
    """Covers: ETL-141 — the held religion studies carry their lock."""
    entry = next(e for e in DATASETS if e.key == "religion_census.observations")
    assert entry.must_be_empty == "study_year >= 2000"


def test_folders_use_hive_names_and_a_null_key_is_the_hive_null(gold, tmp_path):
    """Covers: ETL-141 — folders use hive names and a null key is the hive null."""
    _run(gold, tmp_path)
    folders = {str(Path(path).parent) for path in _files(tmp_path)}
    assert "data/fixture/observations/year=1980/state_fips=55" in folders
    assert any(
        folder.endswith("state_fips=__HIVE_DEFAULT_PARTITION__") for folder in folders
    )


def test_a_leading_zero_and_a_null_key_survive_in_other_readers(gold, tmp_path):
    """Covers: ETL-141 — a leading zero and a null key survive in other readers."""
    gold.add((1980, "01", "state:01", "pop", Decimal(7), "", False))
    _run(gold, tmp_path)
    pattern = (tmp_path / "data/fixture/observations").as_posix() + "/**/*.parquet"

    # DuckDB with no catalog and nothing declared: the files carry the column.
    plain = duckdb.connect()
    codes = plain.execute(
        f"SELECT DISTINCT state_fips FROM read_parquet('{pattern}', "
        "hive_partitioning = true) ORDER BY 1 NULLS LAST"
    ).fetchall()
    assert codes == [("01",), ("27",), ("55",), (None,)]
    # The catalog skips folders on a declared key and returns the same text.
    assert _read(
        tmp_path,
        "SELECT state_fips, value FROM fixture.observations WHERE state_fips = '01'",
    ) == [("01", Decimal("7.000000"))]
    assert _read(
        tmp_path, "SELECT count(*) FROM fixture.observations WHERE state_fips IS NULL"
    ) != [(0,)]

    polars = pytest.importorskip("polars")
    frame = polars.scan_parquet(pattern, hive_partitioning=True).collect()
    assert frame.schema["state_fips"] == polars.String
    assert set(frame["state_fips"].to_list()) == {"01", "27", "55", None}


def test_the_manifest_lets_any_reader_list_and_check_the_files(gold, tmp_path):
    """Covers: ETL-141 — the manifest lets any reader list and check the files."""
    import json

    _run(gold, tmp_path)
    pointer = json.loads((tmp_path / "current.json").read_text(encoding="utf-8"))
    assert pointer["manifest"].startswith(MANIFEST_DIRECTORY + "/")
    document = json.loads((tmp_path / pointer["manifest"]).read_text(encoding="utf-8"))
    state = document["datasets"]["fixture.observations"]
    assert state["partition_by"] == ["year", "state_fips"]
    assert ["state_fips", "VARCHAR"] in state["columns"]
    listed = {item["path"] for item in state["files"]}
    assert listed == set(_files(tmp_path))
    for item in state["files"]:
        assert "\\" not in item["path"]
        assert sha256_of(tmp_path / item["path"]) == item["sha256"]
        assert (tmp_path / item["path"]).stat().st_size == item["bytes"]


def test_a_stray_file_of_the_exports_own_is_moved_aside_at_the_next_start(
    gold, tmp_path
):
    """Covers: ETL-141 — at the start of a run, even one that reads nothing, a
    file the export wrote that the snapshot does not name is moved aside. A
    file it has no record of writing is left, whatever its name."""
    _run(gold, tmp_path)
    folder = "fixture/observations/year=1980/state_fips=55"
    stray = tmp_path / "data" / folder / f"{'0' * 32}.parquet"
    stray.write_bytes(b"left by a run that stopped")
    with open(tmp_path / WRITTEN_LIST, "a", encoding="utf-8") as written:
        written.write(
            f"{stray.relative_to(tmp_path).as_posix()}\t{stray.stat().st_size}\t{sha256_of(stray)}\n"
        )
    others = [
        tmp_path / "data" / folder / "notes.parquet",
        tmp_path / "data" / folder / f"{'1' * 32}.parquet",  # named like ours
    ]
    for other in others:
        other.write_bytes(b"an analyst's own file")

    assert _run(gold, tmp_path).outcomes[0].status == "skipped"

    assert not stray.exists() and all(other.exists() for other in others)
    kept = tmp_path / "superseded" / folder / stray.name
    assert kept.read_bytes() == b"left by a run that stopped"
    # The one a folder reader would count is reported; the other is no Parquet name of ours.
    assert unrecorded_files(tmp_path) == [others[1].relative_to(tmp_path).as_posix()]
    for other in others:
        other.unlink()
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert {item.path for item in state.files} == set(_files(tmp_path))


def test_a_partition_value_that_cannot_be_a_folder_name_stops_the_export(tmp_path):
    """Covers: ETL-141 — a partition value that cannot be a folder name stops the export."""
    gold = StandInGold()
    gold.add((1980, "New York", "state:36", "pop", Decimal(1), "", False))
    with pytest.raises(AnalyticsExportError, match="cannot be used as a folder name"):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path) is None


def test_scratch_is_outside_the_root_and_nothing_is_left_in_it(gold, tmp_path):
    """Covers: ETL-141 — scratch is outside the root and nothing is left in it."""
    root, scratch = tmp_path / "root", tmp_path / "scratch"
    scratch.mkdir()
    _run(gold, root, scratch_directory=scratch)
    assert list(scratch.iterdir()) == []
    assert sorted(path.name for path in root.iterdir()) == [
        "current.json",
        "data",
        "manifests",
        "progress",
        "unpublished",
    ]


def test_a_root_that_is_not_a_folder_is_refused(tmp_path):
    """Covers: ETL-141 — a root that is not a folder is refused."""
    with pytest.raises(ExportTargetError, match="Only a folder is supported"):
        open_target("s3://bucket/warehouse_analytics")
    assert open_target(tmp_path).root == tmp_path


def test_a_pilot_exports_only_the_chosen_partitions_and_is_never_skipped(
    gold, tmp_path
):
    """Covers: ETL-141 — a pilot exports only the chosen partitions and is never skipped."""
    pilot = _run(gold, tmp_path, only={"year": "1980"})
    assert pilot.files_written == 1
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.complete is False and state.rows == 1

    # Nothing published since, yet the rest is read: a pilot is not the dataset.
    rest = _run(gold, tmp_path)
    assert rest.files_written == 3
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.complete is True and state.rows == 5

    # A later limited run keeps every other partition's file in the snapshot.
    before = _files(tmp_path)
    gold.db.execute("UPDATE gold SET value = 13 WHERE year = 1980")
    again = _run(gold, tmp_path, only={"year": "1980"})
    assert again.files_written == 1
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.rows == 5 and state.complete is False
    assert len(set(_files(tmp_path)) & set(before)) == 3

    with pytest.raises(AnalyticsExportError, match="not partitioned by"):
        _run(gold, tmp_path, only={"metric_code": "m:a"})


def test_a_limited_run_that_would_change_the_columns_is_refused(gold, tmp_path):
    """Covers: ETL-141 — a limited run never drops the other partitions from the snapshot."""
    _run(gold, tmp_path)
    before = _files(tmp_path)
    gold.offered = [*COLUMNS[:-1], ("held", "VARCHAR")]
    with pytest.raises(AnalyticsExportError, match="without --only"):
        _run(gold, tmp_path, only={"year": "1980"})
    assert _files(tmp_path) == before
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.complete is True and state.rows == 5


def test_an_unsized_numeric_is_sized_to_its_values_and_never_rounded():
    """Covers: ETL-141 — an unsized numeric is sized to its values and never rounded."""
    # Postgres describes `numeric` with no precision as 65535, 65535: the
    # first pilot passed that to DuckDB as a decimal size and failed.
    assert not declared_size(65535, 65535)
    assert not declared_size(None, None)
    assert declared_size(12, 3)
    assert sized_decimal(11, 2) == "DECIMAL(18,2)"
    assert sized_decimal(20, 1) == "DECIMAL(38,1)"
    assert sized_decimal(0, 13) == "DECIMAL(18,13)"
    with pytest.raises(ValueError, match="more than a 38-digit decimal holds"):
        sized_decimal(20, 19)


def test_a_measured_column_never_narrows(gold, tmp_path):
    """Covers: ETL-141 — a measured column never narrows."""
    assert widest_decimal("DECIMAL(12,3)", "DECIMAL(12,3)") == "DECIMAL(12,3)"
    assert widest_decimal("DECIMAL(10,2)", "DECIMAL(12,6)") == "DECIMAL(18,6)"
    # Both ranges must fit: 16 digits before the point and 6 after need 38.
    assert widest_decimal("DECIMAL(18,2)", "DECIMAL(18,6)") == "DECIMAL(38,6)"
    assert widest_decimal("DECIMAL(18,13)", "DECIMAL(38,1)") == "DECIMAL(38,13)"

    _run(gold, tmp_path)
    before = _files(tmp_path)
    # Measured again on fewer rows, the reader would now offer a narrower type.
    gold.offered = [
        (name, "DECIMAL(18,2)" if name == "value" else kind) for name, kind in COLUMNS
    ]
    assert _run(gold, tmp_path, full=True).files_written == 0
    assert _files(tmp_path) == before
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert ["value", "DECIMAL(38,6)"] in state.columns


def test_a_float_derived_column_is_carried_as_a_float_not_summed(tmp_path):
    """Covers: ETL-141 — a float derived column is carried as a float not summed."""
    entry = next(e for e in DATASETS if e.key == "census_acs.observations")
    assert entry.doubles == ("margin_of_error_pct",)
    with pytest.raises(ValueError, match="not a plain identifier"):
        Dataset("x", "y", "gold_x.y", None, doubles=("a; drop",))


def test_a_stopped_dataset_resumes_at_the_next_partition(gold, tmp_path):
    """Covers: ETL-141 — a stopped dataset resumes at the next partition."""
    reads: list[dict] = []
    original = gold.write_csv

    def failing_third(dataset, columns, keys, path):
        reads.append(dict(keys))
        if len(reads) == 3:
            raise RuntimeError("stack shut down")
        original(dataset, columns, keys, path)

    gold.write_csv = failing_third
    with pytest.raises(RuntimeError, match="stack shut down"):
        _run(gold, tmp_path)
    assert read_current_manifest(tmp_path) is None  # nothing published yet
    # Written, and outside data/ until a manifest names them.
    assert _files(tmp_path) == {}
    assert len(list((tmp_path / "unpublished").rglob("*.parquet"))) == 2

    reads.clear()
    gold.write_csv = lambda *args: (reads.append(dict(args[2])), original(*args))
    summary = _run(gold, tmp_path)

    # Only the partitions not finished before the stop are read again.
    assert len(reads) == 2
    state = read_current_manifest(tmp_path).datasets["fixture.observations"]
    assert state.rows == 5 and len(state.files) == 4
    assert summary.outcomes[0].status == "changed"

    # A finished pass is not resumed: the next run checks every partition.
    reads.clear()
    _run(gold, tmp_path, full=True)
    assert len(reads) == 4


def test_a_high_scale_decimal_sums_exactly_without_overflow():
    """Covers: ETL-141 — a DECIMAL(38,37) column that overflows DuckDB's sum is still checked exactly."""
    from data_ingestion_toolbox.analytics_export.export import _exact_sum

    engine = duckdb.connect()
    share = "0.9876543210987654321098765432109876543"
    engine.execute(
        f"CREATE TABLE stage AS SELECT '{share}'::DECIMAL(38,37) AS share, "
        "NULL::DECIMAL(38,37) AS empty, 2::DECIMAL(18,0) AS small FROM range(50)"
    )
    with pytest.raises(duckdb.OutOfRangeException):
        engine.execute("SELECT sum(share) FROM stage").fetchone()
    assert _exact_sum(engine, "share") == Decimal(
        "49.382716054938271605493827160549382715"
    )
    assert _exact_sum(engine, "empty") is None
    assert _exact_sum(engine, "small") == Decimal(100)
