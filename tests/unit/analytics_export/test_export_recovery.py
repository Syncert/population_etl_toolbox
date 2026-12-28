"""A run stopped at any step is put right by the next ordinary run, from the
files on disk and the current manifest alone. Covers: ETL-141."""

from __future__ import annotations

import shutil

import duckdb
import pytest

from data_ingestion_toolbox.analytics_export import read_current_manifest, scheduled
from data_ingestion_toolbox.analytics_export.export import (
    WRITTEN_LIST,
    AnalyticsExportError,
)
from data_ingestion_toolbox.analytics_export.reader import PostgresGoldReader
from data_ingestion_toolbox.analytics_export.target import DirectoryTarget
from scripts import analytics_export as cli
from tests.unit.analytics_export.test_export import FACTS, _clock
from tests.unit.analytics_export.test_export_faults_20261228 import (
    VIEW_NOW,
    _Connection,
    _Cursor,
)
from tests.unit.analytics_export.test_pr448_breakers import (
    MAIN,
    NEW,
    OLD,
    PowerCut,
    block_install,
    interrupt,
    rows,
)

pytestmark = pytest.mark.unit

#: Each durable step of a run; `test_pr448_breakers` cuts at the hooks
#: between them (and at these) for a run that follows a new publication.
STEPS = (
    "unpublished",
    "progress",
    "data",
    "manifests",
    "current.json",
    "finished",
    "_stray_files",
    "built",
    "catalog",
    "superseded",
)
LATER = [(year, value + 100) for year, value in NEW]


def folder_rows(root):
    """What a reader that knows nothing of the manifest gets from `data/`."""
    paths = [str(path) for path in (root / "data").rglob("*.parquet")]
    with duckdb.connect() as db:
        return db.execute(
            "SELECT year, value::INT FROM read_parquet(?, hive_partitioning=false) "
            "ORDER BY year, value",
            [paths],
        ).fetchall()


def manifest_rows(root):
    state = read_current_manifest(root).datasets[FACTS.key]
    paths = [str(root / item.path) for item in state.files]
    with duckdb.connect() as db:
        return db.execute(
            "SELECT year, value::INT FROM read_parquet(?, hive_partitioning=false) "
            "ORDER BY year",
            [paths],
        ).fetchall()


def test_a_cut_at_every_step_is_put_right_by_one_ordinary_run(window, monkeypatch):
    """Covers: ETL-141. Every count of every durable step, until the run no
    longer reaches it. The cut run is a `--full` over rows that changed
    without a new publication, so the ordinary run after it skips the
    dataset: a reader of the folder must then see one set of rows, never
    both, and a later `--full` must read gold again."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    pristine = root.parent / "pristine"
    shutil.copytree(root, pristine)
    cuts = []
    for step in STEPS:
        for count in range(1, 12):
            where = f"{step} {count}"
            shutil.rmtree(root)
            shutil.copytree(pristine, root)
            with monkeypatch.context() as patch:
                interrupt(patch, root, (step, count))
                try:
                    run("--full")
                except PowerCut:
                    cuts.append(where)
                else:
                    break
            assert rows(root, MAIN) in (OLD, NEW), f"{where}: a view names a gone file"

            run()  # ordinary: no --full

            published = manifest_rows(root)
            assert published in (OLD, NEW), where
            assert rows(root, MAIN) == published, where
            assert folder_rows(root) == published, where

            # Rows changed with no new publication: a later --full must
            # read them, not resume from what the cut pass read.
            gold.db.execute("UPDATE gold SET value = value + 100")
            run("--full")
            assert rows(root, MAIN) == folder_rows(root) == LATER, where
            assert not list((root / "unpublished").rglob("*.parquet")), where
            gold.db.execute("UPDATE gold SET value = value - 100")
    reached = {where.split()[0] for where in cuts}
    assert reached == set(STEPS), f"never reached: {set(STEPS) - reached}"
    assert len(cuts) >= 19, cuts


def _parquet(root, folder):
    return sorted(path.name for path in (root / folder).rglob("*.parquet"))


def test_a_file_written_but_not_yet_in_a_checkpoint_is_still_known_as_ours(
    window, monkeypatch
):
    """Covers: ETL-141. Cut between writing a file and recording it in the
    checkpoint, then gold publishes other rows, so nothing takes the file
    up again. It is on the list of written files, so it is moved aside."""
    root, gold, run = window
    with monkeypatch.context() as patch:
        interrupt(patch, root, ("unpublished", 1))
        with pytest.raises(PowerCut):
            run()
    (orphan,) = _parquet(root, "unpublished")
    gold.db.execute("UPDATE gold SET value = value + 100")
    gold.state = ("2023", "t3")
    run()
    assert not _parquet(root, "unpublished")
    assert orphan in _parquet(root, "superseded")
    assert rows(root, MAIN) == folder_rows(root) == LATER


def test_a_file_the_export_did_not_write_is_left_and_named_every_run(window, capsys):
    """Covers: ETL-141. Named like the export's files, in a dataset's folder,
    and in no record of this root: it stays, and the run says so, because a
    read of the folder counts it."""
    root, gold, run = window
    theirs = "data/fixture/observations/year=1980/state_fips=55/" + "ab" * 16
    (root / f"{theirs}.parquet").write_bytes(b"an analyst's")
    for state in (("2023", "t2"), ("2023", "t2")):  # a change, then a skip
        gold.state = state
        capsys.readouterr()
        run()
        output = capsys.readouterr().out
        assert "this export did not write" in output and theirs in output
        assert (root / f"{theirs}.parquet").read_bytes() == b"an analyst's"
    assert rows(root, MAIN) == NEW


def test_a_root_from_before_the_list_of_written_files_is_settled_from_its_manifests(
    window,
):
    """Covers: ETL-141. The files of a root exported before the list existed
    are known from the manifests that named them."""
    root, _, run = window
    (root / WRITTEN_LIST).unlink()
    run()
    assert rows(root, MAIN) == folder_rows(root) == NEW
    assert len(_parquet(root, "superseded")) == 2


def test_a_folder_spelled_in_another_case_is_the_snapshots_own(window, monkeypatch):
    """Covers: ETL-141. A Windows drive lists a folder as it was first
    spelled, which need not be how the manifest spells it. Such a path is
    the published file, not a stray, and stays."""
    root, gold, run = window
    gold.state = ("2023", "t1")
    files = DirectoryTarget.files

    def as_windows_lists_it(self, directory):
        return [
            path.replace("observations", "Observations")
            for path in files(self, directory)
        ]

    monkeypatch.setattr(DirectoryTarget, "files", as_windows_lists_it)
    run()  # skips; the start of the run compares data/ with the manifest
    assert not _parquet(root, "superseded")
    assert rows(root, MAIN) == folder_rows(root) == OLD


def test_only_files_the_export_built_are_removed_or_moved(window, monkeypatch):
    """Covers: ETL-141. An analyst's database, a backup, a file that only looks like one of
    the export's, and a foreign file under `data/` survive a held-open
    catalog, the run that replaces it, and a run that skips everything."""
    root, gold, run = window
    directory = root / MAIN.parent
    theirs = [
        directory / "warehouse-analysis.duckdb",
        directory / "warehouse-20261206T120000Z.duckdb",  # named like ours
    ]
    for path in theirs:
        with duckdb.connect(str(path)) as db:
            db.execute("CREATE TABLE notes AS SELECT 42 AS keep_me")
    theirs.append(directory / "warehouse-20261206T120000Z.duckdb.bak")
    shutil.copyfile(root / MAIN, theirs[-1])
    theirs.append(root / "data/fixture/observations/notes.parquet")
    theirs[-1].write_bytes(b"not the export's")
    before = {path: path.read_bytes() for path in theirs}

    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 3)
        run()  # leaves an alternate of the export's own
    (alternate,) = set(directory.glob("warehouse-*.duckdb")) - set(theirs)
    gold.state = ("2023", "t3")
    run()  # puts a catalog in place and retires the alternate
    run()  # skips everything

    assert not alternate.exists()
    assert {path: path.read_bytes() for path in theirs} == before
    assert rows(root, MAIN) == NEW


def test_a_held_open_catalog_never_overwrites_a_file_that_is_not_ours(
    window, monkeypatch
):
    """Covers: ETL-141."""
    root, _, run = window
    # The alternate's name for this fixture's next snapshot, taken by a
    # file the export did not build.
    taken = root / MAIN.parent / "warehouse-20261206T120002Z.duckdb"
    taken.write_bytes(b"someone's file")
    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 3)
        with pytest.raises(FileExistsError, match="not a catalog this export built"):
            run()
    assert taken.read_bytes() == b"someone's file"
    assert rows(root, MAIN) == OLD
    taken.unlink()
    run()
    assert rows(root, MAIN) == folder_rows(root) == NEW


def _stale_catalog(root, gold, run, monkeypatch):
    """A published snapshot whose catalog was never put in place."""
    gold.add((1995, "55", "county:025", "m:a", 3, None, False))
    with monkeypatch.context() as patch:
        block_install(patch, root, [OSError] * 3)
        with pytest.raises(OSError, match="injected"):
            run()
    assert read_current_manifest(root).datasets[FACTS.key].rows == 3
    assert len(rows(root, MAIN)) == 2


def test_a_skipping_run_that_cannot_repair_the_catalog_fails(
    window, monkeypatch, capsys
):
    """Covers: ETL-141. Both tries of an all-skip run fail to build: exit 1, said plainly.
    Held open by another program instead: deferred, exit 0."""
    root, gold, run = window
    _stale_catalog(root, gold, run, monkeypatch)
    with monkeypatch.context() as patch:
        block_install(patch, root, [OSError] * 2)
        assert cli.main() == 1
    output = capsys.readouterr().out
    assert "skipped" in output and "the catalog is out of date: OSError" in output
    assert len(rows(root, MAIN)) == 2

    with monkeypatch.context() as patch:
        block_install(patch, root, [PermissionError] * 2)
        assert cli.main() == 0
    assert cli.main() == 0
    assert len(rows(root, MAIN)) == 3


def test_the_hourly_run_fails_when_it_cannot_repair_the_catalog(window, monkeypatch):
    """Covers: ETL-141."""
    root, gold, run = window
    gold.state = (VIEW_NOW[0], VIEW_NOW[1].isoformat())
    _stale_catalog(root, gold, run, monkeypatch)
    monkeypatch.setattr(_Cursor, "fetchall", lambda self: [("gold_fixture", *VIEW_NOW)])
    monkeypatch.setattr(scheduled, "scheduled_datasets", lambda sources: [FACTS])
    monkeypatch.setattr(scheduled, "full_pass_due", lambda root, now: False)
    for method in ("columns", "partitions", "write_csv", "figures"):
        monkeypatch.setattr(PostgresGoldReader, method, getattr(gold, method))

    def hourly():
        return scheduled.run_scheduled_export(
            {
                "ANALYTICS_EXPORT_ROOT": str(root),
                "ANALYTICS_DUCKDB_MEMORY_LIMIT": "512MB",
            },
            now=_clock(),
            export=cli.export_datasets,
            connection_factory=lambda env: lambda: _Connection([]),
        )

    with monkeypatch.context() as patch:
        block_install(patch, root, [OSError] * 2)
        with pytest.raises(AnalyticsExportError, match="the catalog is out of date"):
            hourly()
    assert hourly().status == "unchanged"
    assert len(rows(root, MAIN)) == 3
