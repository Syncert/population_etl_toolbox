# Operating the Parquet export

## Before enabling

Keep both export DAGs paused until the owner approves activation and the
Airflow 2.9.3 scheduler tests pass. New DAGs start paused. Airflow keeps an
existing DAG's pause state across upgrades, so check it before deploying.

The internal, external and Airflow-only Compose stacks create the shared
pool in `airflow-init`. On a separately managed scheduler, provision it once
with the same command and verify that the slot count stays at one.

```sh
airflow pools set analytics_export_writer 1 "One Parquet writer per export root"
```

Make the same writable folder visible to the harvest and both export tasks.
The main Compose stacks mount `ANALYTICS_HOST_DIR` at `/opt/analytics`.
Set `ANALYTICS_EXPORT_ROOT` to the path inside the container, through the
environment or Airflow Variable. An unset root skips the outlet and exports.
An inaccessible configured root fails. The export requires the gold-only
`ANALYTICS_EXPORT_DB_USER` or serving login. No additional grants are needed.

After a harvest processes events, its second task reads the glossary once
and replaces `published.json`. Its success signals `analytics_export`.
On a failed write, fix the mount and retry just `publish_export_states`.
A harvest without work sends nothing. After approval unpause the export
DAGs. There is no hourly fallback. If necessary trigger the incremental
DAG once for a publication missed while paused.

## Check the copy

Run `python -m scripts.analytics_export --root <folder> --status` from
the checkout. No live stack is needed. In DuckDB, set `file_search_path`
to the export root and query `meta.export_status` and
`meta.export_status_overall`. Rebuild a pre-upgrade catalog once using
`python -m scripts.analytics_catalog --root <folder>` while the writers
are idle. See [ADR-0016, rule 7](../decisions/0016-gold-is-exported-to-parquet-for-analysis-off-the-warehouse.md)
for all five states. Status checks sizes without re-hashing contents.
A stale list can miss the last load. The list and checks cover the whole
registry even when `ANALYTICS_EXPORT_SOURCES` limits the Airflow runs.

### DuckDB UI

For clients without `file_search_path`, run
`python -m scripts.build_ui_catalog --root <folder>` after each export.
Attach `workspace/warehouse_catalog.duckdb` read-only. The UI catalog
uses absolute paths. Detach before rebuilding. A displaced write-ahead
log is kept as `replaced-*.wal` beside it, as in ADR-0016.

## Weekly operator check

A gold view correction without a publication requires a full check.
Use Trigger DAG in the Airflow UI or run the following command.

```sh
airflow dags trigger analytics_export_full
```

No timer starts it. Check task success as well as days since the last
pass. The recorded time means all selected datasets were attempted.
A dataset error still fails the task. Both DAGs exclude the long ACS
observations dataset. It can remain behind until its own run. Pause both
DAGs and wait for both to finish before running any command-line export,
including `python -m scripts.analytics_export --dataset census_acs.observations`.
The CLI has no pool protection or lock file.

## Before shutdown

Stop initiating loads. Keep the warehouse, scheduler and Airflow metadata
database available. Run from a location where the env file's database
hosts resolve and the root is mounted. Override the host settings and
`--root` for a host shell if necessary.

```sh
python -m scripts.analytics_export --env-file infra/docker/stack.env --wait-current --timeout 900
```

The command only observes. It uses the existing `PUBLIC_DATA_DB_*`
settings (falling back to `ANALYTICS_DB_*`) to read event state and
`AIRFLOW_METADATA_DB_*` for DAG runs in read-only sessions. It never
uses the gold reader for control tables. The 900-second default allows
the ten-minute harvest to run. Use zero for a single check. Exit zero
requires no pending, processing or failed event, neither export DAG nor
`glossary_harvest` queued or running, and overall `current` or
`current_except_long_run`. Timeout names the blockers. Investigate a failed
harvest or stale list before shutdown. A failed event is retried by every
harvest, so it holds the check until its cause is fixed. An event left
`processing` by a harvest that was killed is claimed again by the next
harvest that finds no other harvest alive, so it holds the check for at most
one harvest interval. While `analytics_export` is paused, a load leaves the status
`behind` and this check waits its whole timeout: use `--status` instead
until the DAG is turned on.

**A failed event.** A timeout caused by failed events names each one's
source and stored error. Every harvest tries a failed event again, so fix
the cause (most often a publisher the registry does not know) and let the
next harvest pass. An event that can never succeed, for a source that no
longer publishes, is retired by the warehouse owner, by hand and by name:

```sql
UPDATE control.publisher_ready_event
   SET status = 'superseded'
 WHERE status = 'failed' AND source_code = '<SOURCE_CODE>';
```

This is a point-in-time observation. It cannot prevent another load
starting or detect a completed load absent from the publication list.
