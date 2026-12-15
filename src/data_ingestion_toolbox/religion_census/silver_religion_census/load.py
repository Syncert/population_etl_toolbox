"""Replay one captured religion census release into silver and publish it.

A replay parses each registered study from its captured files, records the
study's groups and areas (an area is ``resolved`` when the shared geography
holds its FIPS code, else ``unmapped`` and still kept), and writes a figure
only when its published text is new or differs from the newest published
revision (CHURN RULE). One study at a time is parsed and staged, so memory
holds one study's figures. The replay is one transaction and commits only
when every area row of every study is stored or set aside; a file that
cannot be read as registered sets the whole release aside (``quarantined``).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from psycopg2.extras import execute_values

from data_ingestion_toolbox.capture import load_captured_payload

from .. import registry
from ..registry import MEASURES, PARSER_CONTRACT_VERSION, Study
from .parse import Figure, ParsedStudy, parse_arda_study, parse_usrc_2020

PUBLISHER_SCHEMA = "gold_religion_census"


class ReligionCensusReconciliationError(RuntimeError):
    """A replay that cannot account for every captured file or row."""


def parse_study(registered: Study, payloads: dict[str, bytes]) -> ParsedStudy:
    """Parse one registered study from its captured files, keyed by file key."""
    if registered.layout == "arda_dta":
        dta = next(f for f in registered.files if f.kind == "dta")
        codebook = next(f for f in registered.files if f.kind == "codebook")
        return parse_arda_study(
            registered,
            dta_bytes=payloads[dta.file_key],
            codebook_bytes=payloads[codebook.file_key],
        )
    return parse_usrc_2020(
        registered,
        summaries=payloads["usrc2020:summaries"],
        group_detail=payloads["usrc2020:group_detail"],
    )


def _upsert_reference(cursor: Any) -> None:
    execute_values(
        cursor,
        """
        INSERT INTO silver_religion_census.dim_measure (
            measure_id, measure_label, unit, basis, parser_contract_version
        ) VALUES %s
        ON CONFLICT (measure_id) DO UPDATE SET
            measure_label = EXCLUDED.measure_label,
            unit = EXCLUDED.unit,
            basis = EXCLUDED.basis,
            parser_contract_version = EXCLUDED.parser_contract_version,
            updated_at = NOW()
        WHERE (silver_religion_census.dim_measure.measure_label,
               silver_religion_census.dim_measure.unit,
               silver_religion_census.dim_measure.basis,
               silver_religion_census.dim_measure.parser_contract_version)
              IS DISTINCT FROM
              (EXCLUDED.measure_label, EXCLUDED.unit, EXCLUDED.basis,
               EXCLUDED.parser_contract_version)
        """,
        [
            (m.measure_id, m.label, m.unit, m.basis, PARSER_CONTRACT_VERSION)
            for m in MEASURES
        ],
    )
    execute_values(
        cursor,
        """
        INSERT INTO silver_religion_census.study (
            study_key, study_year, title, publisher, publication,
            participation_note, parser_contract_version
        ) VALUES %s
        ON CONFLICT (study_key) DO UPDATE SET
            study_year = EXCLUDED.study_year,
            title = EXCLUDED.title,
            publisher = EXCLUDED.publisher,
            publication = EXCLUDED.publication,
            participation_note = EXCLUDED.participation_note,
            parser_contract_version = EXCLUDED.parser_contract_version,
            updated_at = NOW()
        WHERE (silver_religion_census.study.study_year,
               silver_religion_census.study.title,
               silver_religion_census.study.publisher,
               silver_religion_census.study.publication,
               silver_religion_census.study.participation_note,
               silver_religion_census.study.parser_contract_version)
              IS DISTINCT FROM
              (EXCLUDED.study_year, EXCLUDED.title, EXCLUDED.publisher,
               EXCLUDED.publication, EXCLUDED.participation_note,
               EXCLUDED.parser_contract_version)
        """,
        [
            (
                s.study_key,
                s.study_year,
                s.title,
                s.publisher,
                s.publication,
                s.participation_note,
                PARSER_CONTRACT_VERSION,
            )
            for s in registry.STUDIES
        ],
    )


def _record_study(cursor: Any, parsed: ParsedStudy) -> None:
    groups = list(parsed.groups.values())
    execute_values(
        cursor,
        """
        INSERT INTO silver_religion_census.study_group (
            study_key, group_key, group_label, group_kind, group_note, denomination_code
        ) VALUES %s
        ON CONFLICT (study_key, group_key) DO UPDATE SET
            group_label = EXCLUDED.group_label,
            group_kind = EXCLUDED.group_kind,
            group_note = EXCLUDED.group_note,
            denomination_code = EXCLUDED.denomination_code,
            updated_at = NOW()
        WHERE (silver_religion_census.study_group.group_label,
               silver_religion_census.study_group.group_kind,
               silver_religion_census.study_group.group_note,
               silver_religion_census.study_group.denomination_code)
              IS DISTINCT FROM
              (EXCLUDED.group_label, EXCLUDED.group_kind, EXCLUDED.group_note,
               EXCLUDED.denomination_code)
        """,
        [
            (
                parsed.study_key,
                g.group_key,
                g.group_label,
                g.group_kind,
                g.group_note,
                g.denomination_code,
            )
            for g in groups
        ],
    )
    areas = list(parsed.areas.values())
    cursor.execute(
        "SELECT geo_id FROM silver_ref.dim_geo_entity WHERE geo_id = ANY(%s)",
        (sorted({a.geo_id for a in areas}),),
    )
    known = {row[0] for row in cursor.fetchall()}
    execute_values(
        cursor,
        """
        INSERT INTO silver_religion_census.area (
            study_key, geo_level, source_area, area_name, geo_id, geography_status
        ) VALUES %s
        ON CONFLICT (study_key, geo_level, source_area) DO UPDATE SET
            area_name = EXCLUDED.area_name,
            geo_id = EXCLUDED.geo_id,
            geography_status = EXCLUDED.geography_status,
            updated_at = NOW()
        WHERE (silver_religion_census.area.area_name,
               silver_religion_census.area.geo_id,
               silver_religion_census.area.geography_status)
              IS DISTINCT FROM
              (EXCLUDED.area_name, EXCLUDED.geo_id, EXCLUDED.geography_status)
        """,
        [
            (
                parsed.study_key,
                a.geo_level,
                a.source_area,
                a.area_name,
                a.geo_id,
                "resolved" if a.geo_id in known else "unmapped",
            )
            for a in areas
        ],
        page_size=5_000,
    )
    reporting = {
        f.group_key
        for f in parsed.figures
        if f.group_key != "ALL" and f.measure_id == "adherents" and f.value is not None
    }
    cursor.execute(
        """
        UPDATE silver_religion_census.study
           SET group_count = %s, adherent_group_count = %s, updated_at = NOW()
         WHERE study_key = %s
           AND (group_count, adherent_group_count) IS DISTINCT FROM (%s, %s)
        """,
        (
            sum(1 for g in groups if g.group_kind == "body"),
            len(reporting & {g.group_key for g in groups if g.group_kind == "body"}),
            parsed.study_key,
            sum(1 for g in groups if g.group_kind == "body"),
            len(reporting & {g.group_key for g in groups if g.group_kind == "body"}),
        ),
    )


_STAGE_SQL = """
    CREATE TEMP TABLE religion_census_stage (
        study_key TEXT, geo_level TEXT, source_area TEXT, group_key TEXT,
        measure_id TEXT, capture_id UUID, source_row_index INTEGER,
        source_variable TEXT, value_source TEXT, value NUMERIC, value_status TEXT
    ) ON COMMIT DROP
"""

#: A figure is written only when it is new or its published text changed
#: since the newest published revision.
_CHANGED_SQL = """
    INSERT INTO silver_religion_census.figure (
        study_key, geo_level, source_area, group_key, measure_id, release_id,
        capture_id, source_row_index, source_variable, value_source, value,
        value_status
    )
    SELECT stage.study_key, stage.geo_level, stage.source_area, stage.group_key,
           stage.measure_id, %(release_id)s, stage.capture_id,
           stage.source_row_index, stage.source_variable, stage.value_source,
           stage.value, stage.value_status
    FROM religion_census_stage AS stage
    LEFT JOIN LATERAL (
        SELECT TRUE AS found, figure.value_source
        FROM silver_religion_census.figure AS figure
        JOIN control.religion_census_release AS release
          ON release.release_id = figure.release_id
        WHERE release.status = 'published'
          AND figure.study_key = stage.study_key
          AND figure.geo_level = stage.geo_level
          AND figure.source_area = stage.source_area
          AND figure.group_key = stage.group_key
          AND figure.measure_id = stage.measure_id
        ORDER BY release.published_at DESC
        LIMIT 1
    ) AS newest ON TRUE
    WHERE newest.found IS NULL OR newest.value_source IS DISTINCT FROM stage.value_source
"""


def _capture_of(figure: Figure, captures: dict[str, str]) -> str:
    """The capture a figure was read from: the Stata file, or its workbook."""
    if figure.source_variable.startswith("2020 Group"):
        return captures["usrc2020:group_detail"]
    if figure.source_variable.startswith("2020 "):
        return captures["usrc2020:summaries"]
    return next(capture for key, capture in captures.items() if key.endswith(":dta"))


def _stage(cursor: Any, parsed: ParsedStudy, captures: dict[str, str]) -> None:
    dta_capture = next(
        (capture for key, capture in captures.items() if key.endswith(":dta")), None
    )
    values = []
    for figure in parsed.figures:
        capture_id = dta_capture or _capture_of(figure, captures)
        values.append(
            (
                parsed.study_key,
                figure.geo_level,
                figure.source_area,
                figure.group_key,
                figure.measure_id,
                capture_id,
                figure.source_row_index,
                figure.source_variable,
                figure.value_source,
                figure.value,
                figure.value_status,
            )
        )
    if values:
        execute_values(
            cursor,
            """
            INSERT INTO religion_census_stage (
                study_key, geo_level, source_area, group_key, measure_id,
                capture_id, source_row_index, source_variable, value_source,
                value, value_status
            ) VALUES %s
            """,
            values,
            page_size=10_000,
        )


def _quarantine(
    cursor: Any, release_id: UUID, run_id: str, parsed: ParsedStudy
) -> None:
    if not parsed.set_aside:
        return
    execute_values(
        cursor,
        """
        INSERT INTO silver_religion_census.quarantine (
            release_id, run_id, study_key, file_key, source_row_index,
            error_code, error_summary
        ) VALUES %s
        ON CONFLICT (release_id, file_key, source_row_index, error_code) DO NOTHING
        """,
        [
            (
                str(release_id),
                run_id,
                parsed.study_key,
                item.file_key,
                item.source_row_index,
                item.error_code,
                item.error_summary,
            )
            for item in parsed.set_aside
        ],
    )


def replay_release(factory: Callable[[], Any], *, release_id: UUID) -> int:
    """Parse and conform one captured release; return the figures written."""
    connection = factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, run_id::TEXT FROM control.religion_census_release
                WHERE release_id = %s
                """,
                (str(release_id),),
            )
            found = cursor.fetchone()
            if found is None:
                raise ReligionCensusReconciliationError(f"no release {release_id}")
            status, run_id = found
            if status != "captured":
                return 0
            _upsert_reference(cursor)
            for relation in ("figure", "quarantine"):
                cursor.execute(
                    f"DELETE FROM silver_religion_census.{relation} WHERE release_id = %s",
                    (str(release_id),),
                )
            cursor.execute(
                """
                SELECT file_key, study_key, capture_id::TEXT
                FROM control.religion_census_file WHERE release_id = %s
                """,
                (str(release_id),),
            )
            files = {row[0]: (row[1], row[2]) for row in cursor.fetchall()}
            expected = {f.file_key for s in registry.STUDIES for f in s.files}
            if set(files) != expected:
                raise ReligionCensusReconciliationError(
                    f"release {release_id} holds {len(files)} of {len(expected)} files"
                )
            cursor.execute(_STAGE_SQL)
            area_rows = figure_total = 0
            for registered in registry.STUDIES:
                captures = {f.file_key: files[f.file_key][1] for f in registered.files}
                payloads = {
                    key: load_captured_payload(factory, UUID(capture_id))
                    for key, capture_id in captures.items()
                }
                parsed = parse_study(registered, payloads)
                del payloads
                _quarantine(cursor, release_id, run_id, parsed)
                if parsed.whole_file_set_aside:
                    cursor.execute(
                        """
                        UPDATE control.religion_census_release
                           SET status = 'quarantined', updated_at = NOW()
                         WHERE release_id = %s
                        """,
                        (str(release_id),),
                    )
                    connection.commit()
                    return 0
                for registered_file in registered.files:
                    if registered_file.kind in ("dta", "xlsx"):
                        cursor.execute(
                            """
                            UPDATE control.religion_census_file SET text_encoding = %s
                            WHERE release_id = %s AND file_key = %s
                              AND text_encoding IS DISTINCT FROM %s
                            """,
                            (
                                parsed.text_encoding,
                                str(release_id),
                                registered_file.file_key,
                                parsed.text_encoding,
                            ),
                        )
                set_aside_rows = {
                    (item.file_key, item.source_row_index) for item in parsed.set_aside
                }
                if registered.layout == "arda_dta" and (
                    len(parsed.areas) + len(set_aside_rows) != parsed.row_count
                ):
                    raise ReligionCensusReconciliationError(
                        f"{registered.study_key} read {parsed.row_count} rows, stored "
                        f"{len(parsed.areas)} areas and set aside {len(set_aside_rows)}"
                    )
                _record_study(cursor, parsed)
                _stage(cursor, parsed, captures)
                area_rows += parsed.row_count
                figure_total += len(parsed.figures)
                del parsed
            cursor.execute("ANALYZE religion_census_stage")
            cursor.execute(_CHANGED_SQL, {"release_id": str(release_id)})
            changed = cursor.rowcount
            cursor.execute(
                """
                UPDATE control.religion_census_release
                   SET area_row_count = %s, figure_count = %s, changed_value_count = %s,
                       status = 'silver_ready', updated_at = NOW()
                 WHERE release_id = %s
                """,
                (area_rows, figure_total, changed, str(release_id)),
            )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    return changed


def publish_release(factory: Callable[[], Any], *, release_id: UUID) -> int:
    """Expose a reconciled release through the gold views; return 1 if published."""
    connection = factory()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE control.religion_census_release
                   SET status = 'published', published_at = NOW(), updated_at = NOW()
                 WHERE release_id = %s AND status = 'silver_ready'
                """,
                (str(release_id),),
            )
            published = cursor.rowcount
            if published:
                cursor.execute("ANALYZE silver_religion_census.figure")
                cursor.execute("ANALYZE silver_religion_census.area")
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()
    if published:
        from data_ingestion_toolbox.glossary import emit_latest_publisher_ready

        emit_latest_publisher_ready(factory, publisher_schema=PUBLISHER_SCHEMA)
    return published
