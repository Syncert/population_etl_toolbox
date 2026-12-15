"""Static guards against synthesizing an area total from agency observations."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from data_ingestion_toolbox.fbi_ucr.registry import (
    ALL_PRODUCTS,
    SUMMARIZED_OFFENSES,
    FbiSubject,
    FbiUcrProduct,
)

pytestmark = pytest.mark.unit

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
GOLD_DDL = (
    REPOSITORY_ROOT / "src/data_ingestion_toolbox/fbi_ucr/gold_fbi/DDL/gold_fbi.sql"
)
PUBLISHER_DDL = (
    REPOSITORY_ROOT / "src/data_ingestion_toolbox/fbi_ucr/gold_fbi/DDL/publisher.sql"
)
PACKAGE = REPOSITORY_ROOT / "src/data_ingestion_toolbox/fbi_ucr"
DAG = REPOSITORY_ROOT / "dags/fbi_ucr_ingest_dag.py"

#: Labels the plan forbids for any product built from agency observations.
FORBIDDEN_LABELS = ("county_total", "city_total", "place_total")


def _gold_view_bodies() -> dict[str, str]:
    sql = GOLD_DDL.read_text(encoding="utf-8") + PUBLISHER_DDL.read_text(
        encoding="utf-8"
    )
    pattern = re.compile(
        r"CREATE OR REPLACE VIEW gold_fbi\.(?P<name>\w+) AS(?P<body>.*?);\s*\n",
        re.DOTALL,
    )
    return {match.group("name"): match.group("body") for match in pattern.finditer(sql)}


def test_the_expected_gold_products_exist() -> None:
    """Covers: ETL-042 — the published product set is explicit."""
    assert set(_gold_view_bodies()) == {
        "crime_observation",
        "reporting_coverage",
        "agency_geography",
        "agency_observation_area_filter",
        "county_rollup",
        "latest_county_rollup",
        # The county rate the FBI's way (ADR-0012), the second declared-
        # derived product, pinned in test_fbi_county_agency_rate.py.
        "county_agency_rate",
        "latest_county_agency_rate",
        "latest_release_fact",
        "latest_release_observation",
        "measure_export",
        "metric_publisher",
        # Calendar windows of one subject's own months (ADR-0007): a time
        # rollup within a subject, never a sum across subjects.
        "calendar_window_observation",
    }


def test_no_provider_faithful_view_aggregates_observation_values() -> None:
    """Covers: ETL-042 — agency values are never summed into an area total.

    ``county_rollup`` and ``county_agency_rate`` are the declared-derived
    aggregates the county roll-up plan and ADR-0012 carved out of this rule;
    they are checked separately in ``test_fbi_county_rollup.py`` and
    ``test_fbi_county_agency_rate.py`` and excluded here so every other view
    stays provider-faithful.
    """
    aggregate = re.compile(
        r"\b(SUM|AVG|MIN|MAX)\s*\(\s*[\w.]*\b"
        r"(value|population|participated_population|coverage_percent"
        r"|population_denominator)\b",
        re.IGNORECASE,
    )
    offenders = {
        name: aggregate.findall(body)
        for name, body in _gold_view_bodies().items()
        if name not in {"county_rollup", "county_agency_rate"}
        and aggregate.search(body)
    }

    assert offenders == {}


def test_the_derived_rollup_sums_only_the_observation_value() -> None:
    """Covers: ETL-053 — the roll-up sums counts, never a rate or denominator."""
    # The view reads stored rows; the sum is in the function computing them.
    sql = GOLD_DDL.read_text(encoding="utf-8")
    match = re.search(
        r"FUNCTION gold_fbi\.county_rollup_rows\(.*?\$rollup\$(?P<body>.*?)\$rollup\$",
        sql,
        re.DOTALL,
    )
    assert match is not None, "gold_fbi.county_rollup_rows is not defined"
    body = match.group("body")
    aggregate = re.compile(r"\b(?:SUM|AVG|MIN|MAX)\s*\(\s*([\w.]+)", re.IGNORECASE)

    assert {match.upper() for match in aggregate.findall(body)} == {
        "CONTRIBUTION.VALUE"
    }


def test_area_filter_view_declares_agency_grain_and_never_a_total() -> None:
    """Covers: ETL-042 — a county or place filter keeps the agency grain."""
    body = _gold_view_bodies()["agency_observation_area_filter"]

    assert "'agency' AS observation_grain" in body
    assert "agency-reported for agencies associated with this county" in body
    assert "agency-reported for agencies mapped to this place" in body
    assert "GROUP BY" not in body.upper()
    assert "observation.observation_sk" in body


def test_area_filter_uses_relationship_effectivity_not_evidence_release() -> None:
    """Covers: ETL-042 — later refreshes retain effective area filters."""
    body = _gold_view_bodies()["agency_observation_area_filter"]

    assert "observation.period_start >= relationship.effective_start" in body
    assert "observation.period_end <= relationship.effective_end" in body
    assert "relationship.release_key = observation.release_key" not in body


def test_no_forbidden_area_total_label_is_published() -> None:
    """Covers: ETL-042 — the banned area-total labels never appear."""
    # The relation DDL is inside the package now, so the sweep reaches it
    # by walking the package rather than by naming a migration file.
    sources = [DAG, *sorted(PACKAGE.rglob("*.py")), *sorted(PACKAGE.rglob("*.sql"))]
    offenders = [
        f"{path.relative_to(REPOSITORY_ROOT).as_posix()}:{label}"
        for path in sources
        for label in FORBIDDEN_LABELS
        if label in path.read_text(encoding="utf-8")
    ]

    assert offenders == []


@pytest.mark.parametrize("product", ALL_PRODUCTS, ids=lambda item: item.product_id)
def test_national_and_state_totals_are_read_only_from_their_endpoints(
    product: FbiUcrProduct,
) -> None:
    """Covers: ETL-042 — provider totals are never reconstructed locally."""
    transform = (PACKAGE / "silver_fbi/transform.py").read_text(encoding="utf-8")
    code = product.offense_code

    assert product.observation_endpoint(FbiSubject("national", "US")) == (
        f"/summarized/national/{code}"
    )
    assert product.observation_endpoint(FbiSubject("state", "WI")) == (
        f"/summarized/state/WI/{code}"
    )
    # Conformance never derives one subject's value from another's rows.
    assert "SUM(" not in transform.upper()


def test_no_offense_is_named_outside_the_registry() -> None:
    """Covers: ETL-042, ETL-052 — no component-offense sum is built or reconciled.

    ``V`` and ``P`` are provider-published aggregates that need not equal the
    sum of their components. Computing or checking such a sum would have to
    name the component offenses, so outside the registry no pipeline, gold,
    quality, or API source may name a summarized offense code at all.
    """
    pattern = re.compile(
        r"""['"](%s)[':"]""" % "|".join(sorted(SUMMARIZED_OFFENSES, key=len)[::-1])
    )
    roots = [
        PACKAGE,
        REPOSITORY_ROOT / "src/data_ingestion_toolbox/quality",
        REPOSITORY_ROOT / "apps/api",
    ]
    sources = [DAG]
    for root in roots:
        sources.extend(sorted(root.rglob("*.py")))
        sources.extend(sorted(root.rglob("*.sql")))
    offenders = [
        f"{path.relative_to(REPOSITORY_ROOT).as_posix()}:{match.group(1)}"
        for path in sources
        if path.name != "registry.py"
        for match in pattern.finditer(path.read_text(encoding="utf-8"))
    ]

    assert offenders == []
