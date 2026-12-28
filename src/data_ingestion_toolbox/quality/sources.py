"""Source-specific coverage and validity executors (DQ-004).

Each executor measures one declared rule from the inventory against the live
warehouse. All of them share three properties:

- deterministic: they compare configured scope, control ledgers, and declared
  value semantics; nothing here is statistical;
- valid emptiness aware: a warehouse with no data for a source yields
  ``not_applicable``, never a false failure — the plan's core distinction
  between valid emptiness and missing configured work; and
- bounded: evidence carries at most ``EVIDENCE_LIMIT`` identifiers, never
  payloads.

The registered scope comes from each source's own code registry (imported
here), so a registry change automatically changes what these rules expect.
"""

from __future__ import annotations

import itertools
import math
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from types import MappingProxyType
from typing import Any, Mapping

from data_ingestion_toolbox.census_pep.silver_pep.replay import (
    _CENSUS_NULL_SENTINELS,
)
from data_ingestion_toolbox.usda_nass.silver_nass.values import SYMBOL_STATUS

from data_ingestion_toolbox.bls.list_refresh import (
    STALE_AFTER as BLS_LIST_STALE_AFTER,
)

from .reconciliation import EVIDENCE_LIMIT, _offenders
from .runner import (
    PartialRuleResult,
    RuleExecutor,
    RuleOutcome,
    commits_each_outcome,
)

#: Slice-ledger states that mean the slice never finished its work.
_UNFINISHED_SLICE_STATUSES = ("planned", "running")


def _count(cursor: Any, sql: str, params: tuple[Any, ...] = ()) -> int:
    cursor.execute(sql, params)
    return cursor.fetchone()[0]


def _ledger_outcome(
    cursor: Any,
    *,
    object_name: str,
    table: str,
    label_columns: str,
) -> RuleOutcome:
    """Shared slice-ledger accounting for the ACS/BLS/FRED request ledgers.

    A finished ledger may contain only terminal work: an abandoned
    planned/running slice, a failed slice, or a "successful" slice that
    loaded nothing (distinct from an explicit ``empty`` outcome) is missing
    configured work, not valid emptiness.
    """
    total = _count(cursor, f"SELECT COUNT(*) FROM {table}")
    if total == 0:
        return RuleOutcome(object_name, "not_applicable")
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        SELECT {label_columns}, status
          FROM {table}
         WHERE status IN %s
            OR status = 'failed'
            OR (status = 'success' AND rows_loaded = 0)
        """,
        order_by="1",
        params=(_UNFINISHED_SLICE_STATUSES,),
    )
    return RuleOutcome(
        object_name,
        "fail" if offenders else "pass",
        observed_count=offenders_total,
        expected_count=0,
        evidence=offenders[:EVIDENCE_LIMIT],
    )


def acs_slice_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ACS-002 — the configured ACS slice ledger accounts for its work."""
    del scope
    return [
        _ledger_outcome(
            cursor,
            object_name="control.acs_ingestion_slices",
            table="control.acs_ingestion_slices",
            label_columns="dataset || ':' || year || ':' || geo_level",
        )
    ]


def bls_chunk_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BLS-002 — request-sized BLS chunks cannot appear complete partially."""
    del scope
    return [
        _ledger_outcome(
            cursor,
            object_name="control.bls_ingestion_slices",
            table="control.bls_ingestion_slices",
            label_columns="program || ':' || year_start || '-' || year_end",
        )
    ]


def bls_geography_accountability(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BLS-004 — every published BLS geography is stored or is accounted for.

    `silver_bls.fact_labor_statistics.geo_sk` is `NOT NULL`, so a series whose
    area the shared reference does not carry cannot be stored at all. This rule
    is the other half of that: a geography the provider published must appear
    either in the fact table or in `silver_ref.geography_resolution`, and one
    in neither has disappeared with no queryable trace.

    It was declared unimplemented because "the serving refresh joins series,
    survey and geography, so an unresolved row is dropped rather than
    reported". The drop is now recorded, so the comparison has both sides.

    The geographies are derived from `observation_revision` -- the provider's
    own rows, before any join -- rather than from the fact table, because the
    fact table is the side under test and a rule that reads only it would be
    comparing a set to itself.
    """
    del scope
    unaccounted, total = _offenders(
        cursor,
        """
        WITH published AS (
            SELECT DISTINCT series.area_code, revision.program
              FROM silver_bls.observation_revision AS revision
              JOIN raw_bls.bls_series AS series
                ON series.series_id = revision.series_id
               AND series.program = revision.program
             WHERE series.area_code IS NOT NULL
        ), stored AS (
            SELECT DISTINCT series.area_code, fact.program
              FROM silver_bls.fact_labor_statistics AS fact
              JOIN raw_bls.bls_series AS series
                ON series.series_id = fact.series_id
               AND series.program = fact.program
        ), recorded AS (
            SELECT DISTINCT series.area_code, series.program
              FROM silver_ref.geography_resolution AS ledger
              JOIN raw_bls.bls_series AS series
                ON series.program = ledger.provider_dataset
             WHERE ledger.provider_source = 'BLS'
        )
        SELECT published.program || ':' || published.area_code
          FROM published
          LEFT JOIN stored
            ON stored.area_code = published.area_code
           AND stored.program = published.program
          LEFT JOIN recorded
            ON recorded.area_code = published.area_code
           AND recorded.program = published.program
         WHERE stored.area_code IS NULL
           AND recorded.area_code IS NULL
        """,
        order_by="1",
    )
    if total == 0:
        # A warehouse that has ingested no BLS revision has nothing to account
        # for, and a pass there would be a pass over an empty set.
        published = _count(
            cursor, "SELECT COUNT(*) FROM silver_bls.observation_revision"
        )
        if published == 0:
            return [RuleOutcome("silver_bls.fact_labor_statistics", "not_applicable")]
    return [
        RuleOutcome(
            "silver_bls.fact_labor_statistics",
            "fail" if unaccounted else "pass",
            observed_count=total,
            expected_count=0,
            evidence=unaccounted[:EVIDENCE_LIMIT],
        )
    ]


def fred_slice_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FRED-002 — FRED domains, ranges, and series metadata reconcile."""
    del scope
    outcomes = [
        _ledger_outcome(
            cursor,
            object_name="control.fred_ingestion_slices",
            table="control.fred_ingestion_slices",
            label_columns="domain || ':' || date_start",
        )
    ]
    configured = _count(cursor, "SELECT COUNT(*) FROM raw_fred.fred_datasets")
    if configured == 0:
        outcomes.append(RuleOutcome("raw_fred.fred_datasets", "not_applicable"))
        return outcomes
    unmatched, unmatched_total = _offenders(
        cursor,
        """
        SELECT dataset.domain, dataset.series_id
          FROM raw_fred.fred_datasets AS dataset
          LEFT JOIN raw_fred.fred_series AS series
            ON series.series_id = dataset.series_id
         WHERE series.series_id IS NULL
        """,
        # Positions of this select list, like every other rule: the ordering
        # is applied outside the subquery, where `dataset` is not in scope.
        order_by="1, 2",
    )
    outcomes.append(
        RuleOutcome(
            "raw_fred.fred_datasets",
            "fail" if unmatched else "pass",
            observed_count=unmatched_total,
            expected_count=0,
            evidence=unmatched[:EVIDENCE_LIMIT],
        )
    )
    return outcomes


def pep_release_completeness(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-PEP-002 — every PEP fact traces to a complete release load."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_pep.fact_population_estimate")
    if total == 0:
        return [RuleOutcome("silver_pep.release_load", "not_applicable")]
    unverified, unverified_total = _offenders(
        cursor,
        """
        SELECT DISTINCT fact.capture_id
          FROM silver_pep.fact_population_estimate AS fact
          LEFT JOIN silver_pep.release_load AS load
            ON load.capture_id = fact.capture_id
         WHERE load.capture_id IS NULL
            OR load.completeness_status <> 'complete'
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "silver_pep.release_load",
            "fail" if unverified else "pass",
            observed_count=unverified_total,
            expected_count=0,
            evidence=unverified[:EVIDENCE_LIMIT],
        )
    ]


def pep_registry_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-PEP-003 — loaded PEP scope reconciles to the materialized registry."""
    del scope
    loaded = _count(cursor, "SELECT COUNT(*) FROM silver_pep.fact_population_estimate")
    if loaded == 0:
        return [RuleOutcome("silver_pep.pep_release", "not_applicable")]
    unregistered, unregistered_total = _offenders(
        cursor,
        """
        SELECT DISTINCT fact.dataset_code, fact.release_vintage
          FROM silver_pep.fact_population_estimate AS fact
          LEFT JOIN silver_pep.pep_release AS release
            ON release.dataset_code = fact.dataset_code
           AND release.vintage_year = fact.release_vintage
         WHERE release.dataset_code IS NULL
        """,
        order_by="1, 2",
    )
    unloaded, unloaded_total = _offenders(
        cursor,
        """
        SELECT release.dataset_code, release.vintage_year
          FROM silver_pep.pep_release AS release
         WHERE release.status = 'published'
           AND NOT EXISTS (
               SELECT 1
                 FROM silver_pep.release_load AS load
                WHERE load.dataset_code = release.dataset_code
                  AND load.release_vintage = release.vintage_year
                  AND load.completeness_status = 'complete'
           )
        """,
        order_by="1, 2",
    )
    offenders = unregistered + unloaded
    return [
        RuleOutcome(
            "silver_pep.pep_release",
            "fail" if offenders else "pass",
            # Two offender sets, so the exact count is their sum -- not the
            # length of the bounded evidence this rule concatenates.
            observed_count=unregistered_total + unloaded_total,
            expected_count=0,
            evidence=(
                ["unregistered:" + entry for entry in unregistered]
                + ["unloaded:" + entry for entry in unloaded]
            )[:EVIDENCE_LIMIT],
        )
    ]


def pep_sentinel_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-PEP-004 — the frozen Census sentinel set governs value_status."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_pep.observation_revision")
    if total == 0:
        return [RuleOutcome("silver_pep.observation_revision", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT capture_id, source_row_index, source_column_index
          FROM silver_pep.observation_revision
         WHERE (BTRIM(COALESCE(value_source, '')) = ANY(%s)
                AND value_status <> 'sentinel')
            OR (value_status = 'sentinel'
                AND BTRIM(COALESCE(value_source, '')) <> ALL(%s))
        """,
        order_by="1, 2, 3",
        params=(sorted(_CENSUS_NULL_SENTINELS), sorted(_CENSUS_NULL_SENTINELS)),
    )
    return [
        RuleOutcome(
            "silver_pep.observation_revision",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_watermark_monotonicity(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-CDC-002 — an ingest decision never moves a watermark backwards."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.cdc_dataset_release")
    if total == 0:
        return [RuleOutcome("control.cdc_dataset_release", "not_applicable")]
    regressions, regressions_total = _offenders(
        cursor,
        """
        SELECT release.asset_id, release.release_watermark
          FROM control.cdc_dataset_release AS release
         WHERE release.decision = 'ingest'
           AND EXISTS (
               SELECT 1
                 FROM control.cdc_dataset_release AS earlier
                WHERE earlier.asset_id = release.asset_id
                  AND earlier.decision = 'ingest'
                  AND earlier.created_at < release.created_at
                  AND earlier.release_watermark > release.release_watermark
           )
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.cdc_dataset_release",
            "fail" if regressions else "pass",
            observed_count=regressions_total,
            expected_count=0,
            evidence=regressions[:EVIDENCE_LIMIT],
        )
    ]


def cdc_suppression_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-CDC-004 — suppressed and missing are never numbers, never zero."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_cdc.fact_health_observation")
    if total == 0:
        return [RuleOutcome("silver_cdc.fact_health_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT asset_id, release_watermark, source_record_id
          FROM silver_cdc.fact_health_observation
         WHERE value_status IN ('suppressed', 'missing')
           AND value IS NOT NULL
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_cdc.fact_health_observation",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def fbi_participation_coverage(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-002 — no crime observation publishes without its coverage.

    Measured at silver, because that is the only layer where the defect can
    exist. ``gold_fbi.crime_observation`` *inner joins* participation, so an
    observation that loses its coverage row does not appear in the view
    uncovered -- it disappears from the view entirely. Checking the gold view
    against itself would always pass while published rows silently vanished,
    so the rule compares the publishable silver population to what gold
    actually serves.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_fbi.fact_crime_observation")
    if total == 0:
        return [
            RuleOutcome("silver_fbi.fact_crime_observation", "not_applicable"),
            RuleOutcome("gold_fbi.crime_observation", "not_applicable"),
        ]

    #: An observation on a published release, at a geography grain gold
    #: serves: exactly the population gold must carry, one for one.
    publishable = """
        FROM silver_fbi.fact_crime_observation AS fact
        JOIN silver_fbi.dim_ucr_dataset_release AS release
          ON release.product_id = fact.product_id
         AND release.release_key = fact.release_key
       WHERE release.status = 'published'
         AND fact.geography_status NOT IN ('ambiguous', 'unsupported')
    """
    uncovered, uncovered_total = _offenders(
        cursor,
        f"""
        SELECT fact.product_id, fact.release_key, fact.source_record_id
        {publishable}
           AND NOT EXISTS (
               SELECT 1
                 FROM silver_fbi.fact_reporting_participation AS coverage
                WHERE coverage.product_id = fact.product_id
                  AND coverage.release_key = fact.release_key
                  AND coverage.subject_type = fact.subject_type
                  AND coverage.subject_code = fact.subject_code
                  AND coverage.period = fact.period
           )
        """,
        order_by="1, 2, 3",
    )
    expected = _count(cursor, f"SELECT COUNT(*) {publishable}")
    served = _count(cursor, "SELECT COUNT(*) FROM gold_fbi.crime_observation")
    return [
        RuleOutcome(
            "silver_fbi.fact_crime_observation",
            "fail" if uncovered else "pass",
            observed_count=uncovered_total,
            expected_count=0,
            evidence=uncovered[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fbi.crime_observation",
            "pass" if served == expected else "fail",
            observed_count=served,
            expected_count=expected,
            evidence=(
                []
                if served == expected
                else [f"publishable={expected}", f"served={served}"]
            ),
        ),
    ]


def fbi_reported_vs_absent(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-FBI-003 — a published zero is a value; an absent month is NULL."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_fbi.fact_crime_observation")
    if total == 0:
        return [RuleOutcome("silver_fbi.fact_crime_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT product_id, release_key, source_record_id, value_status
          FROM silver_fbi.fact_crime_observation
         WHERE (value_status = 'not_reported' AND value IS NOT NULL)
            OR (value_status = 'reported' AND value IS NULL)
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_fbi.fact_crime_observation",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: What each resolution method is allowed to claim about itself (ETL-050).
#:
#: Public because a second reader compares it with the warehouse: the keys
#: are the methods `silver_fbi.agency_geography_relationship.resolution_method`
#: allows and the values are a subset of the classes its `confidence_class`
#: allows, and DB-042 holds both against those CHECK constraints -- so a
#: migration that adds a method without extending this mapping fails at
#: build time rather than the next time such a row exists.
#: `exact` is the registered state-code contract, `reviewed` a crosswalk
#: carrying a reviewer, an evidence URL and a review note, and `derived` a
#: name match that is exact and uniqueness-checked and backed by no review.
#: The county path claimed `reviewed` from a name join for as long as this
#: rule's only reading was a fanout count, and a rule that declares
#: "attribution flows only through exact state codes, reviewed crosswalks, or
#: a label match published as derived" has to be able to see that.
FBI_RESOLUTION_CONFIDENCE: Mapping[str, str] = MappingProxyType(
    {
        "exact_state_code": "exact",
        "reviewed_place_crosswalk": "reviewed",
        "county_label_match": "derived",
        "fbi_county_code": "derived",
    }
)


def _fbi_confidence_claims(cursor: Any) -> RuleOutcome:
    """Every resolved relationship claims the confidence its method earns.

    The allowed pairs are bound as a VALUES list built from
    ``FBI_RESOLUTION_CONFIDENCE``, so adding a resolution method to the
    mapping extends the rule and adding one without extending the mapping
    fails it. A resolved relationship whose method the mapping does not know
    is an offender too: an unreviewed spelling is exactly how the county path
    came to claim `reviewed`.
    """
    pairs = sorted(FBI_RESOLUTION_CONFIDENCE.items())
    values = ", ".join("(%s, %s)" for _ in pairs)
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        SELECT relationship.ori, relationship.relationship_type,
               relationship.resolution_method, relationship.confidence_class
          FROM silver_fbi.agency_geography_relationship AS relationship
          LEFT JOIN (VALUES {values}) AS claim (method, confidence)
                 ON claim.method = relationship.resolution_method
         WHERE relationship.resolution_status = 'resolved'
           AND (claim.confidence IS NULL
                OR claim.confidence <> relationship.confidence_class)
        """,
        order_by="1, 2",
        params=tuple(value for pair in pairs for value in pair),
    )
    return RuleOutcome(
        "silver_fbi.agency_geography_relationship",
        "pass" if offenders_total == 0 else "fail",
        observed_count=offenders_total,
        expected_count=0,
        evidence=offenders,
    )


def fbi_aggregation_boundary(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-004 — the area filter stays at agency grain, never a total."""
    del scope
    claims = _fbi_confidence_claims(cursor)
    total = _count(
        cursor, "SELECT COUNT(*) FROM gold_fbi.agency_observation_area_filter"
    )
    if total == 0:
        return [
            claims,
            RuleOutcome("gold_fbi.agency_observation_area_filter", "not_applicable"),
        ]
    distinct = _count(
        cursor,
        """
        SELECT COUNT(*)
          FROM (
              -- The view legitimately emits one row per associated area for
              -- a multi-area agency, so the non-fanout grain is observation
              -- x filter area; observation_sk is the per-fact surrogate the
              -- view exposes. A duplicate at this grain means overlapping
              -- effective-dated relationship rows fanned the join out.
              SELECT DISTINCT ori, observation_sk, filter_geo_id
                FROM gold_fbi.agency_observation_area_filter
          ) AS grain
        """,
    )
    return [
        claims,
        RuleOutcome(
            "gold_fbi.agency_observation_area_filter",
            "pass" if distinct == total else "fail",
            observed_count=total,
            expected_count=distinct,
            evidence=(
                []
                if distinct == total
                else [f"rows={total}", f"distinct_agency_grain={distinct}"]
            ),
        ),
    ]


#: The county agency rate's own check reads the newest year of reported
#: agency months, the window a reader sees first, so one run reads each recent
#: county-month once rather than recomputing every month since 1985.
FBI_COUNTY_RATE_CHECK_MONTHS = 12


def fbi_county_agency_rate_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-010 — a county rate's two sides sum the same agencies (ADR-0012).

    Each recent county-month of ``gold_fbi.latest_county_agency_rate`` is
    read back against the agency rows its contributing ORIs name: their
    reported offenses must be its numerator and their FBI populations its
    denominator. A contributing agency may not also be listed as excluded
    multi-county, a rate is present exactly when no refusal reason is, and
    no rate is published under the coverage floor.
    """
    del scope
    object_name = "gold_fbi.latest_county_agency_rate"
    # The newest month with a rate, from the served rows (a few hundred
    # thousand) rather than every agency fact in the country.
    cursor.execute(
        f"""
        SELECT (MAX(period_start)
                - INTERVAL '{FBI_COUNTY_RATE_CHECK_MONTHS - 1} months')::DATE
          FROM gold_fbi.county_agency_rate_month
         WHERE rate IS NOT NULL
        """
    )
    bound = cursor.fetchone()[0]
    newest = _fbi_newest_release_keys(cursor)
    if bound is None or not newest:
        return [RuleOutcome(object_name, "not_applicable")]
    # One product at a time, its newest release named by plain equality: a
    # join to the release table's MAX(refresh_date) was estimated at one
    # row, so the planner nested the recent months against their recomputed
    # sums with the keys in a join filter (over 900 s on the 2015-2025 load).
    total = 0
    evidence: list[str] = []
    for product_id, release_keys in sorted(newest.items()):
        params = (product_id, release_keys, bound)
        offenders, offenders_total = _offenders(
            cursor,
            """
            WITH recent AS MATERIALIZED (
                SELECT * FROM gold_fbi.county_agency_rate
                 WHERE product_id = %s AND release_key = ANY(%s)
                   AND period_start >= %s
            )
            SELECT rate.product_id || ' ' || rate.geo_id || ' ' || rate.period
              FROM recent AS rate
              -- Each county-month sums its own listed agencies (about ten
              -- key probes on the fact and participation indexes), so the
              -- cost follows the rows, never the planner's estimate of
              -- them: joined to a grouped recomputation instead, a one-row
              -- estimate of 35k county-months nested the two on a join
              -- filter (600 s for one product).
             CROSS JOIN LATERAL (
                SELECT SUM(fact.value) AS offenses,
                       SUM(agency.population) AS covered_population
                  FROM UNNEST(rate.contributing_oris) AS listed(ori)
                  JOIN silver_fbi.fact_crime_observation AS fact
                    ON fact.product_id = rate.product_id
                   AND fact.measure_id = rate.measure_id
                   AND fact.subject_type = 'agency'
                   AND fact.subject_code = listed.ori
                   AND fact.period = rate.period
                   AND fact.release_key = rate.release_key
                   AND fact.value_status = 'reported'
                   AND fact.geography_status NOT IN ('ambiguous', 'unsupported')
                  JOIN silver_fbi.fact_reporting_participation AS agency
                    ON agency.product_id = fact.product_id
                   AND agency.release_key = fact.release_key
                   AND agency.subject_type = fact.subject_type
                   AND agency.subject_code = fact.subject_code
                   AND agency.period = fact.period
             ) AS agencies
             WHERE (rate.unavailable_reason IS NULL) <> (rate.rate IS NOT NULL)
                OR rate.contributing_oris && rate.excluded_multi_county_oris
                OR (CARDINALITY(rate.contributing_oris) > 0
                    AND (agencies.offenses IS DISTINCT FROM rate.offenses
                         OR agencies.covered_population
                            IS DISTINCT FROM rate.covered_population))
                OR (rate.rate IS NOT NULL
                    AND (rate.covered_population
                             < rate.coverage_floor * rate.linked_population
                         OR ROUND(rate.rate, 6) <> ROUND(
                             rate.offenses * 100000 / rate.covered_population, 6
                         )))
            """,
            order_by="1",
            params=params,
        )
        total += offenders_total
        evidence.extend(offenders)
    return [
        RuleOutcome(
            object_name,
            "fail" if total else "pass",
            observed_count=total,
            expected_count=0,
            evidence=sorted(evidence)[:EVIDENCE_LIMIT],
        )
    ]


def _fbi_newest_release_keys(cursor: Any) -> dict[str, list[str]]:
    """Each FBI product's newest published release keys, resolved up front.

    The same releases the ``latest_*`` views serve (every published release
    on the product's newest refresh date). Rules then name them by plain
    equality, which the planner estimates from the fact's statistics;
    joining the release table's ``MAX(refresh_date)`` instead is estimated
    at one row whatever the real size, and the plans built on that estimate
    scale with its square.
    """
    cursor.execute(
        """
        SELECT release.product_id, release.release_key
          FROM silver_fbi.dim_ucr_dataset_release AS release
          JOIN (
              SELECT product_id, MAX(refresh_date) AS refresh_date
                FROM silver_fbi.dim_ucr_dataset_release
               WHERE status = 'published'
               GROUP BY product_id
          ) AS newest
            ON newest.product_id = release.product_id
           AND newest.refresh_date = release.refresh_date
         WHERE release.status = 'published'
         ORDER BY 1, 2
        """
    )
    newest: dict[str, list[str]] = {}
    for product_id, release_key in cursor.fetchall():
        newest.setdefault(str(product_id), []).append(str(release_key))
    return newest


def fbi_county_agency_rate_is_current(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-014 — the served county rate and fact counts postdate publication.

    Also fails a published product with county-linked agency reports whose
    stored county roll-up was never computed.

    ``gold_fbi.refresh_county_agency_rate`` recomputes a product's rate rows,
    fact counts and county roll-up in the transaction that publishes it, and
    stamps ``gold_fbi.product_refresh``. A published product whose stamp is
    missing or older than its newest publication was published by a path that
    skipped the refresh. The served rows' own ``refreshed_at`` cannot say
    that: the refresh rewrites only rows that changed (the churn rule), so a
    republication that changes nothing leaves every row's stamp older than
    the publication. A product with county-linked agencies and a published
    release but no served rows was never computed (a deployment that skipped
    the first fill); likewise a product with published facts but no counts.
    """
    del scope
    object_name = "gold_fbi.county_agency_rate_month"
    refreshes, refreshes_total = _offenders(
        cursor,
        """
        WITH published AS (
            SELECT product_id, MAX(published_at) AS published_at
              FROM silver_fbi.dim_ucr_dataset_release
             WHERE status = 'published'
             GROUP BY product_id
        )
        SELECT published.product_id || CASE
                   WHEN marker.product_id IS NULL THEN ' never refreshed'
                   ELSE ' refreshed before its newest publication'
               END
          FROM published
          LEFT JOIN gold_fbi.product_refresh AS marker USING (product_id)
         WHERE marker.product_id IS NULL
            OR marker.refreshed_at < published.published_at
        """,
        order_by="1",
    )
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT published.product_id || ' never computed'
          FROM (SELECT DISTINCT product_id
                  FROM silver_fbi.dim_ucr_dataset_release
                 WHERE status = 'published') AS published
         WHERE NOT EXISTS (
                   SELECT 1 FROM gold_fbi.county_agency_rate_month AS served
                    WHERE served.product_id = published.product_id)
           AND EXISTS (
                   SELECT 1
                     FROM silver_fbi.agency_geography_relationship AS link
                    WHERE link.product_id = published.product_id
                      AND link.relationship_type = 'county'
                      AND link.resolution_status = 'resolved')
        """,
        order_by="1",
    )
    counted, counted_total = _offenders(
        cursor,
        """
        SELECT published.product_id || ' never counted'
          FROM (SELECT DISTINCT product_id
                  FROM silver_fbi.dim_ucr_dataset_release
                 WHERE status = 'published') AS published
         WHERE NOT EXISTS (
                   SELECT 1 FROM gold_fbi.release_fact_count AS counted
                    WHERE counted.product_id = published.product_id)
           AND EXISTS (
                   SELECT 1
                     FROM silver_fbi.fact_crime_observation AS fact
                    WHERE fact.product_id = published.product_id)
        """,
        order_by="1",
    )
    # The stored county roll-up is refreshed by the same function. Its rows
    # are compared and only changed ones rewritten, so their stamps say when
    # each row last changed, not when the product was published: the check
    # is that a published product with county-linked reports has rows at all
    # (a deployment that skipped the first fill).
    rolled, rolled_total = _offenders(
        cursor,
        """
        SELECT published.product_id || ' never rolled up'
          FROM (SELECT DISTINCT product_id
                  FROM silver_fbi.dim_ucr_dataset_release
                 WHERE status = 'published') AS published
         WHERE NOT EXISTS (
                   SELECT 1 FROM gold_fbi.county_rollup_month AS served
                    WHERE served.product_id = published.product_id)
           AND EXISTS (
                   SELECT 1
                     FROM silver_fbi.agency_geography_relationship AS link
                    WHERE link.product_id = published.product_id
                      AND link.relationship_type = 'county'
                      AND link.resolution_status = 'resolved')
           AND EXISTS (
                   SELECT 1
                     FROM gold_fbi.crime_observation AS observation
                    WHERE observation.product_id = published.product_id
                      AND observation.subject_type = 'agency'
                      AND observation.measure_form = 'absolute_total'
                      AND observation.counted_entity_basis
                          IN ('offense', 'clearance'))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "gold_fbi.product_refresh",
            "fail" if refreshes else "pass",
            observed_count=refreshes_total,
            expected_count=0,
            evidence=refreshes[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            object_name,
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fbi.release_fact_count",
            "fail" if counted else "pass",
            observed_count=counted_total,
            expected_count=0,
            evidence=counted[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fbi.county_rollup_month",
            "fail" if rolled else "pass",
            observed_count=rolled_total,
            expected_count=0,
            evidence=rolled[:EVIDENCE_LIMIT],
        ),
    ]


#: A CDE total that differs from the Return A file's by at most this many
#: offenses, or this share of the CDE's value, is a revision the FBI made
#: after cutting the master file (on the 2015-2025 load: 40 Wisconsin months
#: one apart, Dane Sheriff 67 vs 70 and 74 vs 77, Madison 38 vs 40). The rule
#: names those months as a warning; a larger gap means the sum, the layout or
#: a card was read wrong.
FBI_RETURN_A_REVISION_OFFENSES = 3
FBI_RETURN_A_REVISION_SHARE = 0.05


def fbi_return_a_matches_cde(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-011 — Return A totals agree with the CDE's for the same agency.

    The Return A file publishes offense components, so its violent and
    property totals are summed from them by the CDE's own definition. Where
    the CDE also publishes an agency's total for the same month (the reviewed
    agencies of the summarized products), the two should be equal. Both
    sides are each product's newest published release.

    The CDE keeps revising agency months after the master file is cut, so a
    small gap (within ``FBI_RETURN_A_REVISION_OFFENSES`` offenses or
    ``FBI_RETURN_A_REVISION_SHARE`` of the CDE's value) is reported as a
    warning, each month named; a larger one fails.
    """
    from data_ingestion_toolbox.fbi_ucr.return_a.registry import RETURN_A_PRODUCTS

    del scope
    object_name = "gold_fbi.latest_release_observation"
    newest = _fbi_newest_release_keys(cursor)
    compared = 0
    revised: list[str] = []
    mismatched: list[str] = []
    for item in RETURN_A_PRODUCTS:
        return_a_keys = newest.get(item.product_id)
        cde_keys = newest.get(item.mirrors_product_id)
        if not return_a_keys or not cde_keys:
            continue
        # Driven from the CDE side, which publishes agency months only for
        # its reviewed agencies (a few thousand rows), each matched to its
        # Return A month by key on fbi_fact_measure_subject_period_idx. Both
        # releases are named by plain equality: a join to the release
        # table's MAX(refresh_date) was estimated at one row and the planner
        # read every fact of both products and merge-joined them on disk.
        cursor.execute(
            """
            WITH cde AS MATERIALIZED (
                SELECT measure_id, subject_code, period, value
                  FROM silver_fbi.fact_crime_observation
                 WHERE product_id = %s AND release_key = ANY(%s)
                   AND subject_type = 'agency'
                   AND value_status = 'reported'
                   AND geography_status NOT IN ('ambiguous', 'unsupported')
            )
            SELECT ra.subject_code, ra.period, ra.value, cde.value
              FROM cde
              JOIN silver_fbi.fact_crime_observation AS ra
                ON ra.product_id = %s
               AND ra.measure_id = cde.measure_id
               AND ra.subject_type = 'agency'
               AND ra.subject_code = cde.subject_code
               AND ra.period = cde.period
               AND ra.release_key = ANY(%s)
             WHERE ra.value_status = 'reported'
               AND ra.geography_status NOT IN ('ambiguous', 'unsupported')
            """,
            (item.mirrors_product_id, cde_keys, item.product_id, return_a_keys),
        )
        for subject_code, period, ra_value, cde_value in cursor.fetchall():
            compared += 1
            if ra_value == cde_value:
                continue
            line = (
                f"{item.product_id} {subject_code} {period} {ra_value} <> {cde_value}"
            )
            gap = abs(float(ra_value) - float(cde_value))
            allowed = max(
                FBI_RETURN_A_REVISION_OFFENSES,
                FBI_RETURN_A_REVISION_SHARE * abs(float(cde_value)),
            )
            (revised if gap <= allowed else mismatched).append(line)
    if compared == 0:
        return [RuleOutcome(object_name, "not_applicable")]
    # Real mismatches first, so the bounded evidence never hides one behind
    # a list of revisions.
    evidence = sorted(mismatched) + [
        f"revised since the master file: {line}" for line in sorted(revised)
    ]
    return [
        RuleOutcome(
            object_name,
            "fail" if mismatched else "warn" if revised else "pass",
            observed_count=len(mismatched) + len(revised),
            expected_count=0,
            evidence=evidence[:EVIDENCE_LIMIT],
        )
    ]


#: A Return A state-year whose agencies sum to the CDE's state row within this
#: many offenses, or this share of the CDE's value, passes. Beyond it the
#: state-year warns, and beyond ``FBI_RETURN_A_STATE_FAIL_SHARE`` it fails.
#: Not yet calibrated on the full load (the warehouse was off when the rule
#: was written, 2026-12-27): the 2015-2016 national gap was near nothing, and
#: the dropped Las Vegas Metro was over half of Nevada's violent crimes.
FBI_RETURN_A_STATE_OFFENSES = 25
FBI_RETURN_A_STATE_SHARE = 0.02
FBI_RETURN_A_STATE_FAIL_SHARE = 0.10


def fbi_return_a_state_gap(
    product_id: str,
    state_code: str,
    year: int,
    return_a: int,
    cde: float,
) -> tuple[str, str] | None:
    """``(result, evidence line)`` for one state-year, or ``None`` if it agrees.

    Agencies summing to nothing where the CDE has offenses always fails,
    however small the CDE's figure.
    """
    gap = float(return_a) - float(cde)
    share = abs(gap) / abs(float(cde)) if cde else (0.0 if not gap else 1.0)
    line = (
        f"{product_id} {state_code} {year}: agencies sum to {return_a}, "
        f"the CDE state row to {cde:.0f} ({gap:+.0f}, {100 * share:.1f}%)"
    )
    if return_a == 0 and cde > 0:
        return ("fail", line)
    if abs(gap) <= max(
        FBI_RETURN_A_STATE_OFFENSES, FBI_RETURN_A_STATE_SHARE * abs(float(cde))
    ):
        return None
    return ("fail" if share > FBI_RETURN_A_STATE_FAIL_SHARE else "warn", line)


def _fbi_newest_year_dates(
    cursor: Any,
    return_a_keys: Sequence[str],
    newest: Mapping[str, Sequence[str]],
    year: int,
) -> str:
    """The newest year's file date beside the CDE's refresh date.

    The newest year's master file is cut before agencies send their late
    reports, which the CDE takes in afterwards (2025 on the 12-28 reload:
    51 of 54 flagged states below the CDE, the gap twice as large in July to
    December). The dates say how far apart the two are.
    """
    from data_ingestion_toolbox.fbi_ucr.return_a.registry import RETURN_A_PRODUCTS

    cursor.execute(
        """
        SELECT MAX(capture.retrieved_at)::date
          FROM control.fbi_return_a_year AS year
          JOIN raw_capture.response_capture AS capture USING (capture_id)
         WHERE year.release_key = ANY(%s) AND year.data_year = %s
        """,
        (list(return_a_keys), year),
    )
    file_date = cursor.fetchone()[0]
    cde_keys = sorted(
        {
            key
            for item in RETURN_A_PRODUCTS
            for key in newest.get(item.mirrors_product_id, [])
        }
    )
    cursor.execute(
        """
        SELECT MAX(refresh_date) FROM silver_fbi.dim_ucr_dataset_release
         WHERE release_key = ANY(%s) AND product_id = ANY(%s)
        """,
        (cde_keys, [item.mirrors_product_id for item in RETURN_A_PRODUCTS]),
    )
    cde_date = cursor.fetchone()[0]
    return (
        f"newest year {year}: master file downloaded {file_date or 'unknown'},"
        f" CDE refreshed {cde_date or 'unknown'}; reports sent after the file"
        " was cut are in the CDE only"
    )


def fbi_return_a_agencies_add_up(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FBI-016 — account for every Return A line and compare state totals.

    Three checks over the newest published Return A release:

    1. ``control.fbi_return_a_state_total``, written with each loaded year:
       in every state, the file's lines equal the agencies the year's rows
       hold plus exact repeats plus dropped lines evidenced under the
       current capture and parser contract. Older decisions cannot cover
       a missing agency. A loaded year with no totals fails.
    2. Each state-year the CDE publishes for all twelve months, from 2015 and
       within the loaded years, is compared with the reported offenses of
       that state's agencies in the product the Return A product mirrors.
       A state-year with no Return A total fails. A gap beyond
       ``FBI_RETURN_A_STATE_OFFENSES`` offenses or ``FBI_RETURN_A_STATE_SHARE``
       warns, beyond ``FBI_RETURN_A_STATE_FAIL_SHARE`` fails, and agencies
       summing to 0 against a CDE figure above 0 fails.
       The agencies and offenses of each product-year are counted again
       from the agency facts, so a fact lost after the load fails too.
    3. An absent keeper or a shared identity outside its aliases warns.
    """
    from data_ingestion_toolbox.fbi_ucr.return_a.registry import RETURN_A_PRODUCTS

    del scope
    object_name = "control.fbi_return_a_state_total"
    newest = _fbi_newest_release_keys(cursor)
    mirrors = {item.product_id: item for item in RETURN_A_PRODUCTS}
    return_a_keys = sorted(
        {key for product_id in mirrors for key in newest.get(product_id, [])}
    )
    if not return_a_keys:
        return [RuleOutcome(object_name, "not_applicable")]
    cursor.execute(
        """
        SELECT DISTINCT data_year FROM control.fbi_return_a_year
         WHERE release_key = ANY(%s) ORDER BY 1
        """,
        (return_a_keys,),
    )
    loaded_years = [int(year) for (year,) in cursor.fetchall()]
    if not loaded_years:
        return [RuleOutcome(object_name, "not_applicable")]
    cursor.execute(
        """
        SELECT t.product_id, t.state_code, t.data_year, t.line_count, t.repeated_lines,
               COUNT(d.source_row_index), t.agency_count, t.reported_offenses
          FROM control.fbi_return_a_state_total AS t
          JOIN control.fbi_return_a_year AS y USING (release_key, data_year)
          LEFT JOIN control.fbi_return_a_dropped_line AS d
            ON d.capture_id = y.capture_id AND d.parser_contract = y.parser_contract
           AND d.data_year = t.data_year AND d.state_code = t.state_code
         WHERE t.release_key = ANY(%s)
         GROUP BY t.release_key, t.data_year, t.product_id, t.state_code
         ORDER BY t.data_year, t.product_id, t.state_code
        """,
        (return_a_keys,),
    )
    totals = cursor.fetchall()

    dropped: list[str] = []
    with_totals = {int(row[2]) for row in totals}
    for year in loaded_years:
        if year not in with_totals:
            dropped.append(f"{year}: no state totals (loaded before contract v2)")
    for product_id, state, year, lines, repeats, decisions, agencies, _ in totals:
        if lines != agencies + repeats + decisions:
            dropped.append(
                f"{product_id} {state} {year}: {lines} lines, {agencies} agencies,"
                f" {repeats} repeated, {decisions} dropped"
            )
    # The counters are written with the year, so a fact lost afterwards
    # would not move them: each product-year's agencies and reported
    # offenses are counted again from the agency facts that are there now
    # (one grouped pass over the Return A offense measure).
    stored: dict[tuple[str, int], list[int]] = {}
    for product_id, _, year, _, _, _, agencies, offenses in totals:
        entry = stored.setdefault((product_id, int(year)), [0, 0])
        entry[0] += int(agencies)
        entry[1] += int(offenses)
    cursor.execute(
        """
        SELECT product_id, EXTRACT(YEAR FROM period_start)::int,
               COUNT(DISTINCT subject_code),
               COALESCE(SUM(value) FILTER (WHERE value_status = 'reported'), 0)
          FROM silver_fbi.fact_crime_observation
         WHERE product_id = ANY(%s) AND release_key = ANY(%s)
           AND measure_id = ANY(%s) AND subject_type = 'agency'
         GROUP BY 1, 2
        """,
        (
            list(mirrors),
            return_a_keys,
            [
                f"{item.offense_code}:offense:absolute_total"
                for item in RETURN_A_PRODUCTS
            ],
        ),
    )
    present = {
        (product_id, int(year)): (int(agencies), int(offenses))
        for product_id, year, agencies, offenses in cursor.fetchall()
    }
    for (product_id, year), (agencies, offenses) in sorted(stored.items()):
        found = present.get((product_id, year), (0, 0))
        if found != (agencies, offenses):
            dropped.append(
                f"{product_id} {year}: counted {agencies} agencies and {offenses}"
                f" offenses when loaded, the facts now hold {found[0]} and"
                f" {found[1]}"
            )
    lines_outcome = RuleOutcome(
        object_name,
        "fail" if dropped else "pass",
        observed_count=len(dropped),
        expected_count=0,
        evidence=dropped[:EVIDENCE_LIMIT],
    )

    ours = {
        (product_id, state, int(year)): int(offenses)
        for product_id, state, year, *_, offenses in totals
    }
    cde: dict[tuple[str, str, int], float] = {}
    for item in RETURN_A_PRODUCTS:
        cde_keys = newest.get(item.mirrors_product_id)
        if not cde_keys:
            continue
        # About 52 states x 12 months x 11 years per product: the state
        # subjects of fbi_fact_measure_subject_period_idx, never agency rows.
        # Only whole years: a year the CDE publishes in part is not a total.
        cursor.execute(
            """
            SELECT subject_code, EXTRACT(YEAR FROM period_start)::int,
                   SUM(value)
              FROM silver_fbi.fact_crime_observation
             WHERE product_id = %s AND release_key = ANY(%s)
               AND measure_id = %s
               AND subject_type = 'state'
               AND value_status = 'reported'
               AND period_start >= MAKE_DATE(%s, 1, 1)
               AND period_start < MAKE_DATE(%s, 1, 1)
             GROUP BY 1, 2
            HAVING COUNT(DISTINCT period_start) = 12
            """,
            (
                item.mirrors_product_id,
                cde_keys,
                f"{item.offense_code}:offense:absolute_total",
                min(loaded_years),
                max(loaded_years) + 1,
            ),
        )
        for state, year, value in cursor.fetchall():
            if int(year) in loaded_years:
                cde[(item.product_id, str(state), int(year))] = float(value)

    failed: list[str] = []
    warned: list[str] = []
    for (product_id, state, year), published in sorted(cde.items()):
        offenses = ours.get((product_id, state, year))
        if offenses is None:
            if year in with_totals:
                failed.append(
                    f"{product_id} {state} {year}: no Return A agencies,"
                    f" the CDE state row has {published:.0f}"
                )
            continue
        found = fbi_return_a_state_gap(product_id, state, year, offenses, published)
        if found is not None:
            (failed if found[0] == "fail" else warned).append(found[1])
    if not cde:
        sum_outcome = RuleOutcome("silver_fbi.fact_crime_observation", "not_applicable")
    else:
        gaps = failed + warned
        newest_year = max(loaded_years)
        # The dates line explains the newest year's gaps; it is not a gap, so
        # it is not counted and does not take a gap's evidence slot.
        header = (
            [_fbi_newest_year_dates(cursor, return_a_keys, newest, newest_year)]
            if any(f" {newest_year}: " in line for line in gaps)
            else []
        )
        sum_outcome = RuleOutcome(
            "silver_fbi.fact_crime_observation",
            "fail" if failed else "warn" if warned else "pass",
            observed_count=len(gaps),
            expected_count=0,
            evidence=header + gaps[:EVIDENCE_LIMIT],
        )

    # Compare only prefixes present in the year. A missing keeper leaves
    # its code vacant even when a sibling is the only agency reporting.
    cursor.execute(
        """
        WITH observed AS (
            SELECT DISTINCT fact.release_key, EXTRACT(YEAR FROM period_start)::int AS yr,
                   LEFT(subject_code, 7) AS ori7, subject_code, subject_label
              FROM silver_fbi.fact_crime_observation AS fact
             WHERE fact.product_id = %s AND fact.measure_id = %s
               AND fact.subject_type = 'agency' AND fact.release_key = ANY(%s)
               AND LEFT(subject_code, 7) IN (
                   SELECT ori7 FROM control.fbi_return_a_agency_code)
        )
        SELECT obs.subject_code, STRING_AGG(DISTINCT obs.subject_label, ' / '
                                             ORDER BY obs.subject_label)
          FROM observed AS obs
          LEFT JOIN control.fbi_return_a_agency_code AS owner ON owner.ori = obs.subject_code
         GROUP BY obs.subject_code
        HAVING BOOL_OR(owner.ori IS NULL OR NOT EXISTS (
            SELECT 1 FROM unnest(owner.source_names) AS aliases(label)
             WHERE upper(regexp_replace(trim(label), '[[:space:]]+', ' ', 'g')) =
                   upper(regexp_replace(trim(obs.subject_label), '[[:space:]]+', ' ', 'g'))))
        UNION ALL
        SELECT DISTINCT keeper.ori, 'owner absent in ' || obs.yr
          FROM observed AS obs
          JOIN control.fbi_return_a_agency_code AS keeper ON keeper.ori = obs.ori7 || '00'
         WHERE NOT EXISTS (
             SELECT 1 FROM observed AS present WHERE present.yr = obs.yr
                AND present.release_key = obs.release_key AND present.subject_code = keeper.ori)
         ORDER BY 1, 2
        """,
        (
            RETURN_A_PRODUCTS[0].product_id,
            f"{RETURN_A_PRODUCTS[0].offense_code}:offense:absolute_total",
            return_a_keys,
        ),
    )
    changed = [f"{code}: {names}" for code, names in cursor.fetchall()]
    keeper_outcome = RuleOutcome(
        "control.fbi_return_a_agency_code",
        "warn" if changed else "pass",
        observed_count=len(changed),
        expected_count=0,
        evidence=changed[:EVIDENCE_LIMIT],
    )
    return [lines_outcome, sum_outcome, keeper_outcome]


#: Each FBI fact table, the revision table its CDE facts are built from, and
#: the Return A source-row table its master-file facts are built from.
FBI_FACT_SOURCE_ROWS: tuple[tuple[str, str], ...] = (
    ("silver_fbi.fact_crime_observation", "silver_fbi.observation_revision"),
    ("silver_fbi.fact_reporting_participation", "silver_fbi.participation_revision"),
)


def fbi_fact_source_rows(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-FBI-015 — every FBI fact names a source row silver still holds.

    A CDE fact names the ``observation_revision`` or ``participation_revision``
    row it was replayed into; a Return A fact names the master-file line in
    ``silver_fbi.return_a_source_row`` (one line yields every month and card
    of an agency). The Return A loader once wrote facts with no source row at
    all, and 2015-2025 carried about 20 million of them unnoticed until a
    storage cleanup counted them (2026-11-07).

    Measured per fact table and side as one hashed anti-join each, the small
    lineage table hashed and the facts read once; evidence is grouped by
    capture, so a whole year missing reads as one line with its count rather
    than as twenty sampled rows.
    """
    from data_ingestion_toolbox.fbi_ucr.return_a.registry import RETURN_A_PRODUCTS

    del scope
    return_a = [item.product_id for item in RETURN_A_PRODUCTS]
    previous = _without_nested_loops(cursor)
    outcomes: list[RuleOutcome] = []
    try:
        for fact_table, revision_table in FBI_FACT_SOURCE_ROWS:
            if not _count(cursor, f"SELECT (EXISTS (SELECT 1 FROM {fact_table}))::int"):
                outcomes.append(RuleOutcome(fact_table, "not_applicable"))
                continue
            cursor.execute(
                f"""
                SELECT fact.capture_id::text, 'revision' AS side, COUNT(*)
                  FROM {fact_table} AS fact
                 WHERE fact.product_id <> ALL(%(return_a)s)
                   AND NOT EXISTS (
                       SELECT 1 FROM {revision_table} AS revision
                        WHERE revision.capture_id = fact.capture_id
                          AND revision.source_row_index = fact.source_row_index)
                 GROUP BY fact.capture_id
                UNION ALL
                SELECT fact.capture_id::text, 'return_a_source_row', COUNT(*)
                  FROM {fact_table} AS fact
                 WHERE fact.product_id = ANY(%(return_a)s)
                   AND NOT EXISTS (
                       SELECT 1 FROM silver_fbi.return_a_source_row AS source_row
                        WHERE source_row.capture_id = fact.capture_id
                          AND source_row.source_row_index = fact.source_row_index
                          AND source_row.ori7 = LEFT(fact.subject_code, 7))
                 GROUP BY fact.capture_id
                 ORDER BY 1, 2
                """,
                {"return_a": return_a},
            )
            missing = cursor.fetchall()
            total = sum(int(count) for _capture, _side, count in missing)
            outcomes.append(
                RuleOutcome(
                    fact_table,
                    "fail" if missing else "pass",
                    observed_count=total,
                    expected_count=0,
                    evidence=[
                        f"capture {capture}: {count} facts with no {side} row"
                        for capture, side, count in missing[:EVIDENCE_LIMIT]
                    ],
                )
            )
    finally:
        _restore_nested_loops(cursor, previous)
    return outcomes


def nass_slice_ledger(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-NASS-002 — preflight counts, captures, and slice states agree."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.usda_nass_slice")
    if total == 0:
        return [RuleOutcome("control.usda_nass_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.slice_key, slice.status
          FROM control.usda_nass_slice AS slice
         WHERE slice.status IN ('preflighted')
            OR (slice.status = 'captured'
                AND slice.captured_row_count <> slice.provider_count)
            OR (slice.status = 'captured' AND slice.data_capture_id IS NULL)
        """,
        order_by="1, 2",
    )
    advanced, advanced_total = _offenders(
        cursor,
        """
        SELECT release.run_id, release.product_id
          FROM control.usda_nass_release AS release
          JOIN control.usda_nass_slice AS slice
            ON slice.run_id = release.run_id
         WHERE release.decision = 'ingest'
           AND slice.status IN ('over_limit', 'partial')
        """,
        order_by="1, 2",
    )
    combined = offenders + ["advanced:" + entry for entry in advanced]
    return [
        RuleOutcome(
            "control.usda_nass_slice",
            "fail" if combined else "pass",
            # Two offender sets, so the exact count is their sum.
            observed_count=offenders_total + advanced_total,
            expected_count=0,
            evidence=combined[:EVIDENCE_LIMIT],
        )
    ]


def bea_table_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BEA-002 — every in-scope captured row is replayed; no table is left unreplayed.

    A capture still ``captured`` was never replayed: until a later run of its
    table publishes, that table owes a load. The later run marks it
    ``superseded`` (a stack restart left CAINC5N ``captured`` on 2026-12-03),
    which passes only while it names a later run of the same table that was
    published or read the bytes already served.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.bea_table_capture")
    if total == 0:
        return [RuleOutcome("control.bea_table_capture", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT capture.run_id, capture.table_code, capture.status
          FROM control.bea_table_capture AS capture
          LEFT JOIN LATERAL (
                SELECT COUNT(DISTINCT revision.source_row_index) AS rows_replayed
                  FROM silver_bea.observation_revision AS revision
                 WHERE revision.capture_id = capture.capture_id
          ) AS parsed ON TRUE
         WHERE capture.status = 'captured'
            OR (capture.status IN ('silver_ready', 'published')
                AND parsed.rows_replayed <> capture.in_scope_row_count)
            OR (capture.status = 'superseded'
                AND NOT EXISTS (
                    SELECT 1
                      FROM control.bea_table_capture AS later
                     WHERE later.run_id = capture.superseded_by_run_id
                       AND later.table_code = capture.table_code
                       AND later.status IN ('published', 'unchanged')
                       AND later.created_at > capture.created_at
                ))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.bea_table_capture",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def qcew_slice_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-QCEW-002 — every in-scope captured row is a revision or quarantined."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.bls_qcew_slice")
    if total == 0:
        return [RuleOutcome("control.bls_qcew_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.industry_code, slice.status
          FROM control.bls_qcew_slice AS slice
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS revisions
                  FROM silver_bls_qcew.observation_revision AS revision
                 WHERE revision.capture_id = slice.capture_id
          ) AS parsed ON TRUE
          LEFT JOIN LATERAL (
                SELECT COUNT(DISTINCT quarantine.source_row_index) AS rows_set_aside
                  FROM silver_bls_qcew.observation_quarantine AS quarantine
                 WHERE quarantine.capture_id = slice.capture_id
                   AND quarantine.source_row_index > 0
          ) AS set_aside ON TRUE
         WHERE slice.status = 'captured'
            OR (slice.status IN ('silver_ready', 'published')
                AND parsed.revisions <> (slice.in_scope_row_count - set_aside.rows_set_aside)
                    * CASE slice.period WHEN 'a' THEN 4 ELSE 6 END)
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.bls_qcew_slice",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bps_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-BPS-002 — every in-scope captured row is a revision; no file is left unreplayed."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.census_bps_slice")
    if total == 0:
        return [RuleOutcome("control.census_bps_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.slice_key, slice.status
          FROM control.census_bps_slice AS slice
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS revisions
                  FROM silver_census_bps.observation_revision AS revision
                 WHERE revision.capture_id = slice.capture_id
          ) AS parsed ON TRUE
         WHERE slice.status = 'captured'
            OR (slice.status IN ('silver_ready', 'published')
                AND parsed.revisions <> slice.in_scope_row_count
                    * CASE WHEN slice.slice_key = 'state' THEN 8 ELSE 12 END)
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.census_bps_slice",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def irs_migration_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-IRS-002 — every captured row is a flow, a refusal or quarantined; no file left unreplayed."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.irs_migration_file")
    if total == 0:
        return [RuleOutcome("control.irs_migration_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.direction, file.year_pair, file.status
          FROM control.irs_migration_file AS file
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS rows_replayed
                  FROM silver_irs_migration.flow_revision AS revision
                 WHERE revision.capture_id = file.capture_id
          ) AS parsed ON TRUE
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS flows
                  FROM silver_irs_migration.fact_flow AS fact
                 WHERE fact.capture_id = file.capture_id
          ) AS conformed ON TRUE
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND (parsed.rows_replayed <> file.parsed_row_count
                     OR conformed.flows + file.refused_row_count <> file.parsed_row_count))
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "control.irs_migration_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def irs_migration_total_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-IRS-004 — the parts of a county's migration sum to the file's own total.

    Read from every row the newest published file states, refused or not:
    the rule checks the file against itself, before conformance.
    """
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.irs_migration_file WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("silver_irs_migration.flow_revision", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH published AS (
            SELECT file.direction, file.year_pair, file.capture_id, capture.retrieved_at
              FROM control.irs_migration_file AS file
              JOIN raw_capture.response_capture AS capture ON capture.capture_id = file.capture_id
             WHERE file.status = 'published'
        ), newest AS (
            SELECT candidate.capture_id
              FROM published AS candidate
             WHERE NOT EXISTS (
                   SELECT 1 FROM published AS later
                    WHERE later.direction = candidate.direction
                      AND later.year_pair = candidate.year_pair
                      AND (later.retrieved_at, later.capture_id::TEXT)
                          > (candidate.retrieved_at, candidate.capture_id::TEXT)
             )
        ), parts AS (
            SELECT revision.direction, revision.year_pair, revision.subject_geo_id,
                   MAX(revision.returns) FILTER (WHERE revision.category = 'total_us_and_foreign')
                       AS total_returns,
                   COALESCE(SUM(revision.returns) FILTER (
                       WHERE revision.category = 'county'
                          OR LEFT(revision.category, 8) = 'foreign_'
                          OR (LEFT(revision.category, 12) = 'other_flows_'
                              AND revision.category NOT IN ('other_flows_northeast', 'other_flows_midwest',
                                                            'other_flows_south', 'other_flows_west'))
                   ), 0)
                   -- From 1995-1996 the four regions split "different
                   -- state"; before it they are the remaining different-state
                   -- flows themselves, beside "same state".
                   + CASE WHEN COUNT(*) FILTER (
                              WHERE revision.category = 'other_flows_different_state'
                          ) = 0
                          THEN COALESCE(SUM(revision.returns) FILTER (
                              WHERE revision.category IN ('other_flows_northeast', 'other_flows_midwest',
                                                          'other_flows_south', 'other_flows_west')
                          ), 0)
                          ELSE 0 END AS part_returns,
                   COUNT(*) FILTER (WHERE revision.value_status = 'withheld') AS withheld_parts
              FROM silver_irs_migration.flow_revision AS revision
              JOIN newest ON newest.capture_id = revision.capture_id
             GROUP BY revision.direction, revision.year_pair, revision.subject_geo_id
        )
        SELECT direction, year_pair, subject_geo_id, total_returns, part_returns, withheld_parts
          FROM parts
         WHERE total_returns IS NOT NULL
           AND (part_returns > total_returns
                OR (withheld_parts = 0 AND part_returns <> total_returns))
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_irs_migration.flow_revision",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: The newest published capture of each SOI income file (product, tax year).
#: Written as "no later published capture" because an offender query may
#: not carry an ORDER BY (``_offenders``).
_SOI_NEWEST_FILES = """
    published AS (
        SELECT file.capture_id, file.file_kind, file.tax_year, capture.retrieved_at
          FROM control.irs_soi_file AS file
          JOIN raw_capture.response_capture AS capture ON capture.capture_id = file.capture_id
         WHERE file.status = 'published'
    ), newest AS (
        SELECT published.capture_id, published.file_kind, published.tax_year
          FROM published
         WHERE NOT EXISTS (
                SELECT 1 FROM published AS later
                 WHERE later.file_kind = published.file_kind
                   AND later.tax_year = published.tax_year
                   AND (later.retrieved_at, later.capture_id::TEXT)
                       > (published.retrieved_at, published.capture_id::TEXT)
         )
    )
"""


def irs_soi_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-SOI-002 — every captured row is values or quarantined; no file left unreplayed."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.irs_soi_file")
    if total == 0:
        return [RuleOutcome("control.irs_soi_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.file_kind, file.tax_year, file.status
          FROM control.irs_soi_file AS file
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS revisions,
                       COUNT(DISTINCT revision.source_row_index) AS rows_read
                  FROM silver_irs_soi.observation_revision AS revision
                 WHERE revision.capture_id = file.capture_id
          ) AS parsed ON TRUE
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS facts
                  FROM silver_irs_soi.fact_observation AS fact
                 WHERE fact.capture_id = file.capture_id
          ) AS conformed ON TRUE
         WHERE file.status = 'captured'
            OR (file.status = 'quarantined' AND conformed.facts <> 0)
            OR (file.status IN ('silver_ready', 'published')
                AND (conformed.facts <> parsed.revisions
                     OR parsed.rows_read + file.quarantined_row_count
                        <> file.captured_row_count))
        """,
        order_by="2, 3, 1",
    )
    return [
        RuleOutcome(
            "control.irs_soi_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def irs_soi_county_sum(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-SOI-003 — a state's counties sum to its total within 1 percent.

    Read from the newest published county totals file of each tax year, in
    returns and adjusted gross income; a state with a county whose value is
    missing is not compared.
    """
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.irs_soi_file "
        "WHERE status = 'published' AND file_kind = 'county_total'",
    )
    if total == 0:
        return [RuleOutcome("silver_irs_soi.fact_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        WITH {_SOI_NEWEST_FILES},
        rows AS (
            SELECT fact.tax_year, fact.metric_key, fact.geo_type, fact.value,
                   SPLIT_PART(SPLIT_PART(fact.geo_id, '|', 1), ':', 2) AS state_fips
              FROM silver_irs_soi.fact_observation AS fact
              JOIN newest ON newest.capture_id = fact.capture_id
             WHERE newest.file_kind = 'county_total'
               AND fact.metric_key IN ('returns', 'agi')
               AND fact.geo_type IN ('state', 'county')
        ), compared AS (
            SELECT tax_year, metric_key, state_fips,
                   MAX(value) FILTER (WHERE geo_type = 'state') AS state_total,
                   SUM(value) FILTER (WHERE geo_type = 'county') AS county_sum,
                   COUNT(*) FILTER (WHERE geo_type = 'county' AND value IS NULL) AS missing
              FROM rows
             GROUP BY tax_year, metric_key, state_fips
        )
        SELECT tax_year, metric_key, state_fips, state_total, county_sum
          FROM compared
         WHERE state_total IS NOT NULL AND county_sum IS NOT NULL AND missing = 0
           AND ABS(county_sum - state_total) > 0.01 * ABS(state_total)
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_irs_soi.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def irs_soi_band_sum(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-SOI-004 — returns across AGI bands sum to all returns within 1 percent.

    The county band file is checked against the county totals file of the
    same tax year, the state file against its own all-returns row; a place
    with a band whose count is missing is not compared.
    """
    del scope
    from data_ingestion_toolbox.irs_soi.registry import AGI_BANDS, ALL_RETURNS

    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.irs_soi_file "
        "WHERE status = 'published' AND file_kind IN ('county_agi', 'state')",
    )
    if total == 0:
        return [RuleOutcome("silver_irs_soi.fact_observation", "not_applicable")]
    band_keys = sorted(f"returns:{code}" for code in AGI_BANDS if code != ALL_RETURNS)
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        WITH {_SOI_NEWEST_FILES},
        bands AS (
            SELECT newest.file_kind, fact.tax_year, fact.geo_id,
                   SUM(fact.value) AS band_sum,
                   COUNT(*) FILTER (WHERE fact.value IS NULL) AS missing
              FROM silver_irs_soi.fact_observation AS fact
              JOIN newest ON newest.capture_id = fact.capture_id
             WHERE newest.file_kind IN ('county_agi', 'state')
               AND fact.metric_key = ANY(%s)
             GROUP BY newest.file_kind, fact.tax_year, fact.geo_id
        ), totals AS (
            SELECT CASE WHEN newest.file_kind = 'county_total' THEN 'county_agi'
                        ELSE 'state' END AS file_kind,
                   fact.tax_year, fact.geo_id, fact.value AS all_returns
              FROM silver_irs_soi.fact_observation AS fact
              JOIN newest ON newest.capture_id = fact.capture_id
             WHERE newest.file_kind IN ('county_total', 'state')
               AND fact.metric_key = 'returns'
        )
        SELECT bands.file_kind, bands.tax_year, bands.geo_id,
               totals.all_returns, bands.band_sum
          FROM bands
          JOIN totals USING (file_kind, tax_year, geo_id)
         WHERE bands.missing = 0 AND totals.all_returns IS NOT NULL
           AND ABS(bands.band_sum - totals.all_returns) > 0.01 * ABS(totals.all_returns)
        """,
        order_by="1, 2, 3",
        params=(band_keys,),
    )
    return [
        RuleOutcome(
            "silver_irs_soi.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bls_bimonthly_cadence(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-BLS-009 — an every-other-month CPI metro has no two consecutive months."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_bls.fact_labor_statistics
         WHERE program = 'cu' AND geo_level = 'provider_area'
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_bls.fact_labor_statistics", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT later.series_id, later.duration_start
          FROM silver_bls.fact_labor_statistics AS later
          JOIN silver_bls.fact_labor_statistics AS earlier
            ON earlier.series_id = later.series_id
           AND earlier.duration_start = (later.duration_start - INTERVAL '1 month')::DATE
           AND earlier.period ~ '^M(0[1-9]|1[0-2])$'
         WHERE later.program = 'cu'
           AND later.geo_level = 'provider_area'
           AND later.period ~ '^M(0[1-9]|1[0-2])$'
           AND SUBSTRING(later.series_id FROM 5 FOR 4) NOT IN ('S12A', 'S23A', 'S49A')
           AND later.value IS NOT NULL
           AND earlier.value IS NOT NULL
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_bls.fact_labor_statistics",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bls_list_freshness(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-BLS-010 — no stored BLS list goes six months without a refresh (ADR-0015)."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM raw_bls.bls_list_refresh")
    if total == 0:
        return [RuleOutcome("raw_bls.bls_list_refresh", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT list_name,
               COALESCE(refreshed_via, 'never') AS refreshed_via,
               COALESCE(last_refreshed_at, refused_since) AS fresh_as_of,
               last_refusal
          FROM raw_bls.bls_list_refresh
         WHERE COALESCE(last_refreshed_at, refused_since)
               < NOW() - %s::INTERVAL
        """,
        order_by="1",
        params=(BLS_LIST_STALE_AFTER,),
    )
    return [
        RuleOutcome(
            "raw_bls.bls_list_refresh",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def eia_read_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-EIA-002 — every captured row is replayed; no read is left unreplayed."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.eia_read")
    if total == 0:
        return [RuleOutcome("control.eia_read", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT read.run_id, read.status, read.row_total, replayed.rows_kept
          FROM control.eia_read AS read
          LEFT JOIN LATERAL (
                SELECT (SELECT COUNT(*) FROM silver_eia.price_revision AS revision
                         WHERE revision.run_id = read.run_id)
                     -- The energy routes keep their revisions beside gasoline's.
                     + (SELECT COUNT(*) FROM silver_eia.energy_price_revision AS energy
                         WHERE energy.run_id = read.run_id)
                     + (SELECT COUNT(*) FROM silver_eia.observation_quarantine AS rejected
                         WHERE rejected.run_id = read.run_id AND rejected.row_index >= 0)
                     -- Repeats of a stored week are accounted for, not stored.
                     + read.repeated_row_count
                       AS rows_kept
          ) AS replayed ON TRUE
         WHERE read.status = 'captured'
            OR (read.status IN ('silver_ready', 'published')
                AND replayed.rows_kept <> read.row_total)
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.eia_read",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def eia_outside_survey_season(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-EIA-005 -- a heating fuel price outside October to March is reported."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_eia.fact_energy_price")
    if total == 0:
        return [RuleOutcome("silver_eia.fact_energy_price", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.series_id, fact.period_start, fact.value_source
          FROM silver_eia.fact_energy_price AS fact
          JOIN control.eia_read AS read ON read.run_id = fact.run_id
         WHERE fact.outside_survey_season
           AND fact.value_status = 'valid'
           AND read.status = 'published'
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_eia.fact_energy_price",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bea_price_parity_reference(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BEA-005 — the nation's all-items price parity is 100 in every year."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_bea.fact_observation
         WHERE table_code IN ('SARPP', 'MARPP', 'PARPP')
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_bea.fact_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.table_code, fact.year, fact.value_source
          FROM silver_bea.fact_observation AS fact
          JOIN control.bea_table_capture AS capture
            ON capture.capture_id = fact.capture_id
         WHERE fact.table_code IN ('SARPP', 'MARPP', 'PARPP')
           AND fact.line_code = '1'
           AND fact.geo_id = 'us:1'
           AND capture.status = 'published'
           -- The newest published release of each table's year.
           AND fact.retrieved_at = (
                SELECT MAX(other.retrieved_at)
                  FROM silver_bea.fact_observation AS other
                  JOIN control.bea_table_capture AS other_capture
                    ON other_capture.capture_id = other.capture_id
                 WHERE other.table_code = fact.table_code
                   AND other.line_code = '1'
                   AND other.geo_id = 'us:1'
                   AND other.year = fact.year
                   AND other_capture.status = 'published'
           )
           AND fact.value IS DISTINCT FROM 100
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_bea.fact_observation",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: (table, total line, part lines) -- each total and the lines that make it.
#: Refundable tax credits (5000) overlap the programs and are in no sum.
_BEA_PROGRAM_GROUPS = ("2100", "2200", "2300", "2400", "2500", "2600", "2700")
BEA_COMPONENT_SUMS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("CAINC35", "1000", ("2000", "3000", "4000")),
    ("CAINC35", "2000", _BEA_PROGRAM_GROUPS),
    ("SAINC35", "1000", ("2000", "3000", "4000")),
    ("SAINC35", "2000", _BEA_PROGRAM_GROUPS),
    ("SAINC50", "60", ("70", "120", "180", "230")),
)


def _without_nested_loops(cursor: Any) -> str:
    """Refuse nested loops for this transaction; return the setting to restore.

    The BEA rules join the newest capture's facts to the capture ledger and to
    each other. Planned while a table is new, the estimates are a row or two
    and a nested loop is chosen; after a first load of millions of rows that
    plan would be ruinous, so the join is hashed or merged instead.
    """
    cursor.execute("SELECT current_setting('enable_nestloop')")
    previous = cursor.fetchone()[0]
    cursor.execute("SELECT set_config('enable_nestloop', 'off', true)")
    cursor.fetchone()
    return previous


def _restore_nested_loops(cursor: Any, previous: str) -> None:
    cursor.execute("SELECT set_config('enable_nestloop', %s, true)", (previous,))
    cursor.fetchone()


def bea_component_sums(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-BEA-006 — transfer receipts and personal taxes add up within a release."""
    del scope
    tables = sorted({table for table, _total, _parts in BEA_COMPONENT_SUMS})
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.bea_table_capture "
        "WHERE status = 'published' AND table_code = ANY(%s)",
        (tables,),
    )
    if total == 0:
        return [RuleOutcome("silver_bea.fact_observation", "not_applicable")]
    groups = [
        (table, total_line, list(parts))
        for table, total_line, parts in BEA_COMPONENT_SUMS
    ]
    previous = _without_nested_loops(cursor)
    try:
        offenders, offenders_total = _offenders(
            cursor,
            """
            WITH rule (table_code, total_line, parts) AS (
                SELECT * FROM UNNEST(%s::TEXT[], %s::TEXT[], %s::TEXT[])
            ),
            newest AS (
                -- Each table's newest published capture: one file holds every
                -- line, so its parts and totals share one release.
                SELECT capture.table_code, capture.run_id
                  FROM control.bea_table_capture AS capture
                 WHERE capture.status = 'published'
                   AND capture.table_code = ANY(%s)
                   AND NOT EXISTS (
                        SELECT 1 FROM control.bea_table_capture AS newer
                         WHERE newer.table_code = capture.table_code
                           AND newer.status = 'published'
                           AND (newer.release_date, newer.updated_at, newer.run_id)
                               > (capture.release_date, capture.updated_at, capture.run_id)
                   )
            ),
            sums AS (
                SELECT fact.table_code, rule.total_line, fact.geo_id, fact.year,
                       MAX(fact.value) FILTER (
                           WHERE fact.line_code = rule.total_line AND fact.value_status = 'valid'
                       ) AS total_value,
                       SUM(fact.value) FILTER (
                           WHERE fact.line_code = ANY(STRING_TO_ARRAY(rule.parts, ','))
                       ) AS parts_value,
                       COUNT(*) FILTER (
                           WHERE fact.line_code = ANY(STRING_TO_ARRAY(rule.parts, ','))
                             AND fact.value_status = 'valid'
                       ) AS valid_parts,
                       CARDINALITY(STRING_TO_ARRAY(rule.parts, ',')) AS part_count
                  FROM newest
                  JOIN silver_bea.fact_observation AS fact
                    -- `bea_fact_run_idx`: one run is one capture of one table.
                    ON fact.run_id = newest.run_id
                   AND fact.table_code = newest.table_code
                  JOIN rule ON rule.table_code = fact.table_code
                   AND (fact.line_code = rule.total_line
                        OR fact.line_code = ANY(STRING_TO_ARRAY(rule.parts, ',')))
                 GROUP BY fact.table_code, rule.total_line, rule.parts, fact.geo_id, fact.year
            )
            SELECT sums.table_code, sums.total_line, sums.geo_id, sums.year,
                   sums.total_value, sums.parts_value
              FROM sums
             WHERE sums.total_value IS NOT NULL
               AND sums.valid_parts = sums.part_count
               AND ABS(sums.parts_value - sums.total_value)
                   > GREATEST(0.005 * ABS(sums.total_value), 3)
            """,
            order_by="1, 2, 3, 4",
            params=(
                [group[0] for group in groups],
                [group[1] for group in groups],
                [",".join(group[2]) for group in groups],
                tables,
            ),
        )
    finally:
        _restore_nested_loops(cursor, previous)
    return [
        RuleOutcome(
            "silver_bea.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bea_transfer_total_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BEA-007 — CAINC35's total agrees with CAINC4 line 47 in a shared release."""
    del scope
    shared = _count(
        cursor,
        """
        SELECT COUNT(*)
          FROM (
                SELECT release_date FROM control.bea_table_capture
                 WHERE status = 'published' AND table_code = 'CAINC35'
                INTERSECT
                SELECT release_date FROM control.bea_table_capture
                 WHERE status = 'published' AND table_code = 'CAINC4'
          ) AS releases
        """,
    )
    if shared == 0:
        return [RuleOutcome("silver_bea.fact_observation", "not_applicable")]
    previous = _without_nested_loops(cursor)
    try:
        offenders, offenders_total = _offenders(
            cursor,
            """
            WITH newest AS (
                -- The newest capture of each table's each release.
                SELECT capture.table_code, capture.release_date, capture.run_id
                  FROM control.bea_table_capture AS capture
                 WHERE capture.status = 'published'
                   AND capture.table_code IN ('CAINC35', 'CAINC4')
                   AND NOT EXISTS (
                        SELECT 1 FROM control.bea_table_capture AS newer
                         WHERE newer.table_code = capture.table_code
                           AND newer.release_date = capture.release_date
                           AND newer.status = 'published'
                           AND (newer.updated_at, newer.run_id)
                               > (capture.updated_at, capture.run_id)
                   )
            ),
            programs AS (
                SELECT newest.release_date, fact.geo_id, fact.year, fact.value
                  FROM newest
                  JOIN silver_bea.fact_observation AS fact
                    ON fact.run_id = newest.run_id
                   AND fact.table_code = 'CAINC35' AND fact.line_code = '1000'
                 WHERE newest.table_code = 'CAINC35' AND fact.value_status = 'valid'
            ),
            totals AS (
                SELECT newest.release_date, fact.geo_id, fact.year, fact.value
                  FROM newest
                  JOIN silver_bea.fact_observation AS fact
                    ON fact.run_id = newest.run_id
                   AND fact.table_code = 'CAINC4' AND fact.line_code = '47'
                 WHERE newest.table_code = 'CAINC4' AND fact.value_status = 'valid'
            )
            SELECT programs.release_date, programs.geo_id, programs.year,
                   programs.value AS programs_total, totals.value AS income_line_47
              FROM programs
              JOIN totals
                ON totals.release_date = programs.release_date
               AND totals.geo_id = programs.geo_id
               AND totals.year = programs.year
             WHERE ABS(programs.value - totals.value)
                   > GREATEST(0.005 * ABS(totals.value), 3)
            """,
            order_by="1, 2, 3",
        )
    finally:
        _restore_nested_loops(cursor, previous)
    return [
        RuleOutcome(
            "silver_bea.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cbp_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-CBP-002 — every in-scope captured row is replayed; no file is left unreplayed."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.census_cbp_file")
    if total == 0:
        return [RuleOutcome("control.census_cbp_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.kind, file.year, file.status
          FROM control.census_cbp_file AS file
          LEFT JOIN LATERAL (
                SELECT COUNT(DISTINCT revision.source_row_index) AS rows_replayed
                  FROM silver_census_cbp.observation_revision AS revision
                 WHERE revision.capture_id = file.capture_id
          ) AS parsed ON TRUE
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND parsed.rows_replayed <> file.in_scope_row_count)
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "control.census_cbp_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cbp_sector_sum(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-CBP-004 — sector establishment counts never sum past their total."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM gold_census_cbp.observation_latest WHERE measure = 'est'",
    )
    if total == 0:
        return [RuleOutcome("gold_census_cbp.observation_latest", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT parts.geo_id, parts.year, parts.total_est, parts.sector_est
          FROM (
                SELECT geo_id, year,
                       MAX(value) FILTER (WHERE naics_key = 'total') AS total_est,
                       COALESCE(SUM(value) FILTER (WHERE naics_key <> 'total'), 0) AS sector_est
                  FROM gold_census_cbp.observation_latest
                 WHERE measure = 'est'
                 GROUP BY geo_id, year
          ) AS parts
         WHERE parts.total_est IS NOT NULL AND parts.sector_est > parts.total_est
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "gold_census_cbp.observation_latest",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def lodes_slice_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-LODES-002 — no state-year left unreplayed; every readable file reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.census_lodes_slice")
    if total == 0:
        return [RuleOutcome("control.census_lodes_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.state, slice.year, file.family
          FROM control.census_lodes_slice AS slice
          LEFT JOIN control.census_lodes_file AS file
            ON file.run_id = slice.run_id AND file.status = 'captured'
         WHERE slice.status = 'captured'
            OR (slice.status IN ('silver_ready', 'published')
                AND file.row_count > file.quarantined_count
                AND NOT EXISTS (
                    SELECT 1 FROM silver_census_lodes.fact_area AS area
                     WHERE area.run_id = slice.run_id AND area.family = file.family
                    UNION ALL
                    SELECT 1 FROM silver_census_lodes.fact_flow AS flow
                     WHERE flow.run_id = slice.run_id
                       AND 'od_' || flow.part = file.family
                ))
        """,
        order_by="1, 2, 3, 4",
    )
    return [
        RuleOutcome(
            "control.census_lodes_slice",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def lodes_od_workplace_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-LODES-004 — OD jobs by work county equal the workplace file's total."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_census_lodes.fact_area AS area
        JOIN control.census_lodes_slice AS slice USING (run_id)
        WHERE slice.status = 'published' AND area.family = 'wac' AND area.column_code = 'C000'
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_census_lodes.fact_flow", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT area.run_id, area.geo_id, area.value AS workplace_jobs,
               COALESCE(od.jobs, 0) AS od_jobs
          FROM silver_census_lodes.fact_area AS area
          JOIN control.census_lodes_slice AS slice USING (run_id)
          LEFT JOIN LATERAL (
                SELECT SUM(flow.jobs) AS jobs FROM silver_census_lodes.fact_flow AS flow
                 WHERE flow.run_id = area.run_id AND flow.work_geo_id = area.geo_id
          ) AS od ON TRUE
         WHERE slice.status = 'published' AND area.family = 'wac' AND area.column_code = 'C000'
           AND EXISTS (
                SELECT 1 FROM control.census_lodes_file AS file
                 WHERE file.run_id = area.run_id AND file.family = 'od_main' AND file.status = 'captured'
           )
           AND area.value <> COALESCE(od.jobs, 0)
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_census_lodes.fact_flow",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def lodes_served_sums(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-LODES-005 — every published state-year with rows serves its sums."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.census_lodes_slice WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("gold_census_lodes.observation_fact", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.state, slice.year
          FROM control.census_lodes_slice AS slice
         WHERE slice.status = 'published'
           AND EXISTS (
                SELECT 1 FROM control.census_lodes_file AS file
                 WHERE file.run_id = slice.run_id AND file.status = 'captured'
                   AND file.family IN ('rac', 'wac')
                   AND file.row_count > file.quarantined_count
           )
           AND NOT EXISTS (
                SELECT 1 FROM gold_census_lodes.observation_fact AS fact
                 WHERE fact.run_id = slice.run_id
           )
        """,
        order_by="3 DESC, 2, 1",
    )
    return [
        RuleOutcome(
            "gold_census_lodes.observation_fact",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def lodes_year_coverage(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-LODES-006 — a published year has every registered state published."""
    del scope
    from data_ingestion_toolbox.census_lodes.registry import STATES

    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.census_lodes_slice WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("control.census_lodes_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT years.year, registered.state
          FROM (SELECT DISTINCT year FROM control.census_lodes_slice
                 WHERE status = 'published') AS years
         CROSS JOIN UNNEST(%s::TEXT[]) AS registered(state)
         WHERE NOT EXISTS (
                SELECT 1 FROM control.census_lodes_slice AS slice
                 WHERE slice.year = years.year AND slice.state = registered.state
                   AND slice.status = 'published'
         )
        """,
        order_by="1 DESC, 2",
        params=([state for state, _fips in STATES],),
    )
    return [
        RuleOutcome(
            "control.census_lodes_slice",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: A state's LODES jobs moving more than this share in one year is a break to
#: look at (a file's coverage change), not an economy: 2020 moved about 6 %.
LODES_STATE_JOBS_STEP = 0.25


def lodes_state_jobs_continuity(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-LODES-007 — a state's served jobs do not jump by a quarter between years.

    State-years whose jobs are a gap in ``gold_census_lodes.coverage_gap``
    (LEHD had not yet covered the state's employers) are not served and are
    not compared.
    """
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM gold_census_lodes.observation_fact
         WHERE metric_key = 'jobs' AND geo_type = 'state'
        """,
    )
    if total == 0:
        return [RuleOutcome("gold_census_lodes.observation_fact", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT fact.geo_id, fact.year, fact.value
              FROM gold_census_lodes.observation_fact AS fact
             WHERE fact.metric_key = 'jobs' AND fact.geo_type = 'state'
               AND NOT EXISTS (
                    SELECT 1 FROM gold_census_lodes.observation_fact AS newer
                     WHERE newer.metric_key = 'jobs' AND newer.geo_id = fact.geo_id
                       AND newer.year = fact.year
                       AND (newer.release_key, newer.retrieved_at)
                           > (fact.release_key, fact.retrieved_at)
               )
               -- A state-year whose workplace file LEHD did not cover is not
               -- served, so it is not a step: the first covered year has no
               -- previous one.
               AND NOT EXISTS (
                    SELECT 1 FROM gold_census_lodes.coverage_gap AS gap
                     WHERE gap.run_id = fact.run_id AND gap.metric_key = 'jobs'
               )
        )
        SELECT current.geo_id, current.year, previous.value AS previous_value,
               current.value
          FROM newest AS current
          JOIN newest AS previous
            ON previous.geo_id = current.geo_id AND previous.year = current.year - 1
         WHERE previous.value > 0
           AND ABS(current.value - previous.value)::NUMERIC / previous.value > %s
        """,
        order_by="1, 2",
        params=(LODES_STATE_JOBS_STEP,),
    )
    return [
        RuleOutcome(
            "gold_census_lodes.observation_fact",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def aqs_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-AQS-002 — no file left unreplayed; every readable one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.epa_aqs_file")
    if total == 0:
        return [RuleOutcome("control.epa_aqs_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.year, file.status, file.in_scope_row_count
          FROM control.epa_aqs_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.in_scope_row_count > (
                    SELECT COUNT(*) FROM silver_epa_aqs.quarantine AS quarantine
                     WHERE quarantine.run_id = file.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_epa_aqs.monitor_fact AS fact
                     WHERE fact.run_id = file.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.epa_aqs_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def aqs_value_and_geography(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-AQS-004 — no negative statistic; every monitor's county resolved."""
    del scope
    total = _count(
        cursor, "SELECT COUNT(*) FROM control.epa_aqs_file WHERE status = 'published'"
    )
    if total == 0:
        return [RuleOutcome("silver_epa_aqs.monitor_fact", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.run_id, fact.monitor_id, fact.event_type, fact.geography_status
          FROM silver_epa_aqs.monitor_fact AS fact
          JOIN control.epa_aqs_file AS file USING (run_id)
         WHERE file.status = 'published'
           AND (fact.value < 0 OR fact.geography_status <> 'resolved')
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_epa_aqs.monitor_fact",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def normals_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-NOAA-002 — no archive left unreplayed; every readable one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.noaa_normals_file")
    if total == 0:
        return [RuleOutcome("control.noaa_normals_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.archive_version, file.status, file.station_file_count
          FROM control.noaa_normals_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.station_file_count > (
                    SELECT COUNT(*) FROM silver_noaa_normals.quarantine AS quarantine
                     WHERE quarantine.run_id = file.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_noaa_normals.station AS station
                     WHERE station.run_id = file.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.noaa_normals_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def normals_value_and_geography(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-NOAA-004 — no negative accumulation; U.S. stations land in one county within the cap."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.noaa_normals_file WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("silver_noaa_normals.station", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT station.run_id, station.station_id, station.geography_status, station.geography_reason
          FROM silver_noaa_normals.station AS station
          JOIN control.noaa_normals_file AS file USING (run_id)
         WHERE file.status = 'published'
           AND (station.geography_status = 'ambiguous'
                OR (station.geography_status = 'unmapped' AND LEFT(station.station_id, 2) = 'US')
                -- A nearest-county placement stays within the loader's cap.
                OR (station.placement_method = 'nearest_county'
                    AND station.placement_distance_m > 1000)
                OR EXISTS (
                    SELECT 1 FROM silver_noaa_normals.station_normal AS normal
                     WHERE normal.run_id = station.run_id
                       AND normal.station_id = station.station_id
                       AND normal.value < 0
                       AND normal.measure IN (
                           'annual_precipitation', 'annual_heating_degree_days', 'annual_cooling_degree_days'
                       )
                )
                OR EXISTS (
                    SELECT 1 FROM silver_noaa_normals.station_monthly_normal AS normal
                     WHERE normal.run_id = station.run_id
                       AND normal.station_id = station.station_id
                       AND normal.value < 0
                       AND normal.measure IN (
                           'monthly_precipitation', 'monthly_snowfall',
                           'monthly_heating_degree_days', 'monthly_cooling_degree_days'
                       )
                ))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_noaa_normals.station",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def climdiv_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-CLIMDIV-002 — no file left unreplayed; no stored month names an unpublished file."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.noaa_climdiv_file")
    if total == 0:
        return [RuleOutcome("control.noaa_climdiv_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.file_element, file.file_name, file.status
          FROM control.noaa_climdiv_file AS file
         WHERE file.status IN ('captured', 'silver_ready')
        """,
        order_by="1, 2",
    )
    # The current table holds about 30 million rows, so it is not scanned:
    # every ledger row whose file is not published is checked for stored
    # months through the run index. A month can only be written by a run the
    # ledger records, because its capture is that run's.
    orphans, orphans_total = _offenders(
        cursor,
        """
        SELECT file.run_id, definition.measure, file.status
          FROM control.noaa_climdiv_file AS file
          JOIN gold_noaa_climdiv.measure_definition AS definition
            ON definition.file_element = file.file_element
         WHERE file.status <> 'published'
           AND EXISTS (
                SELECT 1 FROM silver_noaa_climdiv.county_month AS value_row
                 WHERE value_row.run_id = file.run_id
                   AND value_row.measure = definition.measure
               )
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.noaa_climdiv_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "silver_noaa_climdiv.county_month",
            "fail" if orphans else "pass",
            observed_count=orphans_total,
            expected_count=0,
            evidence=orphans[:EVIDENCE_LIMIT],
        ),
    ]


def treasury_mts_page_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-TREASURY-002 — no page left unreplayed; no stored line names an unpublished page."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.treasury_mts_page")
    if total == 0:
        return [RuleOutcome("control.treasury_mts_page", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT page.run_id, page.page_number, page.status
          FROM control.treasury_mts_page AS page
         WHERE page.status IN ('captured', 'silver_ready')
        """,
        order_by="1, 2",
    )
    orphans, orphans_total = _offenders(
        cursor,
        """
        SELECT line.record_date, line.line_code, line.run_id
          FROM silver_treasury_mts.statement_line AS line
         WHERE NOT EXISTS (
                SELECT 1 FROM control.treasury_mts_page AS page
                 WHERE page.run_id = line.run_id
                   AND page.capture_id = line.capture_id
                   AND page.status = 'published'
               )
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.treasury_mts_page",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "silver_treasury_mts.statement_line",
            "fail" if orphans else "pass",
            observed_count=orphans_total,
            expected_count=0,
            evidence=orphans[:EVIDENCE_LIMIT],
        ),
    ]


def treasury_mts_function_total(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-TREASURY-004 — function outlay lines add to total outlays within one dollar."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM silver_treasury_mts.statement_line WHERE line_code = '340'",
    )
    if total == 0:
        return [RuleOutcome("silver_treasury_mts.statement_line", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT total.record_date, total.current_fytd_amount, parts.amount
          FROM silver_treasury_mts.statement_line AS total
          JOIN (
                SELECT record_date, SUM(current_fytd_amount) AS amount
                  FROM silver_treasury_mts.statement_line
                 WHERE line_code::INTEGER BETWEEN 140 AND 330
                   AND value_status = 'valid'
                 GROUP BY record_date
               ) AS parts ON parts.record_date = total.record_date
         WHERE total.line_code = '340'
           AND total.value_status = 'valid'
           AND ABS(total.current_fytd_amount - parts.amount) > 1
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "silver_treasury_mts.statement_line",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: The newest published capture of every 2020 Census count with a value.
#: The newest published capture of each count. Written without ORDER BY (the
#: offender helper refuses one): the newest is the largest
#: (retrieved_at, capture_id) pair among the published captures.
_DECENNIAL_LATEST = """
    SELECT fact.dataset_id, fact.variable_id, fact.geo_id, fact.geo_type, fact.value
      FROM silver_census_decennial.fact_count AS fact
      JOIN control.census_decennial_slice AS slice
        ON slice.capture_id = fact.capture_id AND slice.status = 'published'
     WHERE fact.value_status = 'valid'
       AND NOT EXISTS (
           SELECT 1
             FROM silver_census_decennial.fact_count AS newer
             JOIN control.census_decennial_slice AS newer_slice
               ON newer_slice.capture_id = newer.capture_id
              AND newer_slice.status = 'published'
            WHERE newer.dataset_id = fact.dataset_id
              AND newer.variable_id = fact.variable_id
              AND newer.geo_id = fact.geo_id
              AND (newer.retrieved_at, newer.capture_id)
                  > (fact.retrieved_at, fact.capture_id)
       )
"""


def nces_ipeds_point_outside_county(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-IPEDS-003 — directory points outside the county their code names."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.nces_ipeds_file "
        "WHERE status = 'published' AND component_id = 'HD'",
    )
    if published == 0:
        return [RuleOutcome("silver_nces_ipeds.institution", "not_applicable")]
    # The newest published directory only, and each institution's own county
    # shape (any valid vintage): a bounded point-in-polygon per row.
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH directory AS (
            SELECT file.run_id FROM control.nces_ipeds_file AS file
             WHERE file.status = 'published' AND file.component_id = 'HD'
               AND file.collection_year = (
                   SELECT MAX(collection_year) FROM control.nces_ipeds_file
                    WHERE status = 'published' AND component_id = 'HD'
               )
        )
        SELECT institution.unitid, institution.county_geo_id, institution.institution_name
          FROM silver_nces_ipeds.institution AS institution
          JOIN directory ON directory.run_id = institution.run_id
         WHERE institution.county_status = 'resolved'
           AND institution.longitude IS NOT NULL
           AND institution.latitude IS NOT NULL
           AND EXISTS (
               SELECT 1 FROM silver_ref.dim_geo_geometry_version AS shape
                WHERE shape.geo_sk = institution.county_geo_sk AND shape.is_valid
           )
           AND NOT EXISTS (
               SELECT 1 FROM silver_ref.dim_geo_geometry_version AS shape
                WHERE shape.geo_sk = institution.county_geo_sk
                  AND shape.is_valid
                  AND ST_Covers(
                      shape.geom,
                      ST_SetSRID(ST_MakePoint(institution.longitude, institution.latitude), 4326)
                  )
           )
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "silver_nces_ipeds.institution",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cms_ltc_unplaced_facilities(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-CMSLTC-003 — CMS-671 facilities of the newest quarter on no county."""
    del scope
    newest = _count(
        cursor,
        "SELECT COUNT(*) FROM control.cms_ltc_file "
        "WHERE status = 'published' AND series_id = 'characteristics'",
    )
    if newest == 0:
        return [RuleOutcome("silver_cms_ltc.facility_report", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest_period AS (
            SELECT MAX(period_start) AS period_start FROM control.cms_ltc_file
             WHERE status = 'published' AND series_id = 'characteristics'
        ),
        quarter AS (
            -- The newest published read of the newest quarter only: a
            -- quarter read again (a parser contract change, a corrected
            -- file) has several published runs, and counting each would
            -- list every facility once per read.
            SELECT file.run_id FROM control.cms_ltc_file AS file
              JOIN newest_period ON newest_period.period_start = file.period_start
             WHERE file.status = 'published' AND file.series_id = 'characteristics'
               AND file.published_at = (
                   SELECT MAX(again.published_at) FROM control.cms_ltc_file AS again
                    WHERE again.status = 'published'
                      AND again.series_id = 'characteristics'
                      AND again.period_start = newest_period.period_start
               )
        )
        SELECT CASE WHEN EXISTS (
                        SELECT 1
                          FROM silver_cms_ltc.facility_report AS any_cost
                          JOIN control.cms_ltc_file AS any_file
                            ON any_file.run_id = any_cost.run_id
                           AND any_file.status = 'published'
                         WHERE any_cost.ccn = report.ccn
                           AND any_cost.series_id = 'cost_report'
                    ) THEN 'county_name_not_matched' ELSE 'no_cost_report' END AS reason,
               report.ccn, report.state_code, report.facility_name
          FROM silver_cms_ltc.facility_report AS report
          JOIN quarter ON quarter.run_id = report.run_id
         WHERE NOT EXISTS (
               SELECT 1
                 FROM silver_cms_ltc.facility_report AS cost
                 JOIN control.cms_ltc_file AS file
                   ON file.run_id = cost.run_id AND file.status = 'published'
                WHERE cost.ccn = report.ccn
                  AND cost.series_id = 'cost_report'
                  AND cost.county_status = 'resolved'
         )
        """,
        order_by="1, 3, 2",
    )
    return [
        RuleOutcome(
            "silver_cms_ltc.facility_report",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def hhs_unplaced_hospitals(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-HHS-003 — hospitals of the newest published snapshot on no county."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.hhs_hospital_capacity_snapshot WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_hhs_hospital_capacity.facility", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT facility.county_status, facility.state_code, facility.hospital_pk,
               COALESCE(facility.fips_code, '') AS fips_code
          FROM silver_hhs_hospital_capacity.facility AS facility
          JOIN control.hhs_hospital_capacity_snapshot AS snapshot
            ON snapshot.snapshot_id = facility.snapshot_id
         WHERE facility.county_status <> 'resolved'
           AND snapshot.status = 'published'
           AND snapshot.published_at = (
               SELECT MAX(published_at) FROM control.hhs_hospital_capacity_snapshot
                WHERE status = 'published'
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_hhs_hospital_capacity.facility",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_covid_set_aside_records(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-COVID-003 — records of the newest published snapshot set aside."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.cdc_covid_cases_snapshot WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_cdc_covid_cases.quarantine", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT quarantine.error_code, quarantine.capture_id::TEXT,
               quarantine.source_row_index, COALESCE(quarantine.record_count, 0)
          FROM silver_cdc_covid_cases.quarantine AS quarantine
          JOIN control.cdc_covid_cases_snapshot AS snapshot
            ON snapshot.snapshot_id = quarantine.snapshot_id
         WHERE snapshot.status = 'published'
           AND snapshot.published_at = (
               SELECT MAX(published_at) FROM control.cdc_covid_cases_snapshot
                WHERE status = 'published'
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_cdc_covid_cases.quarantine",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_ilinet_set_aside_rows(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ILINET-003 — rows of the newest published release set aside."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.cdc_ilinet_release WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_cdc_ilinet.quarantine", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT quarantine.error_code, quarantine.capture_id::TEXT,
               quarantine.source_row_index
          FROM silver_cdc_ilinet.quarantine AS quarantine
          JOIN control.cdc_ilinet_release AS release
            ON release.release_id = quarantine.release_id
         WHERE release.status = 'published'
           AND release.published_at = (
               SELECT MAX(published_at) FROM control.cdc_ilinet_release
                WHERE status = 'published'
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_cdc_ilinet.quarantine",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def vehicle_registrations_set_aside(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-VEH-003 — lines and files of the newest published release set aside."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.vehicle_registrations_release WHERE status = 'published'",
    )
    if published == 0:
        return [
            RuleOutcome("silver_vehicle_registrations.quarantine", "not_applicable")
        ]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT quarantine.error_code, quarantine.capture_id::TEXT,
               quarantine.source_row_index
          FROM silver_vehicle_registrations.quarantine AS quarantine
          JOIN control.vehicle_registrations_release AS release
            ON release.release_id = quarantine.release_id
         WHERE release.status = 'published'
           AND release.published_at = (
               SELECT MAX(published_at) FROM control.vehicle_registrations_release
                WHERE status = 'published'
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_vehicle_registrations.quarantine",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def religion_census_set_aside(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-RELIGION-003 — rows and files of the newest published release set aside."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.religion_census_release WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_religion_census.quarantine", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT quarantine.error_code, quarantine.file_key,
               quarantine.source_row_index
          FROM silver_religion_census.quarantine AS quarantine
          JOIN control.religion_census_release AS release
            ON release.release_id = quarantine.release_id
         WHERE release.status = 'published'
           AND release.published_at = (
               SELECT MAX(published_at) FROM control.religion_census_release
                WHERE status = 'published'
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_religion_census.quarantine",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bls_atus_request_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ATUS-003 — every request's newest read is published whole."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.bls_atus_request")
    if total == 0:
        return [RuleOutcome("control.bls_atus_request", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT request.*
              FROM control.bls_atus_request AS request
             WHERE NOT EXISTS (
                   SELECT 1 FROM control.bls_atus_request AS later
                    WHERE later.window_start = request.window_start
                      AND later.batch_no = request.batch_no
                      AND (later.created_at, later.run_id)
                          > (request.created_at, request.run_id)
             )
        )
        SELECT newest.window_start, newest.batch_no, newest.status, newest.run_id
          FROM newest
         WHERE newest.status IN ('captured', 'silver_ready', 'quarantined')
            OR (newest.status = 'published'
                AND newest.figure_count <> (
                    SELECT COUNT(*) FROM silver_bls_atus.fact_figure AS fact
                     WHERE fact.run_id = newest.run_id
                ))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.bls_atus_request",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bls_atus_series_titles(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-ATUS-004 — each registered series is published under its chosen title."""
    del scope
    from data_ingestion_toolbox.bls_atus.series import SERIES

    published = _count(cursor, "SELECT COUNT(*) FROM gold_bls_atus.series_definition")
    if published == 0:
        return [RuleOutcome("gold_bls_atus.series_definition", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT registered.series_id, registered.title AS chosen_title,
               definition.measure_label AS published_title
          FROM UNNEST(%s::TEXT[], %s::TEXT[]) AS registered(series_id, title)
          LEFT JOIN gold_bls_atus.series_definition AS definition
            ON definition.metric_key = registered.series_id
         WHERE definition.metric_key IS NULL
            OR definition.measure_label IS DISTINCT FROM registered.title
        """,
        params=(
            [item.series_id for item in SERIES],
            [item.title for item in SERIES],
        ),
        order_by="1",
    )
    return [
        RuleOutcome(
            "gold_bls_atus.series_definition",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ahrq_meps_ic_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-MEPS-003 — every file's newest read is published whole."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.ahrq_meps_ic_file")
    if total == 0:
        return [RuleOutcome("control.ahrq_meps_ic_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT file.*
              FROM control.ahrq_meps_ic_file AS file
             WHERE NOT EXISTS (
                   SELECT 1 FROM control.ahrq_meps_ic_file AS later
                    WHERE later.survey_year = file.survey_year
                      AND later.file_scope = file.file_scope
                      AND (later.created_at, later.run_id)
                          > (file.created_at, file.run_id)
             )
        )
        SELECT newest.survey_year, newest.file_scope, newest.status, newest.run_id
          FROM newest
         WHERE newest.status IN ('captured', 'silver_ready', 'quarantined')
            OR (newest.status = 'published'
                AND newest.figure_count <> (
                    SELECT COUNT(*) FROM silver_ahrq_meps_ic.fact_figure AS fact
                     WHERE fact.run_id = newest.run_id
                ))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.ahrq_meps_ic_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ahrq_meps_ic_share_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-MEPS-004 — the stated share is the contribution over the premium."""
    del scope
    shares = _count(
        cursor,
        "SELECT COUNT(*) FROM gold_ahrq_meps_ic.observation_latest "
        "WHERE metric_key IN ('single_employee_share', 'family_employee_share') "
        "AND value IS NOT NULL",
    )
    if shares == 0:
        return [RuleOutcome("gold_ahrq_meps_ic.observation_latest", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT figure.year, figure.geo_id, figure.coverage, figure.share,
               ROUND(100 * figure.contribution / figure.premium, 2) AS from_dollars
          FROM (
                SELECT latest.year, latest.geo_id,
                       SPLIT_PART(latest.metric_key, '_', 1) AS coverage,
                       MAX(latest.value) FILTER (WHERE latest.metric_key LIKE '%%share') AS share,
                       MAX(latest.value) FILTER (WHERE latest.metric_key LIKE '%%contribution')
                           AS contribution,
                       MAX(latest.value) FILTER (WHERE latest.metric_key LIKE '%%premium')
                           AS premium
                  FROM gold_ahrq_meps_ic.observation_latest AS latest
                 GROUP BY 1, 2, 3
          ) AS figure
         WHERE figure.premium > 0
           AND ABS(figure.share - 100 * figure.contribution / figure.premium) > 0.1
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "gold_ahrq_meps_ic.observation_latest",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def nyfed_hhdc_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-HHDC-003 — every workbook's newest read is published whole."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.nyfed_hhdc_file")
    if total == 0:
        return [RuleOutcome("control.nyfed_hhdc_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT file.*
              FROM control.nyfed_hhdc_file AS file
             WHERE NOT EXISTS (
                   SELECT 1 FROM control.nyfed_hhdc_file AS later
                    WHERE later.file_scope = file.file_scope
                      AND later.release_label = file.release_label
                      AND (later.created_at, later.run_id)
                          > (file.created_at, file.run_id)
             )
        )
        SELECT newest.file_scope, newest.release_label, newest.status, newest.run_id
          FROM newest
         WHERE newest.status IN ('captured', 'silver_ready', 'quarantined')
            OR (newest.status = 'published'
                AND newest.figure_count <> (
                    SELECT COUNT(*) FROM silver_nyfed_hhdc.fact_figure AS fact
                     WHERE fact.run_id = newest.run_id
                ))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.nyfed_hhdc_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def nyfed_hhdc_parts_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-HHDC-004 — the stated total and the stage shares agree with their parts."""
    del scope
    report = _count(
        cursor,
        "SELECT COUNT(*) FROM gold_nyfed_hhdc.observation_latest "
        "WHERE file_scope = 'report' AND value IS NOT NULL",
    )
    if report == 0:
        return [RuleOutcome("gold_nyfed_hhdc.observation_latest", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT figure.year, figure.quarter, figure.check_name, figure.stated, figure.parts
          FROM (
                SELECT latest.year, latest.quarter, 'balance_total' AS check_name,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'balance_total')
                           AS stated,
                       SUM(latest.value) FILTER (
                           WHERE latest.metric_key IN (
                               'balance_mortgage', 'balance_heloc', 'balance_auto',
                               'balance_credit_card', 'balance_student_loan', 'balance_other'
                           )
                       ) AS parts,
                       0.001 AS tolerance
                  FROM gold_nyfed_hhdc.observation_latest AS latest
                 WHERE latest.file_scope = 'report'
                 GROUP BY 1, 2
                UNION ALL
                SELECT latest.year, latest.quarter, 'balance_share' AS check_name,
                       100 AS stated,
                       SUM(latest.value) FILTER (
                           WHERE latest.metric_key IN (
                               'balance_share_current', 'balance_share_30_days_late',
                               'balance_share_60_days_late', 'balance_share_90_days_late',
                               'balance_share_120_plus_days_late',
                               'balance_share_severely_derogatory'
                           )
                       ) AS parts,
                       -- Six parts each rounded to two decimals.
                       0.03 AS tolerance
                  FROM gold_nyfed_hhdc.observation_latest AS latest
                 WHERE latest.file_scope = 'report'
                 GROUP BY 1, 2
          ) AS figure
         WHERE figure.stated IS NOT NULL AND figure.parts IS NOT NULL
           AND ABS(figure.stated - figure.parts) > figure.tolerance
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "gold_nyfed_hhdc.observation_latest",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_injury_deaths_read_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-INJURY-003 — each dataset's newest read is published whole or unchanged."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.cdc_injury_deaths_snapshot")
    if total == 0:
        return [RuleOutcome("control.cdc_injury_deaths_snapshot", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT snapshot.*
              FROM control.cdc_injury_deaths_snapshot AS snapshot
             WHERE NOT EXISTS (
                   SELECT 1 FROM control.cdc_injury_deaths_snapshot AS later
                    WHERE later.dataset_level = snapshot.dataset_level
                      AND (later.created_at, later.run_id)
                          > (snapshot.created_at, snapshot.run_id)
             )
        )
        SELECT newest.dataset_level, newest.status, newest.stored_count,
               newest.run_id
          FROM newest
         WHERE newest.status IN ('capturing', 'captured', 'silver_ready', 'quarantined')
            OR (newest.status = 'published'
                AND (newest.stored_count <> (
                        SELECT COUNT(*) FROM silver_cdc_injury_deaths.fact_figure AS fact
                         WHERE fact.run_id = newest.run_id)
                     OR newest.row_count <> (
                        SELECT COALESCE(SUM(page.row_count), 0)
                          FROM control.cdc_injury_deaths_page AS page
                         WHERE page.run_id = newest.run_id)))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.cdc_injury_deaths_snapshot",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_injury_deaths_unplaced(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-INJURY-004 — places the newest published reads name that were not placed."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.cdc_injury_deaths_snapshot WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_cdc_injury_deaths.figure_place", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT snapshot.run_id
              FROM control.cdc_injury_deaths_snapshot AS snapshot
             WHERE snapshot.status = 'published'
               AND NOT EXISTS (
                   SELECT 1 FROM control.cdc_injury_deaths_snapshot AS later
                    WHERE later.dataset_level = snapshot.dataset_level
                      AND later.status = 'published'
                      AND later.published_at > snapshot.published_at
               )
        )
        SELECT place.geo_type, place.source_geo_code, place.place_name, place.geo_id
          FROM silver_cdc_injury_deaths.figure_place AS place
          JOIN newest ON newest.run_id = place.run_id
         WHERE place.geography_status <> 'resolved'
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_cdc_injury_deaths.figure_place",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cdc_injury_deaths_parts_within_totals(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-INJURY-005 — a firearm part is never more than the total it is part of."""
    del scope
    counts = _count(
        cursor,
        "SELECT COUNT(*) FROM gold_cdc_injury_deaths.observation_latest "
        "WHERE metric_key = 'firearm_deaths' AND value IS NOT NULL",
    )
    if counts == 0:
        return [
            RuleOutcome("gold_cdc_injury_deaths.observation_latest", "not_applicable")
        ]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT figure.geo_id, figure.period_type, figure.period_start,
               figure.period_end, figure.suicide, figure.firearm_suicide,
               figure.homicide, figure.firearm_homicide, figure.firearm
          FROM (
                SELECT latest.geo_id, latest.period_type, latest.period_start,
                       latest.period_end,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'suicide_deaths') AS suicide,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'firearm_suicide_deaths') AS firearm_suicide,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'homicide_deaths') AS homicide,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'firearm_homicide_deaths') AS firearm_homicide,
                       MAX(latest.value) FILTER (WHERE latest.metric_key = 'firearm_deaths') AS firearm
                  FROM gold_cdc_injury_deaths.observation_latest AS latest
                 WHERE latest.unit = 'deaths'
                 GROUP BY 1, 2, 3, 4
          ) AS figure
         WHERE figure.firearm_suicide > figure.suicide
            OR figure.firearm_homicide > figure.homicide
            OR figure.firearm_suicide + figure.firearm_homicide > figure.firearm
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "gold_cdc_injury_deaths.observation_latest",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cms_marketplace_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-MARKET-003 — every file's newest read is published whole."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.cms_marketplace_file")
    if total == 0:
        return [RuleOutcome("control.cms_marketplace_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH newest AS (
            SELECT file.*
              FROM control.cms_marketplace_file AS file
             WHERE NOT EXISTS (
                   SELECT 1 FROM control.cms_marketplace_file AS later
                    WHERE later.plan_year = file.plan_year
                      AND later.file_scope = file.file_scope
                      AND (later.created_at, later.run_id)
                          > (file.created_at, file.run_id)
             )
        )
        SELECT newest.plan_year, newest.file_scope, newest.status, newest.run_id
          FROM newest
          LEFT JOIN LATERAL (
                SELECT COUNT(*) AS figures,
                       COUNT(DISTINCT fact.metric_key) AS metrics
                  FROM silver_cms_marketplace.fact_figure AS fact
                 WHERE fact.run_id = newest.run_id
          ) AS stored ON newest.status IN ('silver_ready', 'published')
         WHERE newest.status IN ('captured', 'silver_ready', 'quarantined')
            OR (newest.status = 'published'
                AND (stored.figures <> stored.metrics
                         * (newest.county_count - newest.unplaced_county_count)
                     OR newest.stated_row_count <> newest.captured_row_count))
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "control.cms_marketplace_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def cms_marketplace_unplaced_counties(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-MARKET-004 — places a newest published file names that were not placed."""
    del scope
    published = _count(
        cursor,
        "SELECT COUNT(*) FROM control.cms_marketplace_file WHERE status = 'published'",
    )
    if published == 0:
        return [RuleOutcome("silver_cms_marketplace.county_listing", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT listing.plan_year, listing.state_code, listing.source_county,
               listing.county_name, listing.geography_status
          FROM silver_cms_marketplace.county_listing AS listing
          JOIN gold_cms_marketplace.file_latest AS file ON file.run_id = listing.run_id
         WHERE listing.geography_status <> 'resolved'
        UNION ALL
        SELECT place.plan_year, place.geo_type, place.source_code,
               place.place_name, place.geography_status
          FROM silver_cms_marketplace.enrollment_place AS place
          JOIN gold_cms_marketplace.file_latest AS file ON file.run_id = place.run_id
         WHERE place.geography_status <> 'resolved'
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_cms_marketplace.county_listing",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def decennial_part_sums(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-DECENNIAL-003 — each count's parts add to it as published, per area."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.census_decennial_slice WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("silver_census_decennial.fact_count", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        WITH latest AS MATERIALIZED ({_DECENNIAL_LATEST})
        SELECT parent.geo_id, parent.variable_id, parent.value, SUM(child.value) AS parts
          FROM latest AS parent
          JOIN silver_census_decennial.dim_variable AS variable
            ON variable.dataset_id = parent.dataset_id
           AND variable.parent_variable = parent.variable_id
          JOIN latest AS child
            ON child.dataset_id = parent.dataset_id
           AND child.geo_id = parent.geo_id
           AND child.variable_id = variable.variable_id
         GROUP BY parent.geo_id, parent.variable_id, parent.value
        HAVING parent.value <> SUM(child.value)
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_census_decennial.fact_count",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def decennial_tract_county_sums(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-DECENNIAL-004 — a county's tracts add to the county's own count."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.census_decennial_slice "
        "WHERE status = 'published' AND geo_level = 'tract'",
    )
    if total == 0:
        return [RuleOutcome("silver_census_decennial.fact_count", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        f"""
        WITH latest AS MATERIALIZED ({_DECENNIAL_LATEST}),
        tracts AS (
            SELECT dataset_id, variable_id,
                   split_part(geo_id, '|', 1) || '|' || split_part(geo_id, '|', 2) AS county_geo_id,
                   SUM(value) AS tract_sum
              FROM latest
             WHERE geo_type = 'tract'
             GROUP BY 1, 2, 3
        )
        SELECT county.geo_id, county.variable_id, county.value, tracts.tract_sum
          FROM latest AS county
          JOIN tracts
            ON tracts.dataset_id = county.dataset_id
           AND tracts.variable_id = county.variable_id
           AND tracts.county_geo_id = county.geo_id
         WHERE county.geo_type = 'county'
           AND county.value <> tracts.tract_sum
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_census_decennial.fact_count",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def usaspending_request_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-USASPENDING-002 — no request left unreplayed; no stored row names an unpublished request."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.usaspending_request")
    if total == 0:
        return [RuleOutcome("control.usaspending_request", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT request.run_id, request.fiscal_year, request.geo_layer,
               request.cut_kind, request.cut_key, request.status
          FROM control.usaspending_request AS request
         WHERE request.status IN ('captured', 'silver_ready')
        """,
        order_by="1, 2, 3, 4, 5",
    )
    # Checked per run through the run index rather than scanning every row.
    orphans, orphans_total = _offenders(
        cursor,
        """
        SELECT amount_row.run_id, amount_row.fiscal_year, amount_row.geo_layer,
               amount_row.cut_kind, amount_row.cut_key, COUNT(*)
          FROM silver_usaspending.geography_amount AS amount_row
         WHERE NOT EXISTS (
                SELECT 1 FROM control.usaspending_request AS request
                 WHERE request.run_id = amount_row.run_id
                   AND request.fiscal_year = amount_row.fiscal_year
                   AND request.geo_layer = amount_row.geo_layer
                   AND request.cut_kind = amount_row.cut_kind
                   AND request.cut_key = amount_row.cut_key
                   AND request.status = 'published'
               )
         GROUP BY 1, 2, 3, 4, 5
        """,
        order_by="1, 2, 3, 4, 5",
    )
    return [
        RuleOutcome(
            "control.usaspending_request",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "silver_usaspending.geography_amount",
            "fail" if orphans else "pass",
            observed_count=orphans_total,
            expected_count=0,
            evidence=orphans[:EVIDENCE_LIMIT],
        ),
    ]


def usaspending_group_total(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-USASPENDING-004 — award type groups add to the all-awards total within 0.1%."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM silver_usaspending.geography_amount "
        "WHERE geo_layer = 'state' AND cut_kind = 'all'",
    )
    if total == 0:
        return [RuleOutcome("silver_usaspending.geography_amount", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT whole.fiscal_year, whole.amount, parts.amount
          FROM (
                SELECT fiscal_year, SUM(amount) AS amount
                  FROM silver_usaspending.geography_amount
                 WHERE geo_layer = 'state' AND cut_kind = 'all' AND value_status = 'valid'
                 GROUP BY fiscal_year
               ) AS whole
          JOIN (
                SELECT fiscal_year, SUM(amount) AS amount
                  FROM silver_usaspending.geography_amount
                 WHERE geo_layer = 'state' AND cut_kind = 'award_type'
                   AND value_status = 'valid'
                 GROUP BY fiscal_year
               ) AS parts ON parts.fiscal_year = whole.fiscal_year
         WHERE whole.amount <> 0
           AND ABS(whole.amount - parts.amount) > 0.001 * ABS(whole.amount)
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "silver_usaspending.geography_amount",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def climdiv_value_range(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-CLIMDIV-004 — no negative accumulation; temperatures within -50 to 140 F.

    Checks the rows of each element's newest published run, which are the
    only rows that run changed.
    """
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.noaa_climdiv_file WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("silver_noaa_climdiv.county_month", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT value_row.ncei_state_code, value_row.county_fips, value_row.measure,
               value_row.year, value_row.month, value_row.value_source
          FROM silver_noaa_climdiv.county_month AS value_row
         -- Only the rows each element's newest published run wrote: an older
         -- run's rows were checked while it was the newest, and a full scan
         -- of about 30 million rows every day would repeat that work.
         WHERE value_row.run_id IN (
                SELECT file.run_id
                  FROM control.noaa_climdiv_file AS file
                 WHERE file.status = 'published'
                   AND NOT EXISTS (
                        SELECT 1 FROM control.noaa_climdiv_file AS newer
                         WHERE newer.file_element = file.file_element
                           AND newer.status = 'published'
                           AND newer.published_at > file.published_at
                       )
               )
           AND value_row.value_status = 'valid'
           AND ((value_row.value < 0 AND value_row.measure IN (
                    'monthly_precipitation_total', 'monthly_heating_degree_days',
                    'monthly_cooling_degree_days'))
                OR (value_row.measure IN (
                    'monthly_average_temperature', 'monthly_maximum_temperature',
                    'monthly_minimum_temperature')
                    AND value_row.value NOT BETWEEN -50 AND 140))
        """,
        order_by="1, 2, 3, 4, 5",
    )
    return [
        RuleOutcome(
            "silver_noaa_climdiv.county_month",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def storm_events_file_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-STORM-002 — no file left unreplayed; each year's current events match its newest file."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.noaa_storm_events_file")
    if total == 0:
        return [RuleOutcome("control.noaa_storm_events_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.file_name, file.status
          FROM control.noaa_storm_events_file AS file
         WHERE file.status IN ('captured', 'silver_ready')
        """,
        order_by="1, 2",
    )
    # The newest published file of each year read every row it holds: each
    # is a current event of the year or a quarantined row.
    mismatched, mismatched_total = _offenders(
        cursor,
        """
        SELECT release.year, release.file_name, release.row_count,
               release.quarantined_count, counted.events
          FROM gold_noaa_storm_events.year_release AS release
          CROSS JOIN LATERAL (
                SELECT COUNT(*) AS events
                  FROM silver_noaa_storm_events.event AS event
                 WHERE event.year = release.year AND event.event_status = 'current'
               ) AS counted
         WHERE counted.events + release.quarantined_count <> release.row_count
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.noaa_storm_events_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "silver_noaa_storm_events.event",
            "fail" if mismatched else "pass",
            observed_count=mismatched_total,
            expected_count=0,
            evidence=mismatched[:EVIDENCE_LIMIT],
        ),
    ]


def storm_events_era_types(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-STORM-004 — no current event before 1996 has a type outside its recording era."""
    del scope
    total = _count(
        cursor,
        "SELECT COUNT(*) FROM control.noaa_storm_events_file WHERE status = 'published'",
    )
    if total == 0:
        return [RuleOutcome("silver_noaa_storm_events.event", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT event.year, event.event_type, event.event_id
          FROM silver_noaa_storm_events.event AS event
          JOIN gold_noaa_storm_events.recording_era AS era
            ON event.year BETWEEN era.first_year AND era.last_year
         WHERE event.year < 1996
           AND event.event_status = 'current'
           AND NOT (event.event_type = ANY (era.event_types))
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_noaa_storm_events.event",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bdc_read_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-FCC-002 — no vintage left unreplayed; every replayed one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.fcc_bdc_read")
    if total == 0:
        return [RuleOutcome("control.fcc_bdc_read", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT read.run_id, read.as_of_date, read.status, read.kept_row_count
          FROM control.fcc_bdc_read AS read
         WHERE read.status = 'captured'
            OR (read.status IN ('silver_ready', 'published')
                AND read.kept_row_count > 0
                AND NOT EXISTS (
                    SELECT 1 FROM silver_fcc_bdc.availability_row AS availability
                     WHERE availability.run_id = read.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.fcc_bdc_read",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def bdc_tier_order_and_geography(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FCC-004 — shares never rise with speed; state and county rows resolve."""
    del scope
    total = _count(
        cursor, "SELECT COUNT(*) FROM control.fcc_bdc_read WHERE status = 'published'"
    )
    if total == 0:
        return [RuleOutcome("silver_fcc_bdc.availability_row", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT availability.run_id, availability.geo_id, availability.technology,
               availability.geography_status
          FROM silver_fcc_bdc.availability_row AS availability
          JOIN control.fcc_bdc_read AS read USING (run_id)
         WHERE read.status = 'published'
           AND ((availability.value_status = 'valid'
                 AND NOT (availability.speed_02_02 >= availability.speed_10_1
                          AND availability.speed_10_1 >= availability.speed_25_3
                          AND availability.speed_25_3 >= availability.speed_100_20
                          AND availability.speed_100_20 >= availability.speed_250_25
                          AND availability.speed_250_25 >= availability.speed_1000_100))
                OR (availability.geography_type IN ('state', 'county')
                    AND availability.geography_status <> 'resolved'))
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_fcc_bdc.availability_row",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def fema_run_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-FEMA-002 — no read left unreplayed; every readable NRI read reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.fema_nri_run")
    if total == 0:
        return [RuleOutcome("control.fema_nri_run", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT run.run_id, run.stream, run.status, run.record_count
          FROM control.fema_nri_run AS run
         WHERE run.status IN ('capturing', 'captured')
            OR (run.stream = 'nri' AND run.status IN ('silver_ready', 'published')
                AND run.record_count > (
                    SELECT COUNT(*) FROM silver_fema_nri.quarantine AS quarantine
                     WHERE quarantine.run_id = run.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_fema_nri.nri_fact AS fact
                     WHERE fact.run_id = run.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.fema_nri_run",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def fema_value_and_geography(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FEMA-004 — no negative loss or frequency; published counties resolve."""
    del scope
    total = _count(
        cursor, "SELECT COUNT(*) FROM control.fema_nri_run WHERE status = 'published'"
    )
    if total == 0:
        return [RuleOutcome("silver_fema_nri.nri_fact", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.run_id, fact.geo_id, fact.field AS item, fact.geography_status
          FROM silver_fema_nri.nri_fact AS fact
          JOIN control.fema_nri_run AS run USING (run_id)
         WHERE run.status = 'published'
           AND (fact.value < 0 OR fact.geography_status <> 'resolved')
        UNION ALL
        SELECT revision.run_id, revision.geo_id, revision.declaration_string, revision.geography_status
          FROM silver_fema_nri.declaration_revision AS revision
          JOIN control.fema_nri_run AS run USING (run_id)
         WHERE run.status = 'published' AND revision.geography_status = 'unmapped'
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_fema_nri.nri_fact",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_run_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-002 — no read left unreplayed; every readable read reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.elections_run")
    if total == 0:
        return [RuleOutcome("control.elections_run", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT run.run_id, run.stream, run.status, run.record_count
          FROM control.elections_run AS run
         WHERE run.status IN ('capturing', 'captured')
            OR (run.status IN ('silver_ready', 'published')
                AND run.record_count > (
                    SELECT COUNT(*) FROM silver_elections.quarantine AS quarantine
                     WHERE quarantine.run_id = run.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_elections.seat_term AS term
                     WHERE term.run_id = run.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_elections.candidate_result AS result
                     WHERE result.run_id = run.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_elections.district_county_share AS share
                     WHERE share.run_id = run.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.elections_run",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_seat_overlap(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-ELEC-003 — no two current seat-term spans hold one seat on one day."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_elections.seat_term")
    if total == 0:
        return [RuleOutcome("gold_elections.seat_term", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT earlier.seat_label, earlier.holder_name AS earlier_holder,
               later.holder_name AS later_holder, later.start_date
          FROM gold_elections.seat_term AS earlier
          JOIN gold_elections.seat_term AS later
            ON later.office = earlier.office
           AND later.state_code = earlier.state_code
           AND later.senate_class IS NOT DISTINCT FROM earlier.senate_class
           AND later.district IS NOT DISTINCT FROM earlier.district
           AND later.term_key <> earlier.term_key
           AND later.start_date >= earlier.start_date
           AND later.start_date < COALESCE(earlier.end_date, DATE '9999-12-31')
           AND NOT (later.start_date = earlier.start_date AND later.term_key < earlier.term_key)
        """,
        order_by="1, 4",
    )
    return [
        RuleOutcome(
            "gold_elections.seat_term",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_totals_and_geography(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-004 — county presidential and Senate sums agree with the state's; places resolve."""
    del scope
    total = _count(
        cursor, "SELECT COUNT(*) FROM control.elections_run WHERE status = 'published'"
    )
    if total == 0:
        return [RuleOutcome("gold_elections.contest_result", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH county_sum AS (
            SELECT office, state_code, election_year, special, SUM(total_votes) AS votes
              FROM gold_elections.contest_result
             WHERE office IN ('president', 'us_senate') AND geo_level = 'county' AND stage = 'GEN'
             GROUP BY office, state_code, election_year, special
        )
        SELECT state.state_code AS item, state.election_year::TEXT AS year,
               state.office || CASE WHEN state.special THEN ' special' ELSE '' END
               || ': county sum ' || county_sum.votes || ' against state ' || state.total_votes
                   AS detail
          FROM gold_elections.contest_result AS state
          JOIN county_sum USING (office, state_code, election_year, special)
         WHERE state.office IN ('president', 'us_senate') AND state.geo_level = 'state'
           AND state.stage = 'GEN'
           AND ABS(county_sum.votes - state.total_votes) > 0.005 * state.total_votes
        UNION ALL
        SELECT COALESCE(result.county_fips, result.state_code), result.election_year::TEXT,
               'unmapped ' || result.geo_level
          FROM silver_elections.candidate_result AS result
          JOIN gold_elections.current_read AS read ON read.run_id = result.run_id
         WHERE result.geography_status = 'unmapped'
         GROUP BY 1, 2, 3
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "gold_elections.contest_result",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_county_history_agreement(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-007 — Algara & Amlani's county presidential margins agree with MEDSL's.

    The two providers overlap for 2000 to 2020. Only MEDSL's years are served;
    the overlap is what says Algara & Amlani's 1992 and 1996 counties can be
    trusted beside them.
    """
    del scope
    history = _count(
        cursor,
        """
        SELECT COUNT(*) FROM gold_elections.current_read
         WHERE stream IN ('county_president', 'county_president_history')
        """,
    )
    if history < 2:
        return [RuleOutcome("silver_elections.candidate_result", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH history AS (
            SELECT result.county_fips, result.election_year,
                   SUM(result.candidate_votes) FILTER (WHERE result.party_code = 'REP') AS rep,
                   SUM(result.candidate_votes) FILTER (WHERE result.party_code = 'DEM') AS dem
              FROM silver_elections.candidate_result AS result
              JOIN gold_elections.current_read AS read ON read.run_id = result.run_id
             WHERE read.stream = 'county_president_history'
               AND result.election_year BETWEEN 2000 AND 2020
             GROUP BY result.county_fips, result.election_year
        ),
        medsl AS (
            SELECT county_fips, election_year, republican_votes AS rep, democratic_votes AS dem
              FROM gold_elections.contest_result
             WHERE office = 'president' AND geo_level = 'county' AND stage = 'GEN'
               AND stream = 'county_president' AND election_year BETWEEN 2000 AND 2020
        )
        SELECT history.county_fips AS item, history.election_year::TEXT AS year,
               'margin ' || ROUND(100.0 * (history.rep - history.dem) / NULLIF(history.rep + history.dem, 0), 2)
               || ' against MEDSL ' || ROUND(100.0 * (medsl.rep - medsl.dem) / NULLIF(medsl.rep + medsl.dem, 0), 2)
                   AS detail
          FROM history
          JOIN medsl USING (county_fips, election_year)
         WHERE ABS(100.0 * (history.rep - history.dem) / NULLIF(history.rep + history.dem, 0)
                   - 100.0 * (medsl.rep - medsl.dem) / NULLIF(medsl.rep + medsl.dem, 0)) > 0.5
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "silver_elections.candidate_result",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_house_district_coverage(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-008 — every House district served from 2006 has county pieces, and each piece a result.

    A district result with no county piece means the plan registered for
    that year is not the one the election was held under; a county piece
    with no district result means the district had no general election
    returns in MEDSL's file that year (an unopposed seat some states leave
    off the ballot). Both are reported, never filled in.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_elections.district_county_share")
    if total == 0:
        return [RuleOutcome("gold_elections.county_house_district", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH served AS (
            SELECT plan_year.election_year, plan_year.plan_key, plan_year.excluded_states
              FROM gold_elections.house_plan_year AS plan_year
             WHERE EXISTS (
                 SELECT 1 FROM gold_elections.district_county_share AS share
                  WHERE share.plan_key = plan_year.plan_key
             )
        ),
        district_piece AS (
            SELECT DISTINCT plan_key, state_code, district
              FROM gold_elections.district_county_share
        )
        SELECT contest.state_code || '-' || contest.district AS item,
               contest.election_year::TEXT AS year,
               'House result with no county piece in plan ' || served.plan_key AS detail
          FROM gold_elections.contest_result AS contest
          JOIN served ON served.election_year = contest.election_year
         WHERE contest.office = 'us_house' AND contest.geo_level = 'district'
           AND contest.stage = 'GEN' AND NOT contest.special
           AND NOT (contest.state_code = ANY (served.excluded_states))
           AND contest.state_code IN (SELECT state_code FROM district_piece)
           AND NOT EXISTS (
               SELECT 1 FROM district_piece AS piece
                WHERE piece.plan_key = served.plan_key AND piece.state_code = contest.state_code
                  AND piece.district = contest.district
           )
        UNION ALL
        SELECT DISTINCT county.state_code || '-' || county.district, county.election_year::TEXT,
               'county pieces with no House result'
          FROM gold_elections.county_house_district AS county
         WHERE county.missing_reason = 'no_district_result'
           AND EXISTS (
               SELECT 1 FROM gold_elections.contest_result AS any_house
                WHERE any_house.office = 'us_house' AND any_house.geo_level = 'district'
                  AND any_house.election_year = county.election_year
           )
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "gold_elections.county_house_district",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_precinct_states_held_back(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-009 — names each state whose precinct-summed county Senate rows miss the state's count.

    The rows are served as MEDSL published them; a state is named when its
    county sums miss the statewide file's count of either major party by more
    than 1% (or 100 votes), or when the statewide file has no row for that
    contest yet.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_elections.precinct_county_check")
    if total == 0:
        return [RuleOutcome("gold_elections.precinct_county_check", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT checked.state_code || CASE WHEN checked.special THEN ' special' ELSE '' END AS item,
               checked.election_year::TEXT AS year,
               CASE WHEN checked.state_republican_votes IS NULL
                    THEN 'no statewide count to check against'
                    ELSE 'county sums R ' || checked.county_republican_votes
                         || ' / D ' || checked.county_democratic_votes
                         || ' against the state''s R ' || checked.state_republican_votes
                         || ' / D ' || COALESCE(checked.state_democratic_votes, 0)
               END AS detail
          FROM gold_elections.precinct_county_check AS checked
         WHERE NOT checked.agrees
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "gold_elections.precinct_county_check",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_lean_group_arithmetic(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-005 — lean groups are net of the nation, banded by the start vote, and add up."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_elections.lean_place_change")
    if total == 0:
        return [RuleOutcome("gold_elections.lean_place_change", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT place.geo_id AS item,
               place.measure || ' ' || place.window_start_year || '-' || place.window_end_year AS window,
               'net ' || place.net_change || ', band ' || place.lean_band
                   || ' for margin ' || place.lean_margin AS detail
          FROM gold_elections.lean_place_change AS place
         WHERE ABS(place.net_change - (place.place_change - place.nation_change)) > 0.0002
            OR place.lean_margin = 0
            OR place.lean_band <> CASE WHEN place.lean_margin >= 20 THEN 'R20_plus'
                                       WHEN place.lean_margin > 0 THEN 'R0_20'
                                       WHEN place.lean_margin > -20 THEN 'D0_20'
                                       ELSE 'D20_plus' END
        UNION ALL
        SELECT COALESCE(grouped.lean_band, counted.lean_band),
               COALESCE(grouped.measure, counted.measure) || ' '
                   || COALESCE(grouped.window_start_year, counted.window_start_year) || '-'
                   || COALESCE(grouped.window_end_year, counted.window_end_year),
               'all-county group counts ' || COALESCE(grouped.place_count, 0)
                   || ' of ' || COALESCE(counted.places, 0)
          FROM (
              SELECT window_start_year, window_end_year, measure, lean_band, place_count
                FROM gold_elections.lean_group_change
               WHERE peer_type = 'all'
          ) AS grouped
          FULL JOIN (
              SELECT window_start_year, window_end_year, measure, lean_band, COUNT(*) AS places
                FROM gold_elections.lean_place_change
               GROUP BY window_start_year, window_end_year, measure, lean_band
          ) AS counted
            USING (window_start_year, window_end_year, measure, lean_band)
         WHERE grouped.place_count IS DISTINCT FROM counted.places
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "gold_elections.lean_place_change",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def elections_governor_fiscal_arithmetic(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ELEC-006 — governor fiscal change is net of the nation, tenures do not overlap, mixes add up."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_elections.governor_tenure")
    if total == 0:
        return [RuleOutcome("gold_elections.governor_term_fiscal", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fiscal.tenure_key AS item,
               fiscal.measure AS window,
               'net ' || COALESCE(fiscal.net_change::TEXT, 'null') || ' from place '
                   || COALESCE(fiscal.place_change::TEXT, 'null') || ' and nation '
                   || COALESCE(fiscal.nation_change::TEXT, 'null') AS detail
          FROM gold_elections.governor_term_fiscal AS fiscal
         WHERE (fiscal.net_change IS NOT NULL
                AND ABS(fiscal.net_change - (fiscal.place_change - fiscal.nation_change)) > 0.002)
            OR (fiscal.net_change IS NULL) = (fiscal.unavailable_reason IS NULL)
        UNION ALL
        SELECT later.tenure_key, 'state ' || later.state_fips,
               'starts ' || later.start_date || ' before ' || earlier.tenure_key || ' ends '
                   || earlier.end_date
          FROM gold_elections.governor_tenure AS later
          JOIN gold_elections.governor_tenure AS earlier
            ON earlier.state_fips = later.state_fips
           AND earlier.start_date < later.start_date
           AND earlier.tenure_key <> later.tenure_key
           AND COALESCE(earlier.end_date, 'infinity'::DATE) > later.start_date
        UNION ALL
        SELECT mix.tenure_key, 'tax mix ' || mix.fiscal_year,
               'shares add to ' || SUM(mix.share_of_taxes_pct)
          FROM gold_elections.governor_term_tax_mix AS mix
         GROUP BY mix.tenure_key, mix.fiscal_year
        HAVING ABS(SUM(mix.share_of_taxes_pct) - 100) > 0.5
        """,
        order_by="2, 1",
    )
    return [
        RuleOutcome(
            "gold_elections.governor_term_fiscal",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def govfin_slice_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-GOVFIN-003 — no slice left unreplayed; every readable run reached the fact."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.census_govfin_slice")
    if total == 0:
        return [RuleOutcome("control.census_govfin_slice", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT slice.run_id, slice.dataset_id, slice.period, slice.slice_key, slice.status
          FROM control.census_govfin_slice AS slice
         WHERE slice.status = 'captured'
            OR (slice.status IN ('silver_ready', 'published')
                AND slice.captured_row_count > slice.quarantined_row_count
                AND NOT EXISTS (
                    SELECT 1 FROM silver_census_govfin.fact_observation AS fact
                     WHERE fact.run_id = slice.run_id
                ))
        """,
        order_by="2, 3, 4",
    )
    return [
        RuleOutcome(
            "control.census_govfin_slice",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def govfin_unit_totals(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-GOVFIN-004 — unit records sum to Census's state totals within 1 percent."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_census_govfin.state_type_total AS census
         WHERE EXISTS (
             SELECT 1 FROM control.census_govfin_slice AS slice
              WHERE slice.run_id = census.run_id AND slice.status = 'published'
         )
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_census_govfin.unit_amount", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        WITH published AS (
            SELECT DISTINCT run_id FROM control.census_govfin_slice
             WHERE dataset_id = 'cog_units' AND status = 'published'
        ), units AS (
            SELECT amount.run_id, amount.fips_state,
                   CASE WHEN amount.type_code = '0' THEN '2' ELSE '3' END AS level_code,
                   amount.item_code, SUM(amount.amount) AS amount
              FROM silver_census_govfin.unit_amount AS amount
              JOIN published USING (run_id)
             WHERE amount.item_code IN (SELECT item_code FROM silver_census_govfin.measure_item)
             GROUP BY 1, 2, 3, 4
        ), census AS (
            SELECT total.run_id, total.census_year, total.fips_state, total.level_code,
                   total.item_code, total.amount
              FROM silver_census_govfin.state_type_total AS total
              JOIN published USING (run_id)
             WHERE total.level_code IN ('2', '3') AND total.fips_state <> '00'
               AND total.amount IS NOT NULL
               AND total.item_code IN (SELECT item_code FROM silver_census_govfin.measure_item)
        )
        SELECT census.census_year::TEXT AS year,
               census.fips_state || ' level ' || census.level_code || ' ' || census.item_code
                   AS item,
               'units ' || COALESCE(units.amount, 0) || ' against Census ' || census.amount
                   AS detail
          FROM census
          LEFT JOIN units USING (run_id, fips_state, level_code, item_code)
         WHERE ABS(COALESCE(units.amount, 0) - census.amount) > 0.01 * ABS(census.amount)
        """,
        order_by="1, 2",
    )
    return [
        RuleOutcome(
            "silver_census_govfin.unit_amount",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def hpi_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-HPI-002 — no workbook left unreplayed; every readable one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.fhfa_hpi_file")
    if total == 0:
        return [RuleOutcome("control.fhfa_hpi_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.kind, file.status, file.row_count
          FROM control.fhfa_hpi_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.row_count > (
                    SELECT COUNT(*) FROM silver_fhfa_hpi.observation_quarantine AS quarantine
                     WHERE quarantine.run_id = file.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_fhfa_hpi.fact_observation AS fact
                     WHERE fact.run_id = file.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.fhfa_hpi_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def hpi_index_plausibility(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-HPI-004 — positive indexes, 100 in the base year, every county resolved."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_fhfa_hpi.fact_observation AS fact
        JOIN control.fhfa_hpi_file AS file USING (run_id)
        WHERE file.status = 'published'
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_fhfa_hpi.fact_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.run_id, fact.geo_id, fact.year, fact.measure, fact.value, fact.geography_status
          FROM silver_fhfa_hpi.fact_observation AS fact
          JOIN control.fhfa_hpi_file AS file USING (run_id)
         WHERE file.status = 'published'
           AND (
                (fact.measure <> 'annual_change_pct' AND fact.value <= 0)
                OR (fact.measure = 'hpi_base_2000' AND fact.year = 2000 AND fact.value <> 100)
                OR fact.geography_status <> 'resolved'
           )
        """,
        order_by="1, 2, 3, 4",
    )
    return [
        RuleOutcome(
            "silver_fhfa_hpi.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def hud_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-HUD-002 — no edition left unreplayed; every readable one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.hud_fmr_il_file")
    if total == 0:
        return [RuleOutcome("control.hud_fmr_il_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.dataset, file.fiscal_year, file.edition, file.status
          FROM control.hud_fmr_il_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.row_count > (
                    SELECT COUNT(*) FROM silver_hud_fmr_il.observation_quarantine AS quarantine
                     WHERE quarantine.run_id = file.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_hud_fmr_il.fact_observation AS fact
                     WHERE fact.run_id = file.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.hud_fmr_il_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def hud_value_plausibility(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-HUD-004 — rents rise with bedrooms, limits are ordered, counties resolved."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_hud_fmr_il.fact_observation AS fact
        JOIN control.hud_fmr_il_file AS file USING (run_id)
        WHERE file.status = 'published'
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_hud_fmr_il.fact_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.run_id, fact.geo_id, fact.fiscal_year, fact.measure, fact.value,
               fact.geography_status
          FROM silver_hud_fmr_il.fact_observation AS fact
          JOIN control.hud_fmr_il_file AS file USING (run_id)
         WHERE file.status = 'published'
           AND (
                (fact.geo_type = 'county' AND fact.geography_status <> 'resolved')
                OR EXISTS (
                    SELECT 1 FROM silver_hud_fmr_il.fact_observation AS larger
                     WHERE larger.run_id = fact.run_id AND larger.geo_id = fact.geo_id
                       AND (
                            -- The cast sits inside CASE: PostgreSQL does not
                            -- promise to test the pattern first, and it cast
                            -- 'median_family_income' ('a') and aborted the run.
                            larger.measure = CASE
                                WHEN fact.measure ~ '^fmr_[0-3]br$'
                                THEN 'fmr_' || (SUBSTRING(fact.measure, 5, 1)::INT + 1)::TEXT || 'br'
                            END
                            OR (fact.measure = 'income_limit_30_4p' AND larger.measure = 'income_limit_50_4p')
                            OR (fact.measure = 'income_limit_50_4p' AND larger.measure = 'income_limit_80_4p')
                       )
                       AND larger.value < fact.value
                )
           )
        """,
        order_by="1, 2, 3, 4",
    )
    return [
        RuleOutcome(
            "silver_hud_fmr_il.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ccd_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-NCES-002 — no file left unreplayed; every file with kept rows reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.nces_ccd_file")
    if total == 0:
        return [RuleOutcome("control.nces_ccd_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.file_stem, file.status, file.kept_row_count
          FROM control.nces_ccd_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.kept_row_count > 0
                AND NOT EXISTS (SELECT 1 FROM silver_nces_ccd.school_location AS location
                                 WHERE location.run_id = file.run_id)
                AND NOT EXISTS (SELECT 1 FROM silver_nces_ccd.school_directory AS directory
                                 WHERE directory.run_id = file.run_id)
                AND NOT EXISTS (SELECT 1 FROM silver_nces_ccd.school_count AS count
                                 WHERE count.run_id = file.run_id))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.nces_ccd_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ccd_placement_and_plausibility(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-NCES-004 — every valued school placed in a held county; FRPL within membership."""
    del scope
    total = _count(
        cursor, "SELECT COUNT(*) FROM control.nces_ccd_file WHERE status = 'published'"
    )
    if total == 0:
        return [RuleOutcome("gold_nces_ccd.school_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT school.school_year, school.ncessch, 'unplaced' AS finding
          FROM gold_nces_ccd.school_observation AS school
         WHERE school.value_status = 'valid'
           AND (school.county_status IS NULL OR school.county_status <> 'resolved')
         GROUP BY school.school_year, school.ncessch
        UNION ALL
        SELECT lunch.school_year, lunch.ncessch, 'frpl_above_membership'
          FROM gold_nces_ccd.school_observation AS lunch
          JOIN gold_nces_ccd.school_observation AS membership
            ON membership.school_year = lunch.school_year
           AND membership.ncessch = lunch.ncessch
           AND membership.measure = 'student_membership'
         WHERE lunch.measure = 'frpl_eligible'
           AND lunch.value > membership.value
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "gold_nces_ccd.school_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ers_file_reconciliation(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-ERS-002 — no file left unreplayed; every readable one reached silver."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM control.usda_ers_file")
    if total == 0:
        return [RuleOutcome("control.usda_ers_file", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT file.run_id, file.product, file.edition, file.status
          FROM control.usda_ers_file AS file
         WHERE file.status = 'captured'
            OR (file.status IN ('silver_ready', 'published')
                AND file.in_scope_row_count > (
                    SELECT COUNT(*) FROM silver_usda_ers.observation_quarantine AS quarantine
                     WHERE quarantine.run_id = file.run_id
                )
                AND NOT EXISTS (
                    SELECT 1 FROM silver_usda_ers.fact_observation AS fact
                     WHERE fact.run_id = file.run_id
                ))
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "control.usda_ers_file",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def ers_county_coverage(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-ERS-004 — published county rows resolve; RUCC codes carry their label."""
    del scope
    total = _count(
        cursor,
        """
        SELECT COUNT(*) FROM silver_usda_ers.fact_observation AS fact
        JOIN control.usda_ers_file AS file USING (run_id)
        WHERE file.status = 'published'
        """,
    )
    if total == 0:
        return [RuleOutcome("silver_usda_ers.fact_observation", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT fact.run_id, fact.geo_id, fact.attribute, fact.geography_status, fact.code_label
          FROM silver_usda_ers.fact_observation AS fact
          JOIN control.usda_ers_file AS file USING (run_id)
         WHERE file.status = 'published'
           AND (
                fact.geography_status <> 'resolved'
                OR (fact.attribute = 'RUCC_2023' AND fact.value_status = 'valid'
                    AND COALESCE(fact.code_label, '') = '')
           )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_usda_ers.fact_observation",
            "warn" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def nass_suppression_vocabulary(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-NASS-003 — every Quick Stats symbol maps to its own value status."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_nass.fact_crop_observation")
    if total == 0:
        return [RuleOutcome("silver_nass.fact_crop_observation", "not_applicable")]
    symbols = sorted(SYMBOL_STATUS)
    statuses = [SYMBOL_STATUS[symbol] for symbol in symbols]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT product_id, release_watermark, source_record_id,
               value_source, value_status
          FROM silver_nass.fact_crop_observation
          JOIN UNNEST(%s::TEXT[], %s::TEXT[]) AS mapping(symbol, status)
            ON BTRIM(value_source) = mapping.symbol
         WHERE value_status <> mapping.status
        """,
        order_by="1, 2, 3",
        params=(symbols, statuses),
    )
    return [
        RuleOutcome(
            "silver_nass.fact_crop_observation",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def reference_resolution_accounting(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-REF-003 — every resolution row carries a coherent verdict."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_ref.geography_resolution")
    if total == 0:
        return [RuleOutcome("silver_ref.geography_resolution", "not_applicable")]
    offenders, offenders_total = _offenders(
        cursor,
        """
        SELECT provider_source, provider_dataset, source_code, status
          FROM silver_ref.geography_resolution
         WHERE (status = 'resolved' AND geo_sk IS NULL)
            OR (status <> 'resolved' AND geo_sk IS NOT NULL)
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "silver_ref.geography_resolution",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: The character `gold_cdc.metric_publisher` joins a measure's three ids with
#: to make `source_object_key`. A component containing it makes the key
#: ambiguous: `a:b` + `c` and `a` + `b:c` compose to the same string, and
#: nothing downstream can take it apart again.
_CDC_KEY_DELIMITER = ":"


def cdc_publisher_export_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-CDC-007 — the CDC publisher's measure identity and its annual claim.

    Two arms, and neither asks the publisher view to confirm its own literal.
    ``valid_time_grains`` is written ``ARRAY['ANNUAL']`` directly in that view,
    so reading it back would be a rule agreeing with a constant. What is worth
    measuring is whether the **data** supports the claim the contract makes to
    every consumer, and whether the identity that contract publishes is one
    identity.

    **Identity.** ``source_object_key`` is
    ``asset_id || ':' || measure_id || ':' || value_type_id``. A component
    containing that delimiter makes the key ambiguous -- ``a:b`` + ``c`` and
    ``a`` + ``b:c`` compose to the same string -- so nothing downstream can
    take it apart again, and two measures can collide into one. The composed
    key is also held unique in its own right, because a collision arriving any
    other way has the same consequence: a product template naming that key
    gets whichever row the planner reaches first.

    **The time-grain claim.** ``gold_cdc.health_observation`` carries
    ``period_start`` and ``period_end`` as integer years, so an annual
    observation is one where they are equal and any other spans several
    years. Every served row's span has to be a grain its measure's publisher
    row claims: a multi-year figure under a measure published only as
    ``ANNUAL`` reaches a reader asking for an annual series with nothing
    saying so. The publisher used to write ``ARRAY['ANNUAL']`` as a literal,
    and the first weekly run on a loaded warehouse found 40,086 such rows
    (CDC's Chronic Disease Indicators publish cancer incidence as 2015-2019);
    it now reads the grain from the rows, and this arm holds it to that.
    Evidence names each measure and span once rather than once per geography.
    """
    del scope
    # Gated on the export rather than the publisher. `metric_publisher`
    # additionally requires a measure to have observations, so a warehouse
    # that has published measure metadata and not yet loaded facts would read
    # as "nothing to check" while the identity arm has plenty to say.
    exported = _count(cursor, "SELECT COUNT(*) FROM gold_cdc.measure_export")
    if exported == 0:
        return [
            RuleOutcome("gold_cdc.metric_publisher", "not_applicable"),
            RuleOutcome("gold_cdc.measure_export", "not_applicable"),
        ]

    ambiguous, ambiguous_total = _offenders(
        cursor,
        """
        SELECT 'delimiter' AS problem, source_object_key,
               COUNT(*)::text AS occurrences
          FROM gold_cdc.measure_export AS export
          CROSS JOIN LATERAL (
              SELECT (((export.source_dataset || %s) || export.source_measure_code)
                       || %s) || export.source_value_type_code
          ) AS composed(source_object_key)
         WHERE export.source_dataset LIKE ('%%' || %s || '%%')
            OR export.source_measure_code LIKE ('%%' || %s || '%%')
            OR export.source_value_type_code LIKE ('%%' || %s || '%%')
         GROUP BY 1, 2
        UNION ALL
        SELECT 'collision' AS problem, source_object_key,
               COUNT(*)::text AS occurrences
          FROM gold_cdc.metric_publisher
         GROUP BY 1, 2
        HAVING COUNT(*) > 1
        """,
        order_by="1, 2",
        params=(_CDC_KEY_DELIMITER,) * 5,
    )

    spanning, spanning_total = _offenders(
        cursor,
        """
        SELECT DISTINCT observation.asset_id, observation.measure_id,
               observation.value_type_id,
               observation.period_start::text, observation.period_end::text
          FROM gold_cdc.health_observation AS observation
          LEFT JOIN gold_cdc.metric_publisher AS publisher
                 ON publisher.source_object_key
                    = observation.asset_id || ':' || observation.measure_id
                      || ':' || observation.value_type_id
         WHERE NOT (
                   CASE WHEN observation.period_start = observation.period_end
                        THEN 'ANNUAL' ELSE 'MULTI_YEAR' END
                   = ANY (COALESCE(publisher.valid_time_grains, ARRAY[]::TEXT[]))
               )
        """,
        order_by="1, 2, 3, 4",
    )

    return [
        RuleOutcome(
            "gold_cdc.measure_export",
            "fail" if ambiguous else "pass",
            observed_count=ambiguous_total,
            expected_count=0,
            evidence=ambiguous[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_cdc.metric_publisher",
            "fail" if spanning else "pass",
            observed_count=spanning_total,
            expected_count=0,
            evidence=spanning[:EVIDENCE_LIMIT],
        ),
    ]


def fred_missing_marker_and_series_ownership(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FRED-003 — a missing FRED value is not a zero, and a series has one owner.

    The first half is an engineering invariant this repository states in
    ``AGENTS.md``: "Never silently convert suppressed, missing, invalid, or
    non-numeric values to zero." FRED publishes its missing marker as ``"."``
    in a numeric field, which is exactly the shape that becomes ``0`` when a
    parser is careless, and a zero is a *claim* -- unemployment was zero that
    month -- rather than an absence.

    The schema refuses one direction of that already:
    ``fact_economic_indicators_published_value_check`` says a row whose
    ``value_status`` is ``valid`` carries a value. It does not refuse the
    other: a row marked ``missing`` that carries a number anyway, which is
    what a zero-filling parser produces. That is what the first arm counts,
    together with the disagreement between ``is_missing`` and
    ``value_status`` -- two columns recording one fact, which can only drift
    apart.

    The second half is about identity. A series appearing under two domains
    has no single owner, so which domain's dashboard is entitled to it is a
    question with two answers; and a series in the fact with no
    ``raw_fred.fred_series`` row is an observation whose units, frequency and
    title nobody can state.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_fred.fact_economic_indicators")
    if total == 0:
        return [
            RuleOutcome("silver_fred.fact_economic_indicators", "not_applicable"),
            RuleOutcome("raw_fred.fred_series", "not_applicable"),
        ]

    zeroed, zeroed_total = _offenders(
        cursor,
        """
        SELECT series_id, observation_date::text,
               COALESCE(value::text, '<null>') AS value,
               COALESCE(value_status, '<null>') AS value_status,
               COALESCE(is_missing::text, '<null>') AS is_missing
          FROM silver_fred.fact_economic_indicators
         WHERE (value_status = 'missing' AND value IS NOT NULL)
            OR (is_missing AND value IS NOT NULL)
            OR (is_missing AND value_status = 'valid')
            OR (NOT is_missing AND value_status = 'missing')
        """,
        order_by="1, 2",
    )

    unowned, unowned_total = _offenders(
        cursor,
        """
        SELECT fact.series_id,
               CASE WHEN series.series_id IS NULL
                    THEN 'no-metadata'
                    ELSE 'domains=' || COUNT(DISTINCT fact.domain)::text
               END AS problem
          FROM silver_fred.fact_economic_indicators AS fact
          LEFT JOIN raw_fred.fred_series AS series
            ON series.series_id = fact.series_id
         GROUP BY fact.series_id, series.series_id
        HAVING series.series_id IS NULL
            OR COUNT(DISTINCT fact.domain) > 1
        """,
        order_by="1",
    )

    return [
        RuleOutcome(
            "silver_fred.fact_economic_indicators",
            "fail" if zeroed else "pass",
            observed_count=zeroed_total,
            expected_count=0,
            evidence=zeroed[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "raw_fred.fred_series",
            "fail" if unowned else "pass",
            observed_count=unowned_total,
            expected_count=0,
            evidence=unowned[:EVIDENCE_LIMIT],
        ),
    ]


#: FRED frequency strings whose observation dates land on a period start, and
#: the month-of-year step that period takes. FRED dates a monthly observation
#: on the 1st, a quarterly one on the 1st of January, April, July or October,
#: and so on -- so alignment is checkable for these without inventing a
#: convention.
#:
#: `Daily`, `Weekly` and `Biweekly` are deliberately absent: a weekly series is
#: dated by its own week-ending day, which varies per series, and a daily one
#: by whichever days the provider published. Asserting a rule there would
#: refuse dates FRED legitimately publishes.
_FRED_PERIOD_START_MONTHS: Mapping[str, int] = {
    "Monthly": 1,
    "Quarterly": 3,
    "Semiannual": 6,
    "Annual": 12,
}

#: Frequencies the alignment arm knowingly does not constrain. Listed rather
#: than defaulted, so a frequency string that is in neither map is reported as
#: unrecognised instead of quietly skipped -- a check that silently covered
#: nothing would pass forever.
_FRED_UNCONSTRAINED_FREQUENCIES: frozenset[str] = frozenset(
    {
        "Daily",
        "Weekly",
        "Biweekly",
        "Weekly, Ending Friday",
        "Weekly, Ending Saturday",
        "Weekly, Ending Sunday",
        "Weekly, Ending Monday",
        "Weekly, Ending Tuesday",
        "Weekly, Ending Wednesday",
        "Weekly, Ending Thursday",
    }
)


def fred_observation_dates_within_the_published_range(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FRED-004 — dates the provider never published, and dates off their grid.

    Two halves, because the rule's summary has two: "observation dates
    validate against each series' frequency and source observation range".

    **The range.** ``raw_fred.fred_series`` carries ``observation_start`` and
    ``observation_end`` -- FRED's own statement of the window a series covers.
    Nothing compared the facts against it, so a date outside that window was
    served exactly like a date inside it, and a reader charting the series
    sees a point the provider does not have. Both bounds are nullable, because
    FRED does not always state them, and a null bound narrows nothing: an
    unstated start cannot make a date too early. Each side is therefore tested
    only where the provider said something.

    **The frequency.** A monthly series is dated on the 1st, a quarterly one
    on the 1st of January, April, July or October, and so on, so alignment is
    checkable for those without inventing a convention.
    ``_FRED_UNCONSTRAINED_FREQUENCIES`` says which it deliberately leaves
    alone and why -- a weekly series is dated by its own week-ending day,
    which varies per series.

    A frequency in neither map is **reported**, not skipped. That is the
    difference between a check that covers what it says and one that quietly
    covers nothing: if FRED renames ``Monthly`` tomorrow, this says so instead
    of passing forever.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_fred.fact_economic_indicators")
    if total == 0:
        return [
            RuleOutcome("silver_fred.fact_economic_indicators", "not_applicable"),
            RuleOutcome("gold_fred.dim_fred_series", "not_applicable"),
        ]

    outside, outside_total = _offenders(
        cursor,
        """
        SELECT fact.series_id, fact.observation_date::text,
               COALESCE(series.observation_start::text, '<unstated>') AS starts,
               COALESCE(series.observation_end::text, '<unstated>') AS ends
          FROM silver_fred.fact_economic_indicators AS fact
          JOIN raw_fred.fred_series AS series
            ON series.series_id = fact.series_id
         WHERE (series.observation_start IS NOT NULL
                AND fact.observation_date < series.observation_start)
            OR (series.observation_end IS NOT NULL
                AND fact.observation_date > series.observation_end)
        """,
        order_by="1, 2",
    )

    aligned_frequencies = sorted(_FRED_PERIOD_START_MONTHS)
    misaligned, misaligned_total = _offenders(
        cursor,
        """
        SELECT series.frequency, fact.series_id, fact.observation_date::text,
               CASE
                   WHEN series.frequency = ANY(%s) THEN 'off-period-start'
                   ELSE 'unrecognised-frequency'
               END AS problem
          FROM silver_fred.fact_economic_indicators AS fact
          JOIN gold_fred.dim_fred_series AS series
            ON series.series_id = fact.series_id
         WHERE (
                 series.frequency = ANY(%s)
                 AND (
                   EXTRACT(DAY FROM fact.observation_date) <> 1
                   OR MOD(
                        (EXTRACT(MONTH FROM fact.observation_date)::int - 1),
                        CASE series.frequency
                            WHEN 'Monthly' THEN 1
                            WHEN 'Quarterly' THEN 3
                            WHEN 'Semiannual' THEN 6
                            ELSE 12
                        END
                      ) <> 0
                 )
               )
            OR (
                 series.frequency IS NOT NULL
                 AND NOT (series.frequency = ANY(%s))
                 AND NOT (series.frequency = ANY(%s))
               )
        """,
        order_by="1, 2, 3",
        params=(
            aligned_frequencies,
            aligned_frequencies,
            aligned_frequencies,
            sorted(_FRED_UNCONSTRAINED_FREQUENCIES),
        ),
    )

    return [
        RuleOutcome(
            "silver_fred.fact_economic_indicators",
            "fail" if outside else "pass",
            observed_count=outside_total,
            expected_count=0,
            evidence=outside[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fred.dim_fred_series",
            "fail" if misaligned else "pass",
            observed_count=misaligned_total,
            expected_count=0,
            evidence=misaligned[:EVIDENCE_LIMIT],
        ),
    ]


def acs_published_row_resolution(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-ACS-004 — every published ACS observation resolves what it names.

    ``gold_census.fact_acs_observation`` is a view:
    ``silver_census.fact_demographics`` **inner joined** to
    ``gold_census.dim_acs_variable`` on ``(dataset, estimate_year,
    variable_code)``. Two consequences follow, and they pull in opposite
    directions.

    **A published row always resolves its variable, and that is the problem.**
    The join *is* the resolution, so ``acs_variable_sk`` can never be
    orphaned -- and a silver row whose variable the dimension does not carry
    is not published at all. It was captured, parsed, stored, and then
    silently declined. Nothing counts it.

    ``DQ-ACS-007`` cannot see it either, which is the reason this rule is
    separate rather than folded into that one. Its *published* side applies
    the same inner join, so such a row is absent from both sides of its
    comparison and its groups agree perfectly while the observation is gone.

    **The geography is published unresolved.** ``fact_demographics.geo_sk`` is
    ``NOT NULL`` with a foreign key into ``silver_ref.dim_geo_entity``, so the
    database guarantees the row resolved *at silver*. The view then publishes
    ``s.geo_id`` -- a different, nullable column with no constraint tying it
    to ``geo_sk``. A published observation can therefore carry no geography,
    or one that disagrees with the entity it actually resolved to, and reach a
    reader as a number nobody can place.

    Both arms are bounded work against small dimensions: the first
    anti-joins silver to the variable dimension, the second reads only rows
    whose ``geo_id`` fails to match an entity.
    """
    del scope
    silver_rows = _count(cursor, "SELECT COUNT(*) FROM silver_census.fact_demographics")
    if silver_rows == 0:
        return [
            RuleOutcome("silver_census.fact_demographics", "not_applicable"),
            RuleOutcome("gold_census.fact_acs_observation", "not_applicable"),
        ]

    # A row the serving view drops: usable variable code, no dimension row.
    dropped, dropped_total = _offenders(
        cursor,
        """
        SELECT s.dataset, s.estimate_year, s.variable_code, COUNT(*) AS rows
          FROM silver_census.fact_demographics AS s
          LEFT JOIN gold_census.dim_acs_variable AS av
            ON av.dataset_code = s.dataset
           AND av.vintage_year = s.estimate_year
           AND av.variable_code = s.variable_code
         WHERE s.variable_code IS NOT NULL
           AND s.variable_code <> ''
           AND av.acs_variable_sk IS NULL
         GROUP BY 1, 2, 3
        """,
        order_by="1, 2, 3",
    )

    # A row the serving view publishes without a geography anybody can place.
    unplaceable, unplaceable_total = _offenders(
        cursor,
        """
        SELECT s.dataset, s.estimate_year,
               COALESCE(s.geo_id, '<null>') AS geo_id, COUNT(*) AS rows
          FROM silver_census.fact_demographics AS s
          JOIN gold_census.dim_acs_variable AS av
            ON av.dataset_code = s.dataset
           AND av.vintage_year = s.estimate_year
           AND av.variable_code = s.variable_code
          LEFT JOIN silver_ref.dim_geo_entity AS entity
            ON entity.geo_id = s.geo_id
         WHERE s.variable_code IS NOT NULL
           AND s.variable_code <> ''
           AND entity.geo_id IS NULL
         GROUP BY 1, 2, 3
        """,
        order_by="1, 2, 3",
    )

    return [
        RuleOutcome(
            "silver_census.fact_demographics",
            "fail" if dropped else "pass",
            observed_count=dropped_total,
            expected_count=0,
            evidence=dropped[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_census.fact_acs_observation",
            "fail" if unplaceable else "pass",
            observed_count=unplaceable_total,
            expected_count=0,
            evidence=unplaceable[:EVIDENCE_LIMIT],
        ),
    ]


def current_geography_projection(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-REF-005 — one current version per entity, and no entity lost.

    Two directions, and they are not equally likely, which is worth stating
    rather than leaving a reader to assume the rule found something.

    **An entity lost is reachable today.** ``dim_geo_current`` reaches its
    attribute choice through an inner join to ``dim_geo_entity_version``, so
    an entity carrying no version row leaves the projection with no trace:
    every consumer of ``dim_geo`` simply never sees that geography, and no
    count anywhere goes red. This is the half that earns the rule.

    **A duplicated entity is not reachable today, and the reason is not the
    one the rule's note gave.** That note credited ``DISTINCT ON`` with making
    the projection one row per entity. It does that for the attribute and
    geometry choices; the third join -- the state lookup, on
    ``state_entity.geo_type = 'state' AND state_entity.state_fips =
    entity.state_fips`` -- is not covered by it, and ``dim_geo_entity``
    declares no uniqueness on that pair. What actually prevents the fan-out is
    two constraints acting together: ``dim_geo_entity_check1`` forces
    ``geo_id = 'state:' || state_fips`` for a state-typed row, and ``geo_id``
    is ``UNIQUE``. So ``state_fips`` is unique among states as a consequence,
    and a second state sharing one cannot be inserted at all.

    That makes the duplicate count a guard on a constraint rather than a live
    defect hunt, and it is kept deliberately: the day somebody relaxes that
    CHECK -- to admit a geography whose id is not derived from its fips, say --
    the fan-out becomes reachable, every geography in the affected state is
    served twice, and this is what notices.

    ``silver_ref.dim_geo`` is a bare projection of ``dim_geo_current`` today,
    so its row count cannot differ -- which is the point of checking it. The
    day someone adds a predicate to one and not the other, two names that
    consumers use interchangeably stop meaning the same thing, and nothing
    else in this repository would notice.
    """
    del scope
    entities = _count(cursor, "SELECT COUNT(*) FROM silver_ref.dim_geo_entity")
    if entities == 0:
        return [
            RuleOutcome("silver_ref.dim_geo_current", "not_applicable"),
            RuleOutcome("silver_ref.dim_geo", "not_applicable"),
        ]

    duplicated, duplicated_total = _offenders(
        cursor,
        """
        SELECT geo_sk, COUNT(*) AS current_rows
          FROM silver_ref.dim_geo_current
         GROUP BY geo_sk
        HAVING COUNT(*) > 1
        """,
        order_by="1",
    )
    dropped, dropped_total = _offenders(
        cursor,
        """
        SELECT entity.geo_sk, entity.geo_id, entity.geo_type
          FROM silver_ref.dim_geo_entity AS entity
          LEFT JOIN silver_ref.dim_geo_current AS current
            ON current.geo_sk = entity.geo_sk
         WHERE current.geo_sk IS NULL
        """,
        order_by="1",
    )

    offenders = ["duplicated:" + str(entry) for entry in duplicated] + [
        "dropped:" + str(entry) for entry in dropped
    ]
    projection = RuleOutcome(
        "silver_ref.dim_geo_current",
        "fail" if offenders else "pass",
        observed_count=duplicated_total + dropped_total,
        expected_count=0,
        evidence=offenders[:EVIDENCE_LIMIT],
    )

    current_rows = _count(cursor, "SELECT COUNT(*) FROM silver_ref.dim_geo_current")
    legacy_rows = _count(cursor, "SELECT COUNT(*) FROM silver_ref.dim_geo")
    compatibility = RuleOutcome(
        "silver_ref.dim_geo",
        "pass" if legacy_rows == current_rows else "fail",
        observed_count=legacy_rows,
        expected_count=current_rows,
        evidence=()
        if legacy_rows == current_rows
        else [f"dim_geo={legacy_rows} dim_geo_current={current_rows}"],
    )
    return [projection, compatibility]


def publisher_registry_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-GLOSSARY-001 — every registry row resolves to a live publisher view."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_glossary.publisher_registry")
    if total == 0:
        return [RuleOutcome("gold_glossary.publisher_registry", "not_applicable")]
    dangling, dangling_total = _offenders(
        cursor,
        """
        SELECT registry.source_code, registry.publisher_schema,
               registry.publisher_view
          FROM gold_glossary.publisher_registry AS registry
          LEFT JOIN information_schema.views AS live
            ON live.table_schema = registry.publisher_schema
           AND live.table_name = registry.publisher_view
         WHERE live.table_name IS NULL
        """,
        order_by="1",
    )
    return [
        RuleOutcome(
            "gold_glossary.publisher_registry",
            "fail" if dangling else "pass",
            observed_count=dangling_total,
            expected_count=0,
            evidence=dangling[:EVIDENCE_LIMIT],
        )
    ]


#: Every DQ-004 executor keyed by the rule it measures.


def fred_contract_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-FRED-007 — the served views carry the published fact, unaltered.

    The conformance direction, which is the one that cannot lag: every row a
    contract view serves must trace to a fact the warehouse published, with
    the metric code derived from that fact's own series and the same value.
    An invented row, an altered value, or a metric code that names no series
    is a number the API presents and the warehouse does not hold -- the worst
    thing this warehouse can do -- and nothing measured it.

    The completeness direction is deliberately *not* measured here. The
    serving layer is rebuilt a calendar year at a time with a commit per
    chunk (DB-041), so a fact published after the last refresh is legitimately
    absent, and DQ-FRED-002 measures that ledger. For the same reason the
    value comparison exempts a fact revised after the refresh watermark:
    ETL-037 advances `ingested_at` only when a row's content changed, so a
    revision inside the window is a served value the next refresh will
    replace, not a value the serving layer invented.

    A source with no `control.serving_refresh_state` row is read strictly --
    `infinity`, so nothing is exempt -- rather than leniently. The chunked
    driver seeds that row before it refreshes anything, so its absence means
    no refresh has run, and served rows that exist anyway are the anomaly
    this rule is for. Defaulting the other way would have made the value
    comparison unreachable: every fact is ingested after `-infinity`.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_fred.fact_observation")
    if total == 0:
        return [
            RuleOutcome("gold_fred.fact_observation", "not_applicable"),
            RuleOutcome("gold_fred.v_metric_latest_by_geo", "not_applicable"),
            RuleOutcome("gold_fred.metric_publisher", "not_applicable"),
        ]

    unbacked, unbacked_total = _offenders(
        cursor,
        """
        SELECT served.metric_code, served.observation_date
          FROM gold_fred.fact_observation AS served
          LEFT JOIN control.serving_refresh_state AS refreshed
            ON refreshed.source_code = 'FRED'
         WHERE NOT EXISTS (
                   SELECT 1
                     FROM silver_fred.fact_economic_indicators AS published
                    WHERE 'FRED:' || published.series_id = served.metric_code
                      AND published.observation_date = served.observation_date
                      AND published.is_missing = FALSE
                      AND (
                          published.value IS NOT DISTINCT FROM served.value
                          OR published.ingested_at > COALESCE(
                              refreshed.last_silver_ingested_at,
                              'infinity'::TIMESTAMPTZ
                          )
                      )
               )
        """,
        order_by="1, 2",
    )

    superseded, superseded_total = _offenders(
        cursor,
        """
        SELECT latest.metric_code, latest.observation_date
          FROM gold_fred.v_metric_latest_by_geo AS latest
         WHERE NOT EXISTS (
                   SELECT 1
                     FROM gold_fred.fact_observation AS released
                    WHERE released.metric_code = latest.metric_code
                      AND released.observation_date = latest.observation_date
                      AND released.value IS NOT DISTINCT FROM latest.value
               )
        """,
        order_by="1, 2",
    )

    unpublished, unpublished_total = _offenders(
        cursor,
        """
        SELECT DISTINCT served.metric_code
          FROM gold_fred.fact_observation AS served
         WHERE NOT EXISTS (
                   SELECT 1
                     FROM gold_fred.metric_publisher AS exported
                    WHERE 'FRED:' || exported.source_object_key
                          = served.metric_code
               )
        """,
        order_by="1",
    )

    return [
        RuleOutcome(
            "gold_fred.fact_observation",
            "fail" if unbacked else "pass",
            observed_count=unbacked_total,
            expected_count=0,
            evidence=unbacked[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fred.v_metric_latest_by_geo",
            "fail" if superseded else "pass",
            observed_count=superseded_total,
            expected_count=0,
            evidence=superseded[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_fred.metric_publisher",
            "fail" if unpublished else "pass",
            observed_count=unpublished_total,
            expected_count=0,
            evidence=unpublished[:EVIDENCE_LIMIT],
        ),
    ]


#: A numeric token as the providers write one. A token outside it is not read
#: by the exactness rules below, so a cast can never abort the rule.
_NUMERIC_TOKEN = r"^\s*[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][-+]?[0-9]+)?\s*$"


def _exact_value_offenders(
    cursor: Any, *, relation: str, key_sql: str
) -> tuple[list[str], int]:
    """Rows of ``relation`` whose stored value is not the token it was read from."""
    return _offenders(
        cursor,
        f"""
        SELECT {key_sql}, fact.value::TEXT AS stored, fact.source_value
          FROM {relation} AS fact
         WHERE fact.value_status = 'valid'
           AND fact.source_value ~ %s
           AND fact.value IS DISTINCT FROM fact.source_value::NUMERIC
        """,
        order_by="1, 2",
        params=(_NUMERIC_TOKEN,),
    )


def bls_value_exactness(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-BLS-011 — a stored BLS value is the number BLS published, unrounded (ETL-142)."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_bls.fact_labor_statistics")
    if total == 0:
        return [RuleOutcome("silver_bls.fact_labor_statistics", "not_applicable")]
    offenders, offenders_total = _exact_value_offenders(
        cursor,
        relation="silver_bls.fact_labor_statistics",
        key_sql="fact.series_id, fact.year || '-' || fact.period AS period",
    )
    return [
        RuleOutcome(
            "silver_bls.fact_labor_statistics",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


def fred_value_exactness(cursor: Any, scope: Mapping[str, Any]) -> list[RuleOutcome]:
    """DQ-FRED-008 — a stored FRED value is the number FRED published, unrounded (ETL-142)."""
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM silver_fred.fact_economic_indicators")
    if total == 0:
        return [RuleOutcome("silver_fred.fact_economic_indicators", "not_applicable")]
    offenders, offenders_total = _exact_value_offenders(
        cursor,
        relation="silver_fred.fact_economic_indicators",
        key_sql="fact.series_id, fact.observation_date::TEXT AS period",
    )
    return [
        RuleOutcome(
            "silver_fred.fact_economic_indicators",
            "fail" if offenders else "pass",
            observed_count=offenders_total,
            expected_count=0,
            evidence=offenders[:EVIDENCE_LIMIT],
        )
    ]


#: A served group and a published group are compared by row count and by a
#: sum of value hashes. That detects an invented row, a dropped row, and an
#: altered value -- including a value altered to or from NULL, because the
#: hash is taken over a rendering that distinguishes NULL from every number.
#: It does not name the offending row, only its (metric, vintage) group, and
#: that is the trade being made: the row-level form of this question is a join
#: between two hundred-million-row relations, which is what the first attempt
#: at these rules was and why it timed out (DQ-014 note).
_GROUP_DIGEST = "SUM(hashtext(COALESCE({column}::TEXT, '<null>'))::BIGINT)"


def _conformance_offenders(
    cursor: Any,
    *,
    served_sql: str,
    published_sql: str,
) -> tuple[list[str], int]:
    """Groups the serving layer holds that the warehouse does not back.

    Only the served side is required to be backed. A published group with no
    served group is the *completeness* direction, which these rules
    deliberately do not measure: the serving layer is rebuilt a year at a time
    with a commit per chunk, so a fact published since the last refresh is
    legitimately absent and the source's reconciliation rule measures that
    ledger.

    ``published_sql`` carries a boolean ``moved`` per group: true when its
    silver rows changed after the last serving refresh. Such a group is
    exempt. It used to be dropped from the published side with a HAVING
    instead, which left its served group with no counterpart and so reported
    exactly the group the exemption was meant to excuse.
    """
    cursor.execute(
        f"""
        WITH served AS ({served_sql}),
             published AS ({published_sql})
        SELECT served.metric_code, served.vintage
          FROM served
          LEFT JOIN published USING (metric_code, vintage)
         WHERE NOT COALESCE(published.moved, FALSE)
           AND (published.metric_code IS NULL
                OR published.rows <> served.rows
                OR published.digest IS DISTINCT FROM served.digest)
         ORDER BY 1, 2
        """
    )
    rows = cursor.fetchall()
    return [f"{code}|{vintage}" for code, vintage in rows], len(rows)


#: Bumped whenever DQ-ACS-007 measures differently, so a pass recorded by the
#: older measurement is never carried forward as if this one had made it.
ACS_CONFORMANCE_VERSION = "2"

#: Cadences on which DQ-ACS-007 re-measures every release partition. Every
#: other run measures only the partitions that changed since their last pass.
ACS_CONFORMANCE_FULL_SWEEP_CADENCES = frozenset({"monthly", "release"})

#: The served relation's `dataset_code` vocabulary -- the CHECK constraint on
#: `gold_census.rpt_acs_observations`, asserted equal to it by the integration
#: suite. Named so the superseded arm's read of `mv_acs_latest` can use
#: `ix_mv_acs_latest_vintage (dataset_code, vintage_year)` for one vintage
#: instead of scanning all 117M latest rows once per partition.
ACS_SERVED_DATASETS: tuple[str, ...] = (
    "acs1",
    "acs5",
    "dec2000sf1",
    "dec2000sf3",
    "dec1990stf1",
    "dec1990stf3",
    "dec1980stf3",
)

#: Served rows one superseded-arm statement joins at most, by its estimate.
#: The 2024 partition (104.5M rows, 68 GB) against ~105M latest rows ran past
#: the runner's 30-minute statement timeout as one Merge Anti Join on
#: OFFICE_LAB (2026-11-01 full sweep); metric_code ranges of about this size
#: are each a narrow range of `ix_mv_acs_latest_metric_geo` and of the
#: partition's `(metric_code, geo_id, observation_date)` index.
_ACS_SUPERSEDED_CHUNK_ROWS = 10_000_000

#: SQLSTATE of a statement cancelled by its timeout (or by an operator).
_QUERY_CANCELED = "57014"

#: A partition whose vintages hold fewer latest rows than this is probed one
#: latest row at a time (a nested loop into the partition's
#: (metric_code, geo_id, observation_date) index) rather than merged range by
#: range. The newest vintage holds ~105M of mv_acs_latest's 117M rows; every
#: older vintage holds a few million at most, and merging those few rows still
#: streamed the whole 32-55 GB partition index (2023: ~75 min in the
#: 2026-11-01 sweep).
_ACS_SUPERSEDED_PROBE_ROWS = 5_000_000

_ACS_CONFORMANCE_OBJECTS = (
    "gold_census.fact_observation",
    "gold_census.v_metric_latest_by_geo",
    "gold_census.metric_publisher",
)

_RANGE_BOUND = re.compile(
    r"FROM \('(\d{4})-(\d{2})-(\d{2})'\) TO \('(\d{4})-(\d{2})-(\d{2})'\)"
)


@dataclass(frozen=True)
class _AcsServedPartition:
    """One physical partition of the served relation, and the vintages it holds.

    ``years`` is ``None`` for the default partition until it is read (its
    vintages are whatever fell outside the declared range) and for an
    unpartitioned relation, which is measured whole.
    """

    key: str
    relation: str
    oid: int
    first_year: int | None = None
    end_year: int | None = None  # exclusive
    is_default: bool = False


def _acs_served_partitions(cursor: Any) -> list[_AcsServedPartition]:
    """Every partition of the served relation, newest first.

    Read from the catalogue rather than assumed, so a partition added for a
    new year is measured on the first run that finds it. An unpartitioned
    relation (a warehouse the DDL warned about) is one partition, `all`.
    """
    cursor.execute(
        """
        SELECT child.oid::BIGINT,
               child.oid::REGCLASS::TEXT,
               pg_get_expr(child.relpartbound, child.oid)
          FROM pg_inherits AS link
          JOIN pg_class AS child ON child.oid = link.inhrelid
         WHERE link.inhparent = 'gold_census.rpt_acs_observations'::REGCLASS
         ORDER BY child.relname DESC
        """
    )
    rows = cursor.fetchall()
    if not rows:
        cursor.execute(
            "SELECT 'gold_census.rpt_acs_observations'::REGCLASS::OID::BIGINT"
        )
        oid = int(cursor.fetchone()[0])
        return [
            _AcsServedPartition(
                key="all", relation="gold_census.rpt_acs_observations", oid=oid
            )
        ]

    partitions: list[_AcsServedPartition] = []
    for oid, relation, bound in rows:
        match = _RANGE_BOUND.search(bound or "")
        if match:
            start = date(int(match[1]), int(match[2]), int(match[3]))
            end = date(int(match[4]), int(match[5]), int(match[6]))
            # One vintage per year partition: every ACS row's observation_date
            # is MAKE_DATE(vintage_year, 1, 1), verified across all 1.19B
            # served rows on 2026-10-31.
            last = end.year if (end.month, end.day) != (1, 1) else end.year - 1
            partitions.append(
                _AcsServedPartition(
                    key=str(start.year)
                    if last == start.year
                    else f"{start.year}-{last}",
                    relation=str(relation),
                    oid=int(oid),
                    first_year=start.year,
                    end_year=last + 1,
                )
            )
        else:
            partitions.append(
                _AcsServedPartition(
                    key="default",
                    relation=str(relation),
                    oid=int(oid),
                    is_default=True,
                )
            )
    return partitions


def _acs_relation_fingerprint(cursor: Any, relation: str, oid: int) -> str:
    """What changes whenever a relation is written, read without scanning it.

    `MAX(updated_at)` alone is not enough: the serving layer carries silver's
    `ingested_at` as `updated_at`, so a re-serve that rewrote a partition with
    the same content -- the case this rule exists to check -- leaves it where
    it was. The relation's write counters (rows inserted, updated and deleted,
    including the reading transaction's own) move on every write, and its
    file node moves on a TRUNCATE. A statistics reset can only make a
    fingerprint differ, which re-measures; it cannot make two differ less.
    """
    cursor.execute(
        f"""
        SELECT (SELECT MAX(updated_at) FROM {relation})::TEXT,
               pg_relation_filenode(%s::OID),
               COALESCE(pg_stat_get_tuples_inserted(%s::OID), 0)
             + COALESCE(pg_stat_get_tuples_updated(%s::OID), 0)
             + COALESCE(pg_stat_get_tuples_deleted(%s::OID), 0)
             + COALESCE(pg_stat_get_xact_tuples_inserted(%s::OID), 0)
             + COALESCE(pg_stat_get_xact_tuples_updated(%s::OID), 0)
             + COALESCE(pg_stat_get_xact_tuples_deleted(%s::OID), 0)
        """,
        (oid,) * 7,
    )
    newest, filenode, writes = cursor.fetchone()
    return f"updated_at={newest}|filenode={filenode}|writes={writes}"


def _acs_previous_conformance(
    cursor: Any,
) -> dict[tuple[str, str], tuple[str, str, str]]:
    """The newest DQ-ACS-007 result per object and partition.

    Maps ``(object_name, partition_key)`` to ``(result, source_watermark,
    verified_by)``, where ``verified_by`` is the run that actually measured
    it -- itself, or the run a carried result names. Read through
    ``ix_data_quality_result_rule_evaluated`` (rule_id, evaluated_at DESC).
    """
    cursor.execute(
        """
        SELECT DISTINCT ON (object_name, partition_key)
               object_name, partition_key, result,
               COALESCE(source_watermark, ''),
               COALESCE(partition_detail ->> 'verified_by_quality_run_id',
                        quality_run_id::TEXT)
          FROM control.data_quality_result
         WHERE rule_id = 'DQ-ACS-007'
           AND partition_key <> ''
         ORDER BY object_name, partition_key, evaluated_at DESC, result_id DESC
        """
    )
    return {
        (str(name), str(key)): (str(result), str(watermark), str(verified_by))
        for name, key, result, watermark, verified_by in cursor.fetchall()
    }


def _acs_partition_years(
    partition: _AcsServedPartition,
    partitions: list[_AcsServedPartition],
) -> tuple[str, tuple[Any, ...]]:
    """A predicate on ``vintage_year`` selecting the vintages a partition holds.

    Returned with its parameters, for the silver fact (``s.estimate_year``)
    and the latest relation (``latest.vintage_year``) to apply to their own
    column. The default partition holds everything outside the declared
    ranges, so its predicate is the complement of their span.
    """
    if partition.first_year is not None:
        return "{column} >= %s AND {column} < %s", (
            partition.first_year,
            partition.end_year,
        )
    if partition.is_default:
        ranged = [p for p in partitions if p.first_year is not None]
        if ranged:
            low = min(p.first_year for p in ranged)
            high = max(p.end_year for p in ranged)
            return "({column} < %s OR {column} >= %s)", (low, high)
    return "TRUE", ()


def _acs_metric_code_ranges(
    cursor: Any, partition: _AcsServedPartition
) -> list[tuple[str | None, str | None]]:
    """``[low, high)`` metric_code ranges covering a partition, each ~10M rows.

    Sized from the partition's planner estimate (`pg_class.reltuples`), cut
    at the partition's own distinct codes -- read by a loose index scan, one
    index descent per code -- into ranges of about equal numbers of codes. A
    partition at or under one chunk, or never analysed, is one open range.
    """
    cursor.execute(
        "SELECT GREATEST(reltuples, 0)::BIGINT FROM pg_class WHERE oid = %s",
        (partition.oid,),
    )
    row = cursor.fetchone()
    chunks = math.ceil(int(row[0] if row else 0) / _ACS_SUPERSEDED_CHUNK_ROWS)
    if chunks <= 1:
        return [(None, None)]
    relation = partition.relation
    cursor.execute(
        f"""
        WITH RECURSIVE codes(metric_code) AS (
                SELECT MIN(metric_code) FROM {relation}
                UNION ALL
                SELECT (SELECT MIN(next.metric_code)
                          FROM {relation} AS next
                         WHERE next.metric_code > codes.metric_code)
                  FROM codes
                 WHERE codes.metric_code IS NOT NULL
             )
        SELECT metric_code FROM codes WHERE metric_code IS NOT NULL
        """
    )
    codes = [str(code) for (code,) in cursor.fetchall()]
    chunks = min(chunks, len(codes))
    if chunks <= 1:
        return [(None, None)]
    cuts = [codes[len(codes) * index // chunks] for index in range(1, chunks)]
    return list(itertools.pairwise([None, *cuts, None]))


def _acs_latest_rows_below(
    cursor: Any,
    latest_years: str,
    years_params: tuple[Any, ...],
    limit: int,
) -> bool:
    """Whether the latest relation holds fewer than ``limit`` rows for these vintages.

    Counted no further than ``limit`` on ``ix_mv_acs_latest_vintage``
    (dataset_code, vintage_year), so the newest vintage's ~105M rows cost one
    bounded index scan, not a full count.
    """
    cursor.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT 1
              FROM gold_census.mv_acs_latest AS latest_slice
             WHERE latest_slice.dataset_code = ANY(%s)
               AND {latest_years}
             LIMIT %s
        ) AS bounded
        """,
        (list(ACS_SERVED_DATASETS), *years_params, limit),
    )
    row = cursor.fetchone()
    return int(row[0] if row else 0) < limit


def _acs_measure_partition(
    cursor: Any,
    partition: _AcsServedPartition,
    partitions: list[_AcsServedPartition],
    arms: frozenset[str],
) -> dict[str, tuple[list[str], int]]:
    """The arms of DQ-ACS-007 named in ``arms``, over one served partition.

    Each statement reads that partition by name -- so nothing depends on the
    planner pruning a parameterised probe -- and the silver and latest sides
    only the vintages it holds.
    """
    relation = partition.relation
    years_sql, years_params = _acs_partition_years(partition, partitions)
    silver_years = years_sql.format(column="s.estimate_year")
    latest_years = years_sql.format(column="latest.vintage_year")
    measured: dict[str, tuple[list[str], int]] = {}

    # Unbacked: every served (metric, vintage) group traces to published facts
    # with the same count and digest. A group whose silver rows moved after
    # the last refresh is exempt -- carried as `moved` rather than dropped by
    # a HAVING, which used to leave the served group with no published
    # counterpart and so reported the exempt group as unbacked.
    if "gold_census.fact_observation" in arms:
        measured["gold_census.fact_observation"] = _offenders(
            cursor,
            f"""
            WITH served AS (
                    SELECT metric_code,
                           vintage_year AS vintage,
                           COUNT(*) AS rows,
                           {_GROUP_DIGEST.format(column="estimate_value")} AS digest
                      FROM {relation}
                     GROUP BY 1, 2
                 ),
                 published AS (
                    SELECT 'CENSUS_ACS:' || s.dataset || ':' || s.variable_code AS metric_code,
                           s.estimate_year AS vintage,
                           COUNT(*) AS rows,
                           {_GROUP_DIGEST.format(column="s.estimate_value")} AS digest,
                           MAX(s.ingested_at) > COALESCE(
                               MIN(r.last_silver_ingested_at), 'infinity'::TIMESTAMPTZ
                           ) AS moved
                      FROM silver_census.fact_demographics s
                      JOIN gold_census.dim_acs_variable av
                        ON av.dataset_code = s.dataset
                       AND av.vintage_year = s.estimate_year
                       AND av.variable_code = s.variable_code
                      LEFT JOIN control.serving_refresh_state r
                        ON r.source_code = 'CENSUS_ACS'
                     WHERE s.variable_code IS NOT NULL
                       AND s.variable_code <> ''
                       AND {silver_years}
                     GROUP BY 1, 2
                 )
            SELECT served.metric_code, served.vintage
              FROM served
              LEFT JOIN published USING (metric_code, vintage)
             WHERE NOT COALESCE(published.moved, FALSE)
               AND (published.metric_code IS NULL
                    OR published.rows <> served.rows
                    OR published.digest IS DISTINCT FROM served.digest)
            """,
            order_by="1, 2",
            params=years_params,
        )

    # Superseded: each latest row of these vintages is carried, unaltered, by
    # this partition. Probing the partition by name keeps the read to one
    # partition, but that alone does not change the join's shape: about 105M
    # of mv_acs_latest's 117M rows are vintage 2024, and OFFICE_LAB's EXPLAIN
    # of 2024 (2026-11-01) still planned a Nested Loop Anti Join, one index
    # probe into the partition per latest row, which is the 41-minute shape.
    # Nested loops are therefore refused for this one statement, which leaves
    # the planner a hash anti join or a merge anti join on
    # (metric_code, geo_id), both of which read each side once. The setting
    # is transaction-local and restored straight after; if the statement
    # fails, the runner's savepoint rollback reverts it.
    #
    # A count-and-digest comparison of the latest slice against the partition
    # was considered and not used: the latest slice is a *subset* of the
    # partition (a key whose newer release exists is served from that one),
    # so equal digests are not what conformance means and unequal ones are
    # normal; telling them apart needs exactly this join.
    #
    # A partition larger than `_ACS_SUPERSEDED_CHUNK_ROWS` is measured as
    # metric_code ranges, one statement each, bounded on both sides of the
    # join so each reads a narrow range of both indexes and stays well under
    # the runner's per-statement timeout. Every bound is a plain comparison,
    # so it is an index bound, and latest rows with no metric code (none are
    # expected) are their own `IS NULL` statement rather than an OR on a
    # range, which would move that range's bound into a Filter.
    if "gold_census.v_metric_latest_by_geo" in arms:
        probe = _acs_latest_rows_below(
            cursor,
            years_sql.format(column="latest_slice.vintage_year"),
            years_params,
            _ACS_SUPERSEDED_PROBE_ROWS,
        )
        # Few latest rows: probe each one into the partition's index, so the
        # partition is read only where a latest row points (sequential scans
        # refused, so neither side is read whole). Many: refuse the nested
        # loop and merge range by range, as below.
        join_settings = (
            {"enable_seqscan": "off"} if probe else {"enable_nestloop": "off"}
        )
        # OFFSET 0 keeps NOT EXISTS a correlated SubPlan rather than an anti
        # join, so each latest row's keys are parameters of the partition's
        # index scan -- a probe, never one scan of the index per row.
        probe_fence = "\n                           OFFSET 0" if probe else ""
        previous_settings: dict[str, str] = {}
        for name, value in join_settings.items():
            cursor.execute("SELECT current_setting(%s)", (name,))
            previous_settings[name] = cursor.fetchone()[0]
            cursor.execute("SELECT set_config(%s, %s, true)", (name, value))
            cursor.fetchone()
        ranges = [(None, None)] if probe else _acs_metric_code_ranges(cursor, partition)
        pieces: list[tuple[str, str, tuple[Any, ...]]] = []
        for low, high in ranges:
            latest_codes, released_codes, code_params = "", "", ()
            if low is not None:
                latest_codes += " AND latest.metric_code >= %s"
                released_codes += " AND released.metric_code >= %s"
                code_params += (low,)
            if high is not None:
                latest_codes += " AND latest.metric_code < %s"
                released_codes += " AND released.metric_code < %s"
                code_params += (high,)
            pieces.append((latest_codes, released_codes, code_params))
        if len(ranges) > 1:
            pieces.append((" AND latest.metric_code IS NULL", "", ()))
        evidence: list[str] = []
        total = 0
        for latest_codes, released_codes, code_params in pieces:
            # The latest side's bounds come first in the statement, the
            # partition's inside NOT EXISTS: parameters in that order.
            latest_params = code_params
            released_params = code_params if released_codes else ()
            found, count = _offenders(
                cursor,
                f"""
                SELECT latest.metric_code, latest.vintage_year
                  FROM gold_census.mv_acs_latest AS latest
                 WHERE latest.dataset_code = ANY(%s)
                   AND {latest_years}{latest_codes}
                   AND NOT EXISTS (
                           SELECT 1
                             FROM {relation} AS released
                            WHERE released.geo_id = latest.geo_id
                              AND released.metric_code = latest.metric_code
                              AND released.observation_date = latest.observation_date
                              AND released.estimate_value
                                  IS NOT DISTINCT FROM latest.estimate_value{released_codes}{probe_fence}
                       )
                """,
                order_by="1, 2",
                params=(
                    list(ACS_SERVED_DATASETS),
                    *years_params,
                    *latest_params,
                    *released_params,
                ),
            )
            total += count
            evidence.extend(found[: max(0, EVIDENCE_LIMIT - len(evidence))])
        measured["gold_census.v_metric_latest_by_geo"] = (evidence, total)
        for name, value in previous_settings.items():
            cursor.execute("SELECT set_config(%s, %s, true)", (name, value))
            cursor.fetchone()

    # Unpublished: every served metric code is one the publisher exports. The
    # served codes are read by a loose index scan -- one descent of an index
    # led by metric_code per distinct code -- instead of DISTINCT over every
    # row. The publisher's keys are read from what `gold_census.metric_publisher`
    # selects FROM (one row per dim_acs_variable dataset and variable, through
    # a NOT NULL foreign key to dim_acs_table); the view's LEFT JOIN to an
    # aggregate over all of mv_acs_latest only adds grains and filters nothing,
    # and evaluating it cost a full read of the latest relation per run.
    if "gold_census.metric_publisher" in arms:
        measured["gold_census.metric_publisher"] = _offenders(
            cursor,
            f"""
            WITH RECURSIVE codes(metric_code) AS (
                    SELECT MIN(metric_code) FROM {relation}
                    UNION ALL
                    SELECT (SELECT MIN(next.metric_code)
                              FROM {relation} AS next
                             WHERE next.metric_code > codes.metric_code)
                      FROM codes
                     WHERE codes.metric_code IS NOT NULL
                 ),
                 served AS (
                    SELECT metric_code FROM codes WHERE metric_code IS NOT NULL
                    UNION ALL
                    SELECT NULL::TEXT
                     WHERE EXISTS (SELECT 1 FROM {relation} WHERE metric_code IS NULL)
                 )
            SELECT served.metric_code
              FROM served
             WHERE NOT EXISTS (
                       SELECT 1
                         FROM gold_census.dim_acs_variable AS exported
                         JOIN gold_census.dim_acs_table USING (acs_table_sk)
                        WHERE 'CENSUS_ACS:' || exported.dataset_code || ':'
                              || exported.variable_code = served.metric_code
                   )
            """,
            order_by="1",
        )
    return measured


@commits_each_outcome
def acs_contract_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> Iterator[RuleOutcome]:
    """DQ-ACS-007 -- the served views carry the published fact, unaltered.

    Grouped by `(metric_code, vintage)` rather than compared row by row. The
    first implementation of this rule asked, per served row, whether a
    published fact existed with the same value, matching on a composed metric
    code and a computed date. Those are expressions on the silver side, so no
    index served them and every probe scanned the fact table: it passed on the
    fixture warehouse and timed out after fifty minutes against 99,783,997
    real rows.

    Two grouped scans answer the same question. A row the warehouse does not
    hold changes its group's count; a value the serving layer altered changes
    its group's digest; a metric code derived wrongly produces a served group
    with no published counterpart. What is given up is the identity of the
    offending row -- evidence names the group -- and for a BLOCK rule whose
    job is to refuse certification, the group is enough to act on.

    A group whose silver rows moved after the last refresh is exempt, for the
    reason the FRED rule states: ETL-037 advances `ingested_at` only when a
    row's content changed, so a revision inside that window is a served value
    the next refresh will replace rather than one the serving layer invented.
    A source with no `control.serving_refresh_state` row is read strictly.

    **Measured one release partition at a time, and only where something
    changed.** After the history loads the served relation held 1.19 billion
    rows (1.18 TB) and the whole-relation form read two to three terabytes
    for one weekly rule: its superseded probe alone ran past 41 minutes. Each
    partition now carries a fingerprint (`_acs_relation_fingerprint`) as its
    `source_watermark`; a scheduled run re-measures a partition whose
    fingerprint differs from its newest result, or whose newest result was
    not a pass, and carries the pass forward otherwise, naming the run that
    measured it. The monthly sweep and a release certification re-measure
    every partition, as does a scope carrying ``full_sweep: true``.

    What the incremental run cannot see, and the full sweep exists for: a
    silver row deleted, or changed without its `ingested_at` advancing,
    beneath an unchanged served partition; a dimension row removed beneath
    one; and a latest row rewritten by a refresh of the latest relation alone.
    A silver revision made through ETL-037 needs no re-measurement -- it is
    exempt until the refresh, and the refresh writes the partition.

    **Yielded one partition at a time.** Under the scheduled DAG
    (`commit_progress`) the runner commits each outcome as it arrives, so a
    full sweep -- hours over every vintage -- shows its finished partitions
    in `control.data_quality_result` while it runs, and keeps them if the
    run is stopped. A partition that times out is rolled back alone and named
    in the `PartialRuleResult` raised at the end.
    """
    cadence = str(scope.get("cadence") or "")
    full_sweep = bool(scope.get("full_sweep")) or (
        cadence in ACS_CONFORMANCE_FULL_SWEEP_CADENCES
    )

    # EXISTS, not COUNT(*): counting 1.19B rows to learn that there is one was
    # itself a scan of the largest relation in the warehouse.
    if not _count(
        cursor,
        "SELECT EXISTS (SELECT 1 FROM gold_census.rpt_acs_observations)",
    ):
        for name in _ACS_CONFORMANCE_OBJECTS:
            yield RuleOutcome(name, "not_applicable")
        return

    partitions = _acs_served_partitions(cursor)
    previous = {} if full_sweep else _acs_previous_conformance(cursor)
    cursor.execute("SELECT 'gold_census.dim_acs_variable'::REGCLASS::OID::BIGINT")
    dimension_oid = int(cursor.fetchone()[0])
    dimension = _acs_relation_fingerprint(
        cursor, "gold_census.dim_acs_variable", dimension_oid
    )

    timed_out: list[str] = []
    for partition in partitions:
        served = _acs_relation_fingerprint(cursor, partition.relation, partition.oid)
        watermarks = {
            "gold_census.fact_observation": f"v{ACS_CONFORMANCE_VERSION}|{served}",
            "gold_census.v_metric_latest_by_geo": f"v{ACS_CONFORMANCE_VERSION}|{served}",
            # The publisher arm also reads the variable dimension, so a
            # metadata reload re-measures it -- a loose index scan per
            # partition, cheap -- without re-measuring the other two.
            "gold_census.metric_publisher": (
                f"v{ACS_CONFORMANCE_VERSION}|{served}|dimension:{dimension}"
            ),
        }
        carried = {
            name: previous[(name, partition.key)][2]
            for name in _ACS_CONFORMANCE_OBJECTS
            if (name, partition.key) in previous
            and previous[(name, partition.key)][0] == "pass"
            and previous[(name, partition.key)][1] == watermarks[name]
        }
        arms = frozenset(_ACS_CONFORMANCE_OBJECTS) - set(carried)
        measured: dict[str, tuple[list[str], int]] = {}
        if arms:
            # Each partition under its own savepoint: one whose statement hits
            # the runner's timeout is left unrecorded (so the next run measures
            # it again) while every other partition's result is kept and
            # carried. Rolling back to it also restores enable_nestloop.
            cursor.execute("SAVEPOINT dq_acs_007_partition")
            try:
                measured = _acs_measure_partition(cursor, partition, partitions, arms)
            except Exception as error:
                if getattr(error, "pgcode", None) != _QUERY_CANCELED:
                    raise
                cursor.execute("ROLLBACK TO SAVEPOINT dq_acs_007_partition")
                timed_out.append(partition.key)
                continue
            cursor.execute("RELEASE SAVEPOINT dq_acs_007_partition")
        for name in _ACS_CONFORMANCE_OBJECTS:
            detail: dict[str, Any] = {
                "relation": partition.relation,
                "cadence": cadence,
                "full_sweep": full_sweep,
            }
            if name in carried:
                detail["measured"] = False
                detail["verified_by_quality_run_id"] = carried[name]
                yield (
                    RuleOutcome(
                        name,
                        "pass",
                        partition_key=partition.key,
                        partition_detail=detail,
                        observed_count=0,
                        expected_count=0,
                        source_watermark=watermarks[name],
                    )
                )
                continue
            offenders, total = measured[name]
            detail["measured"] = True
            yield (
                RuleOutcome(
                    name,
                    "fail" if offenders else "pass",
                    partition_key=partition.key,
                    partition_detail=detail,
                    observed_count=total,
                    expected_count=0,
                    source_watermark=watermarks[name],
                    evidence=offenders[:EVIDENCE_LIMIT],
                )
            )
    if timed_out:
        raise PartialRuleResult(
            f"partition(s) {', '.join(timed_out)} hit the statement timeout and "
            "were not measured; every other partition's result is recorded",
            (),
        )


def bls_contract_conformance(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BLS-007 -- the served views carry the published fact, unaltered.

    The ACS rule's shape against BLS's identity. A BLS metric code is the
    series except where a measure-identified programme publishes one metric
    across every geography it covers, so the published side reads
    `gold_bls.dim_bls_measure` -- the mapping the refresh itself uses rather
    than a restatement of its rule -- and groups by the code that mapping
    produces.
    """
    del scope
    total = _count(cursor, "SELECT COUNT(*) FROM gold_bls.rpt_bls_observations")
    if total == 0:
        return [
            RuleOutcome("gold_bls.fact_observation", "not_applicable"),
            RuleOutcome("gold_bls.v_metric_latest_by_geo", "not_applicable"),
            RuleOutcome("gold_bls.metric_publisher", "not_applicable"),
        ]

    served_sql = f"""
        SELECT metric_code,
               EXTRACT(YEAR FROM observation_date)::INT AS vintage,
               COUNT(*) AS rows,
               {_GROUP_DIGEST.format(column="value")} AS digest
          FROM gold_bls.rpt_bls_observations
         GROUP BY 1, 2
    """
    published_sql = f"""
        SELECT COALESCE('BLS:' || m.metric_key, 'BLS:' || s.series_id) AS metric_code,
               s.year AS vintage,
               COUNT(*) AS rows,
               {_GROUP_DIGEST.format(column="s.value")} AS digest,
               MAX(s.ingested_at) > COALESCE(
                   MIN(r.last_silver_ingested_at), 'infinity'::TIMESTAMPTZ
               ) AS moved
          FROM silver_bls.fact_labor_statistics s
          LEFT JOIN gold_bls.dim_bls_measure m
                 ON m.program_code = UPPER(s.program)
                AND m.measure_code = s.measure_code
          LEFT JOIN control.serving_refresh_state r ON r.source_code = 'BLS'
         WHERE s.series_id IS NOT NULL
           AND s.series_id <> ''
           -- The annual average (`M13`) is a provider fact the serving view
           -- deliberately does not serve as a month; it is published through
           -- `gold_bls.provider_annual_average` and reconciled by DQ-BLS-008.
           -- Counted here it adds a thirteenth row to every series-year BLS
           -- averages, so every such group reads as unbacked.
           AND s.period <> 'M13'
         GROUP BY 1, 2
    """
    unbacked, unbacked_total = _conformance_offenders(
        cursor, served_sql=served_sql, published_sql=published_sql
    )

    superseded, superseded_total = _offenders(
        cursor,
        """
        SELECT latest.metric_code, latest.observation_date
          FROM gold_bls.mv_bls_latest AS latest
         WHERE NOT EXISTS (
                   SELECT 1
                     FROM gold_bls.rpt_bls_observations AS released
                    WHERE released.geo_id = latest.geo_id
                      AND released.metric_code = latest.metric_code
                      AND released.observation_date = latest.observation_date
                      AND released.value IS NOT DISTINCT FROM latest.value
               )
        """,
        order_by="1, 2",
    )

    unpublished, unpublished_total = _offenders(
        cursor,
        """
        SELECT served.metric_code
          FROM (
                SELECT DISTINCT metric_code
                  FROM gold_bls.rpt_bls_observations
               ) AS served
         WHERE NOT EXISTS (
                   SELECT 1
                     FROM gold_bls.metric_publisher AS exported
                    WHERE 'BLS:' || exported.source_object_key
                          = served.metric_code
               )
        """,
        order_by="1",
    )

    return [
        RuleOutcome(
            "gold_bls.fact_observation",
            "fail" if unbacked else "pass",
            observed_count=unbacked_total,
            expected_count=0,
            evidence=unbacked[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_bls.v_metric_latest_by_geo",
            "fail" if superseded else "pass",
            observed_count=superseded_total,
            expected_count=0,
            evidence=superseded[:EVIDENCE_LIMIT],
        ),
        RuleOutcome(
            "gold_bls.metric_publisher",
            "fail" if unpublished else "pass",
            observed_count=unpublished_total,
            expected_count=0,
            evidence=unpublished[:EVIDENCE_LIMIT],
        ),
    ]


def bls_derived_annual_reconciliation(
    cursor: Any, scope: Mapping[str, Any]
) -> list[RuleOutcome]:
    """DQ-BLS-008 -- a derived year agrees with BLS's own annual average.

    Only complete derived years are compared, and only where BLS published an
    annual average for the same series and geography: everywhere else there is
    nothing to reconcile, which is the common case for seasonally adjusted
    series, which BLS publishes no annual average for.

    The tolerance is one unit in the last place BLS published the annual
    average to, read from its own text. That precision is not one number: CPI
    indexes before 2007 carry one decimal (130.7 for CPI-U 1990, whose twelve
    published months average 130.658), current ones three, and CES
    employment one. Two roundings sit between the sides, each worth half a
    unit: BLS averages its unrounded months and rounds the average, while the
    derived year averages the months as BLS rounded them for publication. So
    a CPI-U year published as 218.1 can sit 0.05 or a little more from the
    mean of its published months without either side being wrong. A
    difference larger than those two roundings is still a finding.

    The rule's severity is WARN, so a disagreement is recorded as ``warn``
    for review, never as a ``fail``.
    """
    del scope
    compared = _count(
        cursor,
        """
        SELECT COUNT(*)
          FROM gold_bls.derived_calendar_rollup AS derived
          JOIN gold_bls.provider_annual_average AS provider
            ON 'BLS:' || provider.series_id = derived.metric_code
           AND provider.geo_id IS NOT DISTINCT FROM derived.geo_id
           AND provider.period_start = derived.window_start
         WHERE derived.grain = 'year'
           AND derived.value IS NOT NULL
           AND provider.value IS NOT NULL
        """,
    )
    if compared == 0:
        return [RuleOutcome("gold_bls.derived_calendar_rollup", "not_applicable")]
    disagreements, total = _offenders(
        cursor,
        """
        SELECT derived.metric_code, derived.geo_id, derived.window_start,
               derived.value AS derived_value, provider.value AS provider_value
          FROM gold_bls.derived_calendar_rollup AS derived
          JOIN gold_bls.provider_annual_average AS provider
            ON 'BLS:' || provider.series_id = derived.metric_code
           AND provider.geo_id IS NOT DISTINCT FROM derived.geo_id
           AND provider.period_start = derived.window_start
         WHERE derived.grain = 'year'
           AND derived.value IS NOT NULL
           AND provider.value IS NOT NULL
           AND ABS(derived.value - provider.value) > GREATEST(
                   POWER(10::NUMERIC, -COALESCE(
                       LENGTH(SUBSTRING(provider.source_value
                                        FROM '^-?[0-9]*[.]([0-9]+)$')),
                       0
                   )),
                   ABS(provider.value) * 0.000001
               )
        """,
        order_by="1, 2, 3",
    )
    return [
        RuleOutcome(
            "gold_bls.derived_calendar_rollup",
            "warn" if disagreements else "pass",
            observed_count=total,
            expected_count=0,
            evidence=disagreements[:EVIDENCE_LIMIT],
        )
    ]


SOURCE_EXECUTORS: Mapping[str, RuleExecutor] = {
    "DQ-ACS-002": acs_slice_reconciliation,
    "DQ-ACS-004": acs_published_row_resolution,
    "DQ-ACS-007": acs_contract_conformance,
    "DQ-BLS-002": bls_chunk_reconciliation,
    "DQ-BLS-004": bls_geography_accountability,
    "DQ-BLS-007": bls_contract_conformance,
    "DQ-BLS-008": bls_derived_annual_reconciliation,
    "DQ-BLS-009": bls_bimonthly_cadence,
    "DQ-BLS-010": bls_list_freshness,
    "DQ-BLS-011": bls_value_exactness,
    "DQ-FRED-002": fred_slice_reconciliation,
    "DQ-FRED-003": fred_missing_marker_and_series_ownership,
    "DQ-FRED-004": fred_observation_dates_within_the_published_range,
    "DQ-FRED-007": fred_contract_conformance,
    "DQ-FRED-008": fred_value_exactness,
    "DQ-PEP-002": pep_release_completeness,
    "DQ-PEP-003": pep_registry_reconciliation,
    "DQ-PEP-004": pep_sentinel_conformance,
    "DQ-CDC-002": cdc_watermark_monotonicity,
    "DQ-CDC-004": cdc_suppression_conformance,
    "DQ-CDC-007": cdc_publisher_export_conformance,
    "DQ-FBI-002": fbi_participation_coverage,
    "DQ-FBI-003": fbi_reported_vs_absent,
    "DQ-FBI-004": fbi_aggregation_boundary,
    "DQ-FBI-010": fbi_county_agency_rate_agreement,
    "DQ-FBI-011": fbi_return_a_matches_cde,
    "DQ-FBI-014": fbi_county_agency_rate_is_current,
    "DQ-FBI-015": fbi_fact_source_rows,
    "DQ-FBI-016": fbi_return_a_agencies_add_up,
    "DQ-NASS-002": nass_slice_ledger,
    "DQ-NASS-003": nass_suppression_vocabulary,
    "DQ-ERS-002": ers_file_reconciliation,
    "DQ-ERS-004": ers_county_coverage,
    "DQ-NCES-002": ccd_file_reconciliation,
    "DQ-NCES-004": ccd_placement_and_plausibility,
    "DQ-HPI-002": hpi_file_reconciliation,
    "DQ-HPI-004": hpi_index_plausibility,
    "DQ-HUD-002": hud_file_reconciliation,
    "DQ-HUD-004": hud_value_plausibility,
    "DQ-FEMA-002": fema_run_reconciliation,
    "DQ-FEMA-004": fema_value_and_geography,
    "DQ-GOVFIN-003": govfin_slice_reconciliation,
    "DQ-GOVFIN-004": govfin_unit_totals,
    "DQ-ELEC-002": elections_run_reconciliation,
    "DQ-ELEC-003": elections_seat_overlap,
    "DQ-ELEC-004": elections_totals_and_geography,
    "DQ-ELEC-005": elections_lean_group_arithmetic,
    "DQ-ELEC-006": elections_governor_fiscal_arithmetic,
    "DQ-ELEC-007": elections_county_history_agreement,
    "DQ-ELEC-008": elections_house_district_coverage,
    "DQ-ELEC-009": elections_precinct_states_held_back,
    "DQ-FCC-002": bdc_read_reconciliation,
    "DQ-FCC-004": bdc_tier_order_and_geography,
    "DQ-AQS-002": aqs_file_reconciliation,
    "DQ-AQS-004": aqs_value_and_geography,
    "DQ-NOAA-002": normals_file_reconciliation,
    "DQ-NOAA-004": normals_value_and_geography,
    "DQ-CLIMDIV-002": climdiv_file_reconciliation,
    "DQ-CLIMDIV-004": climdiv_value_range,
    "DQ-TREASURY-002": treasury_mts_page_reconciliation,
    "DQ-TREASURY-004": treasury_mts_function_total,
    "DQ-CMSLTC-003": cms_ltc_unplaced_facilities,
    "DQ-IPEDS-003": nces_ipeds_point_outside_county,
    "DQ-HHS-003": hhs_unplaced_hospitals,
    "DQ-COVID-003": cdc_covid_set_aside_records,
    "DQ-ILINET-003": cdc_ilinet_set_aside_rows,
    "DQ-VEH-003": vehicle_registrations_set_aside,
    "DQ-RELIGION-003": religion_census_set_aside,
    "DQ-MEPS-003": ahrq_meps_ic_file_reconciliation,
    "DQ-MEPS-004": ahrq_meps_ic_share_agreement,
    "DQ-ATUS-003": bls_atus_request_reconciliation,
    "DQ-ATUS-004": bls_atus_series_titles,
    "DQ-HHDC-003": nyfed_hhdc_file_reconciliation,
    "DQ-HHDC-004": nyfed_hhdc_parts_agreement,
    "DQ-INJURY-003": cdc_injury_deaths_read_reconciliation,
    "DQ-INJURY-004": cdc_injury_deaths_unplaced,
    "DQ-INJURY-005": cdc_injury_deaths_parts_within_totals,
    "DQ-MARKET-003": cms_marketplace_file_reconciliation,
    "DQ-MARKET-004": cms_marketplace_unplaced_counties,
    "DQ-DECENNIAL-003": decennial_part_sums,
    "DQ-DECENNIAL-004": decennial_tract_county_sums,
    "DQ-USASPENDING-002": usaspending_request_reconciliation,
    "DQ-USASPENDING-004": usaspending_group_total,
    "DQ-STORM-002": storm_events_file_reconciliation,
    "DQ-STORM-004": storm_events_era_types,
    "DQ-LODES-002": lodes_slice_reconciliation,
    "DQ-LODES-004": lodes_od_workplace_agreement,
    "DQ-LODES-005": lodes_served_sums,
    "DQ-LODES-006": lodes_year_coverage,
    "DQ-LODES-007": lodes_state_jobs_continuity,
    "DQ-BEA-002": bea_table_reconciliation,
    "DQ-QCEW-002": qcew_slice_reconciliation,
    "DQ-BEA-005": bea_price_parity_reference,
    "DQ-BEA-006": bea_component_sums,
    "DQ-BEA-007": bea_transfer_total_agreement,
    "DQ-EIA-002": eia_read_reconciliation,
    "DQ-EIA-005": eia_outside_survey_season,
    "DQ-CBP-002": cbp_file_reconciliation,
    "DQ-CBP-004": cbp_sector_sum,
    "DQ-REF-003": reference_resolution_accounting,
    "DQ-REF-005": current_geography_projection,
    "DQ-GLOSSARY-001": publisher_registry_reconciliation,
    "DQ-BPS-002": bps_file_reconciliation,
    "DQ-IRS-002": irs_migration_file_reconciliation,
    "DQ-IRS-004": irs_migration_total_reconciliation,
    "DQ-SOI-002": irs_soi_file_reconciliation,
    "DQ-SOI-003": irs_soi_county_sum,
    "DQ-SOI-004": irs_soi_band_sum,
}
