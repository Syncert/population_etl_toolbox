"""The warehouse quality inventory: every object, its contract, and its rules.

DQ-001 makes the quality scope executable rather than prose. Each relation the
warehouse manifest creates is declared here with its layer, owning source,
grain, upstream lineage, expected-scope method, cadence, and valid empty
behavior. Each quality rule carries a stable id, one severity, one dimension,
and the objects it evaluates. ``validate_inventory`` enforces the acceptance
criterion: every published object has an owner, a declared grain, an
expected-scope method, and at least one deterministic integrity rule.

The catalog is deliberately data, not reflection: reading the live database
would make the expected scope depend on what happens to exist, which is the
failure mode this plan exists to detect.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, Mapping

#: Storage layers, ordered from provider payload to public serving surface.
LAYERS: tuple[str, ...] = (
    "raw",
    "control",
    "silver",
    "reference",
    "gold",
    "publisher",
    "serving",
    "glossary",
)

#: Layers whose objects are published contracts: they feed the glossary, the
#: API, or downstream consumers, so each must carry a deterministic rule.
PUBLISHED_LAYERS: frozenset[str] = frozenset(
    {"gold", "publisher", "serving", "glossary"}
)

#: Rule severities and their publication behavior (see the plan's table).
SEVERITIES: tuple[str, ...] = ("BLOCK", "QUARANTINE", "WARN", "INFO")

#: Quality dimensions from the plan; "plausibility" is the only
#: non-deterministic dimension and never satisfies the deterministic-rule
#: requirement on its own.
DIMENSIONS: tuple[str, ...] = (
    "capture_integrity",
    "completeness",
    "conformance",
    "uniqueness",
    "referential_integrity",
    "temporal_integrity",
    "freshness",
    "revision_integrity",
    "reconciliation",
    "plausibility",
)

#: Source owners. ``SHARED`` owns cross-source foundation and glossary objects.
SOURCES: tuple[str, ...] = (
    "SHARED",
    "CENSUS_ACS",
    "BLS",
    "FRED",
    "CENSUS_PEP",
    "CDC",
    "FBI_UCR",
    "USDA_NASS",
    "USDA_ERS",
    "NCES_CCD",
    "FHFA_HPI",
    "HUD_FMR_IL",
    "FEMA_NRI",
    "ELECTIONS",
    "FCC_BDC",
    "EPA_AQS",
    "NOAA_NORMALS",
    "NOAA_CLIMDIV",
    "TREASURY_MTS",
    "USASPENDING",
    "NOAA_STORM_EVENTS",
    "CENSUS_LODES",
    "CENSUS_CBP",
    "IRS_MIGRATION",
    "IRS_SOI",
    "CENSUS_SAIPE_SAHIE",
    "CENSUS_DECENNIAL",
    "CMS_LTC",
    "NCES_IPEDS",
    "HHS_HOSPITAL_CAPACITY",
    "CDC_COVID_CASES",
    "CDC_ILINET",
    "VEHICLE_REGISTRATIONS",
    "RELIGION_CENSUS",
    "CMS_MARKETPLACE",
    "AHRQ_MEPS_IC",
    "BLS_ATUS",
    "NYFED_HHDC",
    "CDC_INJURY_DEATHS",
    "CENSUS_GOVFIN",
    "CENSUS_BPS",
    "BLS_QCEW",
    "BEA",
    "EIA",
    "DOL_CHILDCARE",
)

RULE_ID_PATTERN = re.compile(r"\ADQ-[A-Z]+-\d{3}\Z")

OBJECT_NAME_PATTERN = re.compile(r"\A[a-z_]+\.[a-z_0-9]+\Z")


class QualityInventoryError(ValueError):
    """Raised when the inventory contradicts itself and cannot be trusted."""


@dataclass(frozen=True, slots=True)
class WarehouseObject:
    """One warehouse relation and its declared quality contract."""

    name: str
    layer: str
    source: str
    grain: tuple[str, ...]
    lineage: tuple[str, ...]
    scope_method: str
    cadence: str
    empty_behavior: str

    def __post_init__(self) -> None:
        if not OBJECT_NAME_PATTERN.match(self.name):
            raise QualityInventoryError(
                f"Object name '{self.name}' must be schema-qualified lowercase."
            )
        if self.layer not in LAYERS:
            raise QualityInventoryError(f"{self.name}: unknown layer '{self.layer}'.")
        if self.source not in SOURCES:
            raise QualityInventoryError(f"{self.name}: unknown source '{self.source}'.")
        if not self.grain:
            raise QualityInventoryError(
                f"{self.name}: an object without a declared grain cannot be "
                "checked for uniqueness or reconciled across layers."
            )
        if not self.scope_method:
            raise QualityInventoryError(
                f"{self.name}: expected-scope method must be declared."
            )
        if not self.cadence:
            raise QualityInventoryError(f"{self.name}: cadence must be declared.")
        if not self.empty_behavior:
            raise QualityInventoryError(
                f"{self.name}: valid empty behavior must be declared."
            )


#: What actually happens when a rule is due.
#:
#: `automated` -- an executor runs it and writes evidence.
#: `enforced` -- no executor, because the warehouse itself refuses the
#: violation *entirely*: the rule declares `enforced_grains`, and every one
#: of them is a unique constraint or unique index in shipped DDL. Stronger
#: than a measurement, which reports a violation after the fact; weaker in
#: one respect, which the note has to say -- a constraint produces no
#: evidence row, so a certification cannot cite it. A rule the warehouse
#: refuses only in part declares its grains too and stays `unimplemented`,
#: with the note saying which part is left (DQ-015).
#: `manual` -- no executor; a named operator procedure covers it, and the note
#: names that procedure.
#: `unimplemented` -- declared, and nothing runs it or stands in for it. The
#: note says what implementing it would have to read.
#:
#: The last two words exist because the first would have forced a false claim.
#: DQ-001 assigned 64 rule identities and severities ahead of their
#: implementations, 20 executors exist, and calling the other 44 "manual"
#: would assert a review nobody performs (DQ-012). `enforced` is the other
#: half of that accounting: seven of those 44 were reported as "nothing runs
#: it" while the database refused the violation at write time, which overstates
#: the risk exactly as "manual" would have understated it. The inventory's job
#: is to say what is true, including when the answer is "nothing".
AUTOMATION_STATES: tuple[str, ...] = (
    "automated",
    "enforced",
    "manual",
    "unimplemented",
)


#: The constraint kinds a rule may cite as enforcement. Each is something the
#: warehouse refuses at write time; a rule whose violation is only *measured*
#: afterwards is not enforced and says so with an executor instead.
ENFORCED_GRAIN_KINDS: tuple[str, ...] = ("unique", "foreign_key", "check")


@dataclass(frozen=True, slots=True)
class EnforcedGrain:
    """One relation whose grain the warehouse itself refuses to violate.

    ``columns`` is the grain as a reader would say it, not an index
    definition: a serving relation's unique index wraps a nullable key column
    in ``COALESCE(column, '')`` so that rows without one are still deduped,
    and that is a NULL-handling detail of the same grain. The check that reads
    these (``tests/integration/database``) resolves each key element to the
    column it references and refuses an element that is anything but a bare
    column or a ``COALESCE`` over one, so a functional index on something else
    cannot stand in for the declared grain.
    """

    relation: str
    columns: tuple[str, ...]
    #: Which kind of constraint refuses the violation. `unique` is the default
    #: so every declaration written before this existed still reads the same.
    #:
    #: The three are not interchangeable and the proof reads each differently:
    #: a unique key is matched by its resolved columns, a foreign key by its
    #: columns *and* its target, and a check by name -- because a check's
    #: expression is prose to this model and only the database knows whether
    #: it holds.
    kind: str = "unique"
    #: Required for a `check`, whose only stable handle is its name. Optional
    #: elsewhere, where it narrows the match to one named constraint.
    constraint_name: str = ""
    #: The relation a `foreign_key` points at. A foreign key that refuses an
    #: unresolvable row only refuses it *into something*, and a grain that did
    #: not say what would be satisfied by a key pointing anywhere.
    references: str = ""
    referenced_columns: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not OBJECT_NAME_PATTERN.match(self.relation):
            raise QualityInventoryError(
                f"Enforced grain relation '{self.relation}' must be schema-qualified."
            )
        if not self.columns:
            raise QualityInventoryError(
                f"{self.relation}: an enforced grain must name its columns."
            )
        if len(set(self.columns)) != len(self.columns):
            raise QualityInventoryError(
                f"{self.relation}: a column appears twice in the declared grain."
            )
        if self.kind not in ENFORCED_GRAIN_KINDS:
            raise QualityInventoryError(
                f"{self.relation}: unknown enforced grain kind '{self.kind}'; "
                f"expected one of {', '.join(ENFORCED_GRAIN_KINDS)}."
            )
        if self.kind == "check" and not self.constraint_name:
            raise QualityInventoryError(
                f"{self.relation}: a check grain must name its constraint, "
                "because a check is matched by name rather than by columns."
            )
        if self.kind == "foreign_key" and not self.references:
            raise QualityInventoryError(
                f"{self.relation}: a foreign key grain must name the relation "
                "it references, or it claims only that some key exists."
            )
        if self.kind != "foreign_key" and (self.references or self.referenced_columns):
            raise QualityInventoryError(
                f"{self.relation}: only a foreign key grain references another "
                "relation."
            )
        if self.references and not OBJECT_NAME_PATTERN.match(self.references):
            raise QualityInventoryError(
                f"{self.relation}: referenced relation '{self.references}' "
                "must be schema-qualified."
            )


@dataclass(frozen=True, slots=True)
class QualityRule:
    """One declared rule: a stable id, one severity, one dimension."""

    rule_id: str
    severity: str
    dimension: str
    summary: str
    objects: tuple[str, ...]
    #: Defaults to `automated`, and the guard in `tests/unit/quality` fails any
    #: rule that claims it without a registered executor -- so the default
    #: cannot quietly overstate coverage for a rule added later.
    automation: str = "automated"
    #: Required unless automated: what covers the rule instead, or what
    #: implementing it would take.
    automation_note: str = ""
    #: Where the warehouse refuses the violation.
    #:
    #: `enforced_grains` says what the warehouse refuses; `automation` says
    #: whether that covers the whole rule. An `enforced` rule must declare at
    #: least one, and an `unimplemented` one may -- DQ-SHARED-006 is the case
    #: that needed it: two of its three claims are constraints
    #: (`data_quality_run_terminal_has_finish`,
    #: `data_quality_result_one_per_rule_object_partition`) and the third,
    #: that a stored result is never mutated, leaves no trace to measure
    #: because the relation carries no audit column. Declaring the grain gets
    #: the constraint *checked* against the warehouse rather than asserted in
    #: the note, which is what DQ-013 exists for; the state stays
    #: `unimplemented` because the rule is not wholly refused (DQ-015).
    #:
    #: An `automated` rule declares none: it has an executor, and a second
    #: answer to the same question is a contradiction waiting to be found.
    enforced_grains: tuple[EnforcedGrain, ...] = ()

    def __post_init__(self) -> None:
        if not RULE_ID_PATTERN.match(self.rule_id):
            raise QualityInventoryError(
                f"Rule id '{self.rule_id}' must match DQ-<GROUP>-<NNN>."
            )
        if self.automation not in AUTOMATION_STATES:
            raise QualityInventoryError(
                f"{self.rule_id}: unknown automation state "
                f"'{self.automation}'; expected one of "
                f"{', '.join(AUTOMATION_STATES)}."
            )
        if self.automation != "automated" and not self.automation_note:
            raise QualityInventoryError(
                f"{self.rule_id}: a rule that is not automated must say what "
                f"covers it instead."
            )
        if self.automation == "enforced" and not self.enforced_grains:
            raise QualityInventoryError(
                f"{self.rule_id}: an enforced rule must name the relations and "
                f"grains the warehouse refuses to violate."
            )
        if self.automation == "automated" and self.enforced_grains:
            raise QualityInventoryError(
                f"{self.rule_id}: an automated rule is measured by its "
                f"executor; a grain here would claim two answers to one "
                f"question."
            )
        declared = set(self.objects)
        outside = sorted(
            grain.relation
            for grain in self.enforced_grains
            if grain.relation not in declared
        )
        if outside:
            raise QualityInventoryError(
                f"{self.rule_id}: enforced grains name relations the rule does "
                f"not cover: {outside}."
            )
        if self.severity not in SEVERITIES:
            raise QualityInventoryError(
                f"{self.rule_id}: unknown severity '{self.severity}'."
            )
        if self.dimension not in DIMENSIONS:
            raise QualityInventoryError(
                f"{self.rule_id}: unknown dimension '{self.dimension}'."
            )
        if not self.summary:
            raise QualityInventoryError(f"{self.rule_id}: summary is required.")
        if not self.objects:
            raise QualityInventoryError(
                f"{self.rule_id}: a rule must evaluate at least one object."
            )

    @property
    def is_deterministic(self) -> bool:
        """Plausibility rules warn on judgement; every other dimension is exact."""
        return self.dimension != "plausibility"


def _obj(
    name: str,
    layer: str,
    source: str,
    grain: str,
    lineage: str = "",
    scope_method: str = "",
    cadence: str = "",
    empty_behavior: str = "",
) -> WarehouseObject:
    """Compact constructor: comma-separated grain and lineage strings."""
    return WarehouseObject(
        name=name,
        layer=layer,
        source=source,
        grain=tuple(part.strip() for part in grain.split(",") if part.strip()),
        lineage=tuple(part.strip() for part in lineage.split(",") if part.strip()),
        scope_method=scope_method,
        cadence=cadence,
        empty_behavior=empty_behavior,
    )


# ---------------------------------------------------------------------------
# Shared capture/control foundation.
# ---------------------------------------------------------------------------

_FOUNDATION = "sql/migrations/001_raw_capture_control_foundation.sql"

_SHARED_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "raw_capture.payload_blob",
        "raw",
        "SHARED",
        grain="payload_checksum",
        scope_method="content-addressed store; one row per distinct payload",
        cadence="per ingestion run",
        empty_behavior="empty only before the first capture of any source",
    ),
    _obj(
        "raw_capture.response_capture",
        "raw",
        "SHARED",
        grain="capture_id",
        lineage="raw_capture.payload_blob, control.ingestion_request",
        scope_method="one row per accepted provider response",
        cadence="per ingestion run",
        empty_behavior="empty only before the first capture of any source",
    ),
    _obj(
        "control.ingestion_run",
        "control",
        "SHARED",
        grain="run_id",
        scope_method="one row per orchestrated run",
        cadence="per ingestion run",
        empty_behavior="empty only on a fresh bootstrap",
    ),
    _obj(
        "control.ingestion_request",
        "control",
        "SHARED",
        grain="request_id",
        lineage="control.ingestion_run",
        scope_method="one row per planned provider request",
        cadence="per ingestion run",
        empty_behavior="empty only on a fresh bootstrap",
    ),
    _obj(
        "control.capture_quarantine",
        "control",
        "SHARED",
        grain="quarantine_id",
        lineage="control.ingestion_request",
        scope_method="one row per rejected capture; populated only on failure",
        cadence="per ingestion run",
        empty_behavior="empty when every capture was accepted",
    ),
    _obj(
        "control.schema_migration_state",
        "control",
        "SHARED",
        grain="component_name",
        scope_method="one row per manifest component",
        cadence="per bootstrap or migration",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "control.serving_refresh_state",
        "control",
        "SHARED",
        grain="source_code",
        scope_method="one row per source with serving refresh",
        cadence="per publication",
        empty_behavior="empty before the first serving refresh",
    ),
    _obj(
        "control.serving_refresh_chunk_state",
        "control",
        "SHARED",
        grain="source_code, chunk_start, chunk_end",
        lineage="control.serving_refresh_state",
        scope_method="one row per refresh chunk",
        cadence="per publication",
        empty_behavior="empty before the first chunked refresh",
    ),
    _obj(
        "control.publisher_ready_event",
        "control",
        "SHARED",
        grain="event_id",
        scope_method="one row per source publication event; unique per "
        "(source_code, publisher_contract_version, source_watermark)",
        cadence="per publication",
        empty_behavior="empty before the first publication",
    ),
    _obj(
        "control.data_quality_run",
        "control",
        "SHARED",
        grain="quality_run_id",
        lineage="control.ingestion_run, control.publisher_ready_event",
        scope_method="one row per quality assessment execution",
        cadence="per inline, scheduled, release, or manual assessment",
        empty_behavior="empty only before the first assessment",
    ),
    _obj(
        "control.data_quality_latest_result",
        "control",
        "SHARED",
        grain="rule_id, object_name, partition_key (latest evidence projection)",
        lineage="control.data_quality_result, control.data_quality_run",
        scope_method="latest result per rule/object/partition",
        cadence="per quality assessment",
        empty_behavior="empty only before the first assessment",
    ),
    _obj(
        "control.data_quality_source_status",
        "control",
        "SHARED",
        grain="source_code, quality_run_id (latest run per source)",
        lineage="control.data_quality_run, control.data_quality_result",
        scope_method="latest run summary per assessed source",
        cadence="per quality assessment",
        empty_behavior="empty only before the first assessment",
    ),
    _obj(
        "control.data_quality_result",
        "control",
        "SHARED",
        grain="result_id; unique per (quality_run_id, rule_id, object_name, "
        "partition_key)",
        lineage="control.data_quality_run, raw_capture.response_capture",
        scope_method="one row per rule and evaluated object/partition",
        cadence="per quality assessment",
        empty_behavior="empty only before the first assessment",
    ),
)

# ---------------------------------------------------------------------------
# Shared geography reference and time dimension.
# ---------------------------------------------------------------------------

_REFERENCE_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "silver_ref.dim_geo_type",
        "reference",
        "SHARED",
        grain="geo_type",
        scope_method="reviewed geography-type vocabulary",
        cadence="per geography reference load",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "silver_ref.dim_geo_entity",
        "reference",
        "SHARED",
        grain="geo_sk",
        lineage="silver_ref.dim_geo_type",
        scope_method="TIGER/reference load of configured geography levels",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.dim_geo_entity_version",
        "reference",
        "SHARED",
        grain="geo_sk, geography_vintage, attribute_checksum",
        lineage="silver_ref.dim_geo_entity",
        scope_method="one row per entity attribute version",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.dim_geo_geometry_version",
        "reference",
        "SHARED",
        grain="geo_sk, boundary_vintage, geometry_source, resolution, geometry_checksum",
        lineage="silver_ref.dim_geo_entity",
        scope_method="one row per boundary geometry version",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.bridge_geo_relationship_version",
        "reference",
        "SHARED",
        grain="parent_geo_sk, related_geo_sk, relationship_type, geography_vintage",
        lineage="silver_ref.dim_geo_entity",
        scope_method="derived hierarchy and overlap relationships per vintage",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.tract_decade_crosswalk",
        "reference",
        "SHARED",
        grain="earlier_vintage, earlier_geo_sk, later_geo_sk",
        lineage="raw_capture.response_capture, silver_ref.dim_geo_entity",
        scope_method=(
            "one row per part of a 2000 or 2010 census tract lying in a tract "
            "of the next census, from the Bureau's relationship files"
        ),
        cadence="per tract relationship file release",
        empty_behavior="empty only before the decade tract references load",
    ),
    _obj(
        "silver_ref.geography_resolution",
        "reference",
        "SHARED",
        grain="provider_source, provider_dataset, source_geo_type, source_code, source_vintage",
        lineage="silver_ref.dim_geo_entity",
        scope_method="one row per provider geography mapping decision",
        cadence="per source ingestion",
        empty_behavior="empty before the first source resolution",
    ),
    _obj(
        "silver_ref.dim_geo",
        "reference",
        "SHARED",
        grain="geo_sk (projection of dim_geo_entity and versions)",
        lineage="silver_ref.dim_geo_entity, silver_ref.dim_geo_entity_version",
        scope_method="view over the entity and version tables",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.dim_geo_current",
        "reference",
        "SHARED",
        grain="geo_sk (current version per entity)",
        lineage="silver_ref.dim_geo",
        scope_method="view selecting the current version per entity",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "silver_ref.dim_time",
        "reference",
        "SHARED",
        grain="time_sk; unique per calendar date",
        scope_method="generated calendar covering configured observation range",
        cadence="static after bootstrap",
        empty_behavior="never empty after bootstrap",
    ),
)

# ---------------------------------------------------------------------------
# Glossary and cross-source serving compatibility.
# ---------------------------------------------------------------------------

_GLOSSARY_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "gold_glossary.publisher_registry",
        "glossary",
        "SHARED",
        grain="source_code",
        scope_method="one row per harvested source publisher",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first harvest",
    ),
    _obj(
        "gold_glossary.publisher_harvest_state",
        "glossary",
        "SHARED",
        grain="source_code",
        lineage="gold_glossary.publisher_registry",
        scope_method="one row per source harvest watermark",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first harvest",
    ),
    _obj(
        "gold_glossary.dim_source_system",
        "glossary",
        "SHARED",
        grain="source_system_sk; unique per source_code",
        lineage="gold_glossary.publisher_registry",
        scope_method="one row per registered source",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first harvest",
    ),
    _obj(
        "gold_glossary.dim_metric_catalog",
        "glossary",
        "SHARED",
        grain="metric_catalog_sk; unique per metric_code and per "
        "(source_code, source_object_type, source_object_key)",
        lineage="gold_glossary.dim_source_system",
        scope_method="harvested from each source's measure_export",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first harvest",
    ),
    _obj(
        "gold_glossary.dim_geo_latest",
        "glossary",
        "SHARED",
        grain="geo_id",
        lineage="silver_ref.dim_geo_current",
        scope_method="latest resolved geography per geo_id",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "gold_glossary.dim_metric",
        "glossary",
        "SHARED",
        grain="metric_code (projection of dim_metric_catalog)",
        lineage="gold_glossary.dim_metric_catalog",
        scope_method="view over the metric catalog",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first harvest",
    ),
    _obj(
        "gold_glossary.dim_geography",
        "glossary",
        "SHARED",
        grain="geo_id (projection of dim_geo_latest)",
        lineage="gold_glossary.dim_geo_latest",
        scope_method="view over the latest geography dimension",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "gold_glossary.geo_relationship",
        "glossary",
        "SHARED",
        grain="geo_id, related_geo_id, relationship_type (newest vintage per "
        "parent and type)",
        lineage="silver_ref.bridge_geo_relationship_version, "
        "gold_glossary.dim_geo_latest",
        scope_method="view over the relationship bridge, current geographies only",
        cadence="per geography vintage",
        empty_behavior="empty only before the first reference load",
    ),
    _obj(
        "gold_glossary.geo_search",
        "glossary",
        "SHARED",
        grain="geo_id (current state, county, metro, place and ZCTA)",
        lineage="gold_glossary.dim_geography, gold_glossary.geo_relationship, "
        "gold_census.mv_acs_latest",
        scope_method="whole rebuild by gold_glossary.refresh_geo_search() in one "
        "transaction, after the geography projection refresh",
        cadence="daily, with glossary_reconciliation",
        empty_behavior="empty only before the first reconciliation run after the "
        "first reference load",
    ),
    _obj(
        "gold_glossary.tile_boundary_version",
        "glossary",
        "SHARED",
        grain="geo_id, boundary_vintage (PLACE and METRO boundaries, every vintage)",
        lineage="silver_ref.dim_geo_geometry_version, silver_ref.dim_geo_entity, "
        "silver_ref.dim_geo_entity_version",
        scope_method="incremental: gold_glossary.refresh_tile_boundaries() rewrites "
        "a boundary only when its checksum or attributes changed and removes one "
        "the reference no longer holds, after the geography projection refresh",
        cadence="daily, with glossary_reconciliation",
        empty_behavior="empty only before the first place or metro boundary load",
    ),
    _obj(
        "gold_glossary.geo_boundary",
        "glossary",
        "SHARED",
        grain="geo_id (current geographies with a boundary)",
        lineage="gold_glossary.dim_geo_latest",
        scope_method="view over the geography projection, current boundaries only",
        cadence="per geography vintage",
        empty_behavior="empty only before the first boundary load",
    ),
)

_LEGACY_SERVING_OBJECTS: tuple[WarehouseObject, ...] = tuple(
    _obj(
        f"gold.{view}",
        "serving",
        "SHARED",
        grain=grain,
        lineage=lineage,
        scope_method="legacy compatibility view over the glossary contract",
        cadence="follows its underlying contract objects",
        empty_behavior="empty only when the underlying contract is empty",
    )
    for view, grain, lineage in (
        (
            "dim_source_system",
            "source_system_sk (projection)",
            "gold_glossary.dim_source_system",
        ),
        (
            "dim_metric_catalog",
            "metric_catalog_sk (projection)",
            "gold_glossary.dim_metric_catalog",
        ),
        ("dim_metric", "metric_code (projection)", "gold_glossary.dim_metric"),
        ("dim_geo_latest", "geo_id (projection)", "gold_glossary.dim_geo_latest"),
        # Not a projection of the catalog: the tile layer's own relation,
        # filtered to the grains the boundary can draw (DB-053). It is here
        # because every relation the manifest creates must be an inventoried
        # object, and its lineage says which part of the catalog it carries.
        (
            "tile_boundary",
            "geo_id (STATE and COUNTY, current, with geometry)",
            "gold_glossary.dim_geo_latest",
        ),
        (
            "tile_tract",
            "geo_id (TRACT, current, with geometry)",
            "gold_glossary.dim_geo_latest",
        ),
        # What the place and metro tile layers hold per vintage
        # (tiles-places-and-metros); the tile functions read the same table.
        (
            "tile_layer_vintage",
            "geo_level, boundary_vintage (PLACE and METRO)",
            "gold_glossary.tile_boundary_version",
        ),
        ("dim_geography", "geo_id (projection)", "gold_glossary.dim_geography"),
        (
            "fact_observation",
            "metric_code, geo_id, period (union of source facts)",
            "gold_census.fact_observation, gold_bls.fact_observation, "
            "gold_fred.fact_observation",
        ),
        (
            "v_metric_latest_by_geo",
            "metric_code, geo_id (union of source latest views)",
            "gold_census.v_metric_latest_by_geo, gold_bls.v_metric_latest_by_geo, "
            "gold_fred.v_metric_latest_by_geo",
        ),
        (
            "v_metric_timeseries_by_geo",
            "metric_code, geo_id, period (union of source timeseries views)",
            "gold_census.v_metric_timeseries_by_geo, "
            "gold_bls.v_metric_timeseries_by_geo, "
            "gold_fred.v_metric_timeseries_by_geo",
        ),
        (
            "rpt_observation_dashboard",
            "metric_code, geo_id, period (projection)",
            "gold.fact_observation",
        ),
        (
            "mv_latest_dashboard",
            "metric_code, geo_id (projection)",
            "gold.v_metric_latest_by_geo",
        ),
    )
)

# ---------------------------------------------------------------------------
# Census ACS.
# ---------------------------------------------------------------------------

_ACS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.acs_ingestion_slices",
        "control",
        "CENSUS_ACS",
        grain="dataset, year, table_id, geo_level, state_fips (NULL-distinct)",
        lineage="control.ingestion_run",
        scope_method="configured dataset-years and geography slices",
        cadence="per ACS ingestion run",
        empty_behavior="empty only before the first ACS run",
    ),
    _obj(
        "raw_census.acs_datasets",
        "raw",
        "CENSUS_ACS",
        grain="dataset, year",
        scope_method="synchronized provider dataset metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "raw_census.acs_tables",
        "raw",
        "CENSUS_ACS",
        grain="dataset, table_id",
        lineage="raw_census.acs_datasets",
        scope_method="synchronized provider table metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "raw_census.acs_variables",
        "raw",
        "CENSUS_ACS",
        grain="dataset, year, variable_name",
        lineage="raw_census.acs_tables",
        scope_method="synchronized provider variable metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "silver_census.observation_revision",
        "silver",
        "CENSUS_ACS",
        grain="capture_id, source_row_index, source_column_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per ACS ingestion run",
        empty_behavior="empty only before the first ACS capture",
    ),
    _obj(
        "silver_census.transform_slice_state",
        "silver",
        "CENSUS_ACS",
        grain="year, slice_key",
        lineage="silver_census.observation_revision",
        scope_method="one row per transform slice, with the content it last finished against",
        cadence="per ACS silver transform",
        empty_behavior="empty before the first ACS silver transform",
    ),
    _obj(
        "silver_census.transform_checkpoint",
        "silver",
        "CENSUS_ACS",
        grain="resume_key, year, slice_key",
        lineage="silver_census.observation_revision",
        scope_method="one row per transform slice finished under an Airflow run",
        cadence="per ACS silver transform",
        empty_behavior="empty before the first DAG-driven ACS transform",
    ),
    _obj(
        "silver_census.fact_demographics",
        "silver",
        "CENSUS_ACS",
        grain="dataset, table_id, variable_code, geo_id, estimate_year",
        lineage="silver_census.observation_revision, silver_ref.geography_resolution",
        scope_method="configured dataset-years, variables, and geography slices",
        cadence="per ACS ingestion run",
        empty_behavior="source-confirmed ACS1 geographic absence is valid emptiness",
    ),
    _obj(
        "gold_census.dim_acs_table",
        "gold",
        "CENSUS_ACS",
        grain="acs_table_sk; unique per (dataset_code, vintage_year, table_id)",
        lineage="raw_census.acs_tables",
        scope_method="synchronized provider table metadata",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.dim_acs_variable",
        "gold",
        "CENSUS_ACS",
        grain="acs_variable_sk; unique per (dataset_code, vintage_year, variable_code)",
        lineage="raw_census.acs_variables",
        scope_method="synchronized provider variable metadata",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.fact_acs_observation",
        "gold",
        "CENSUS_ACS",
        grain="dataset_code, vintage_year, variable_code, geo_id",
        lineage="silver_census.fact_demographics, gold_census.dim_acs_variable",
        scope_method="published subset of the configured silver scope",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.rpt_acs_observations",
        "serving",
        "CENSUS_ACS",
        grain="dataset_code, vintage_year, variable_code, geo_id (unique index)",
        lineage="gold_census.fact_acs_observation",
        scope_method="projection of the published fact",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.mv_acs_latest",
        "serving",
        "CENSUS_ACS",
        grain="variable_code, geo_id (latest vintage; unique index)",
        lineage="gold_census.rpt_acs_observations",
        scope_method="latest-vintage projection",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.acs_tract_comparable",
        "serving",
        "CENSUS_ACS",
        grain="geo_id (2020 tract), observation_date, dataset_code, variable_code",
        lineage=("gold_census.rpt_acs_observations, silver_ref.tract_decade_crosswalk"),
        scope_method=(
            "derived: earlier-decade tract counts apportioned to 2020 tracts; "
            "count tables only"
        ),
        cadence="a view, current with its two inputs",
        empty_behavior="empty until the tract crosswalk is loaded",
    ),
    _obj(
        "gold_census.age_structure_summary",
        "serving",
        "CENSUS_ACS",
        grain="geo_id, dataset_code, vintage_year, observation_date (unique index)",
        lineage="gold_census.rpt_acs_observations",
        scope_method=(
            "derived (ADR-0013): broad age groups, dependency ratios and sex "
            "ratio per place and release from B01001/B01002, Bureau margins"
        ),
        cadence="per publication, a release at a time after the serving refresh",
        empty_behavior="empty until the first age summary build",
    ),
    _obj(
        "gold_census.age_structure_summary_build",
        "control",
        "CENSUS_ACS",
        grain="dataset_code, vintage_year (primary key)",
        lineage="gold_census.rpt_acs_observations",
        scope_method="the partition watermark each release's summary was built from",
        cadence="per age summary build",
        empty_behavior="empty until the first age summary build",
    ),
    _obj(
        "gold_census.tract_decade_change",
        "serving",
        "CENSUS_ACS",
        grain="earlier_vintage, earlier_geo_id, later_geo_id",
        lineage="silver_ref.tract_decade_crosswalk, silver_ref.dim_geo_entity",
        scope_method="reference: relationship-file parts by tract geo_id",
        cadence="a view, current with the tract crosswalk",
        empty_behavior="empty until the tract crosswalk is loaded",
    ),
    _obj(
        "gold_census.fact_observation",
        "serving",
        "CENSUS_ACS",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_census.fact_acs_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.v_metric_latest_by_geo",
        "serving",
        "CENSUS_ACS",
        grain="metric_code, geo_id (contract projection)",
        lineage="gold_census.mv_acs_latest",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.v_metric_timeseries_by_geo",
        "serving",
        "CENSUS_ACS",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_census.fact_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_census.metric_publisher",
        "publisher",
        "CENSUS_ACS",
        grain="metric_code (one row per published ACS metric)",
        lineage="gold_census.dim_acs_variable",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
)

# ---------------------------------------------------------------------------
# BLS.
# ---------------------------------------------------------------------------

_BLS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.bls_ingestion_slices",
        "control",
        "BLS",
        grain="program, series_group, year_start, year_end (unique index)",
        lineage="control.ingestion_run",
        scope_method="configured programs and request-sized series/year chunks",
        cadence="per BLS ingestion run",
        empty_behavior="empty only before the first BLS run",
    ),
    _obj(
        "raw_bls.bls_datasets",
        "raw",
        "BLS",
        grain="program, year",
        scope_method="synchronized provider program metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "raw_bls.bls_series",
        "raw",
        "BLS",
        grain="program, series_id",
        lineage="raw_bls.bls_datasets",
        scope_method="synchronized and curated series metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "raw_bls.bls_list_refresh",
        "raw",
        "BLS",
        grain="list_name (one row per BLS series or area list)",
        lineage="raw_bls.bls_series, silver_ref.dim_geo_entity",
        scope_method="every BLS list a loader refreshed or was refused (ADR-0015)",
        cadence="per metadata sync and per reference load",
        empty_behavior="empty only before the first list sync after ADR-0015",
    ),
    _obj(
        "silver_bls.observation_revision",
        "silver",
        "BLS",
        grain="capture_id, observation_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per BLS ingestion run",
        empty_behavior="provider 'No Data Available' tied to the exact request "
        "is valid emptiness",
    ),
    _obj(
        "silver_bls.fact_labor_statistics",
        "silver",
        "BLS",
        grain="series_id, year, period (M13 is BLS's annual average, beside M12)",
        lineage="silver_bls.observation_revision, silver_ref.geography_resolution",
        scope_method="curated series and published observation ranges",
        cadence="per BLS ingestion run",
        empty_behavior="series-specific published range bounds expected periods",
    ),
    _obj(
        "gold_bls.dim_bls_survey",
        "gold",
        "BLS",
        grain="bls_survey_sk; unique per program_code",
        lineage="raw_bls.bls_datasets",
        scope_method="configured program list",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.dim_bls_series",
        "gold",
        "BLS",
        grain="bls_series_sk; unique per series_id",
        lineage="raw_bls.bls_series",
        scope_method="curated series metadata",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.dim_bls_measure",
        "gold",
        "BLS",
        grain="bls_measure_sk; unique per program_code, measure_code",
        lineage="silver_bls.fact_labor_statistics",
        scope_method="the seven measures the LA program publishes",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.fact_bls_observation",
        "gold",
        "BLS",
        grain="series_id, period_date (monthly and other periods; no M13)",
        lineage="silver_bls.fact_labor_statistics, gold_bls.dim_bls_series",
        scope_method="published subset of the curated silver scope",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.provider_annual_average",
        "gold",
        "BLS",
        grain="series_id, year",
        lineage="silver_bls.fact_labor_statistics",
        scope_method="BLS's own annual averages (period M13) of the curated series",
        cadence="per BLS ingestion run",
        empty_behavior="a series BLS publishes no annual average for has no row",
    ),
    _obj(
        "gold_bls.derived_calendar_rollup",
        "gold",
        "BLS",
        grain="metric_code, geo_id, grain, window_start (unique index)",
        lineage="gold_bls.rpt_bls_observations",
        scope_method="calendar quarters and years of BLS metrics whose method is approved in docs/semantics/time_aggregation_methods.json",
        cadence="after each BLS serving refresh",
        empty_behavior="empty when no BLS method is approved",
    ),
    _obj(
        "gold_bls.calendar_window_observation",
        "serving",
        "BLS",
        grain="metric_code, geo_id, grain, period_start",
        lineage="gold_bls.provider_annual_average, gold_bls.derived_calendar_rollup, gold_bls.mv_bls_latest",
        scope_method="BLS's own annual averages of the served series, then derived calendar windows where BLS published no annual figure",
        cadence="per BLS ingestion run",
        empty_behavior="a served series with no BLS annual average and no approved method has no row",
    ),
    _obj(
        "gold_bls.rpt_bls_observations",
        "serving",
        "BLS",
        grain="series_id, period_date (unique index)",
        lineage="gold_bls.fact_bls_observation",
        scope_method="projection of the published fact",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.mv_bls_latest",
        "serving",
        "BLS",
        grain="series_id (latest period; unique index)",
        lineage="gold_bls.rpt_bls_observations",
        scope_method="latest-period projection",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.fact_observation",
        "serving",
        "BLS",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_bls.fact_bls_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.v_metric_latest_by_geo",
        "serving",
        "BLS",
        grain="metric_code, geo_id (contract projection)",
        lineage="gold_bls.mv_bls_latest",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.v_metric_timeseries_by_geo",
        "serving",
        "BLS",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_bls.fact_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.measure_export",
        "publisher",
        "BLS",
        grain="metric_key (one row per measure-identified BLS metric)",
        lineage="gold_bls.dim_bls_measure, gold_bls.fact_bls_observation",
        scope_method="publisher export whose grains are aggregated from the fact rows",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_bls.metric_publisher",
        "publisher",
        "BLS",
        grain="metric_code (one row per published BLS metric)",
        lineage="gold_bls.dim_bls_series, gold_bls.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
)

# ---------------------------------------------------------------------------
# FRED.
# ---------------------------------------------------------------------------

_FRED_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.fred_ingestion_slices",
        "control",
        "FRED",
        grain="domain, date_start, date_end",
        lineage="control.ingestion_run",
        scope_method="configured domains and requested date ranges",
        cadence="per FRED ingestion run",
        empty_behavior="empty only before the first FRED run",
    ),
    _obj(
        "raw_fred.fred_datasets",
        "raw",
        "FRED",
        grain="domain, series_id",
        scope_method="configured series per domain",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "raw_fred.fred_series",
        "raw",
        "FRED",
        grain="series_id",
        lineage="raw_fred.fred_datasets",
        scope_method="synchronized provider series metadata",
        cadence="per metadata sync",
        empty_behavior="empty only before the first metadata sync",
    ),
    _obj(
        "silver_fred.observation_revision",
        "silver",
        "FRED",
        grain="capture_id, observation_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per FRED ingestion run",
        empty_behavior="the FRED missing marker is data, never numeric zero",
    ),
    _obj(
        "silver_fred.fact_economic_indicators",
        "silver",
        "FRED",
        grain="series_id, observation_date",
        lineage="silver_fred.observation_revision",
        scope_method="configured series and requested date ranges",
        cadence="per FRED ingestion run",
        empty_behavior="series frequency bounds expected observation dates",
    ),
    _obj(
        "gold_fred.dim_fred_series",
        "gold",
        "FRED",
        grain="fred_series_sk; unique per series_id",
        lineage="raw_fred.fred_series",
        scope_method="configured series list",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.fact_fred_observation",
        "gold",
        "FRED",
        grain="series_id, observation_date",
        lineage="silver_fred.fact_economic_indicators, gold_fred.dim_fred_series",
        scope_method="published subset of the configured silver scope",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.rpt_fred_observations",
        "serving",
        "FRED",
        grain="series_id, observation_date (unique index)",
        lineage="gold_fred.fact_fred_observation",
        scope_method="projection of the published fact",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.mv_fred_latest",
        "serving",
        "FRED",
        grain="series_id (latest observation; unique index)",
        lineage="gold_fred.rpt_fred_observations",
        scope_method="latest-observation projection",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.fact_observation",
        "serving",
        "FRED",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_fred.fact_fred_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.v_metric_latest_by_geo",
        "serving",
        "FRED",
        grain="metric_code, geo_id (contract projection)",
        lineage="gold_fred.mv_fred_latest",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.v_metric_timeseries_by_geo",
        "serving",
        "FRED",
        grain="metric_code, geo_id, period (contract projection)",
        lineage="gold_fred.fact_observation",
        scope_method="provider-neutral contract view",
        cadence="per publication",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_fred.metric_publisher",
        "publisher",
        "FRED",
        grain="metric_code (one row per published FRED metric)",
        lineage="gold_fred.dim_fred_series",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
)

# ---------------------------------------------------------------------------
# Census PEP.
# ---------------------------------------------------------------------------

_PEP_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "silver_pep.pep_dataset",
        "silver",
        "CENSUS_PEP",
        grain="dataset_code",
        scope_method="code registry materialized by migration 009",
        cadence="per registry change",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "silver_pep.pep_release",
        "silver",
        "CENSUS_PEP",
        grain="dataset_code, vintage_year; unique per product_code",
        lineage="silver_pep.pep_dataset",
        scope_method="registered vintages in the code registry",
        cadence="per registry change",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "silver_pep.release_load",
        "silver",
        "CENSUS_PEP",
        grain="capture_id",
        lineage="raw_capture.response_capture, silver_pep.pep_release",
        scope_method="one completeness verdict per capture",
        cadence="per PEP ingestion run",
        empty_behavior="empty only before the first PEP capture",
    ),
    _obj(
        "silver_pep.observation_revision",
        "silver",
        "CENSUS_PEP",
        grain="capture_id, source_row_index, source_column_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per PEP ingestion run",
        empty_behavior="empty only before the first PEP capture",
    ),
    _obj(
        "silver_pep.dim_measure",
        "silver",
        "CENSUS_PEP",
        grain="metric_code",
        scope_method="registered variable families",
        cadence="per registry change",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "silver_pep.fact_population_estimate",
        "silver",
        "CENSUS_PEP",
        grain="capture_id, source_row_index, source_column_index; natural key "
        "(dataset_code, release_vintage, metric_code, geo_id, observation_year)",
        lineage="silver_pep.observation_revision, silver_pep.release_load, "
        "silver_ref.geography_resolution",
        scope_method="registered datasets, vintages, and geography levels",
        cadence="per PEP ingestion run",
        empty_behavior="registry-excluded geography levels are valid emptiness",
    ),
    _obj(
        "gold_pep.population_estimate_revision",
        "gold",
        "CENSUS_PEP",
        grain="dataset_code, release_vintage, metric_code, geo_id, "
        "observation_year (current revision per vintage)",
        lineage="silver_pep.fact_population_estimate",
        scope_method="complete, resolved loads of registered vintages",
        cadence="per publication",
        empty_behavior="empty only before the first complete load",
    ),
    _obj(
        "gold_pep.population_estimate_latest",
        "gold",
        "CENSUS_PEP",
        grain="dataset_code, metric_code, geo_id, observation_year (latest vintage)",
        lineage="gold_pep.population_estimate_revision",
        scope_method="latest-vintage projection",
        cadence="per publication",
        empty_behavior="empty only before the first complete load",
    ),
    _obj(
        "gold_pep.population_change",
        "gold",
        "CENSUS_PEP",
        grain="dataset_code, metric_code, geo_id, observation_year "
        "(components of change only)",
        lineage="gold_pep.population_estimate_latest",
        scope_method="component metrics NPOPCHG, NATURALCHG, NETMIG",
        cadence="per publication",
        empty_behavior="empty only before the first complete load",
    ),
    _obj(
        "gold_pep.rpt_pep_observations",
        "serving",
        "CENSUS_PEP",
        grain="dataset_code, metric_code, geo_id, observation_year (projection)",
        lineage="gold_pep.population_estimate_latest",
        scope_method="projection of the latest publication",
        cadence="per publication",
        empty_behavior="empty only before the first complete load",
    ),
    _obj(
        "gold_pep.mv_pep_latest",
        "serving",
        "CENSUS_PEP",
        grain="metric_code, geo_id (latest observation year; unique index)",
        lineage="gold_pep.rpt_pep_observations",
        scope_method="latest-year projection",
        cadence="per publication",
        empty_behavior="empty only before the first complete load",
    ),
    _obj(
        "gold_pep.measure_export",
        "publisher",
        "CENSUS_PEP",
        grain="metric_code (one row per published PEP metric)",
        lineage="silver_pep.dim_measure",
        scope_method="publisher export harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
    _obj(
        "gold_pep.metric_publisher",
        "publisher",
        "CENSUS_PEP",
        grain="metric_code (one row per published PEP metric)",
        lineage="gold_pep.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first publication",
    ),
)

# ---------------------------------------------------------------------------
# CDC.
# ---------------------------------------------------------------------------

_CDC_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cdc_dataset_release",
        "control",
        "CDC",
        grain="run_id; unique per (asset_id, release_watermark, run_id)",
        lineage="control.ingestion_run",
        scope_method="registered Socrata assets (cdi, places_county, places_tract)",
        cadence="weekly metadata check",
        empty_behavior="empty only before the first CDC run",
    ),
    _obj(
        "control.cdc_release_page",
        "control",
        "CDC",
        grain="run_id, page_offset",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="every observation page a release run reads or resumes",
        cadence="per CDC capture",
        empty_behavior="empty only before the first CDC run",
    ),
    _obj(
        "silver_cdc.observation_revision",
        "silver",
        "CDC",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per CDC ingestion run",
        empty_behavior="empty only before the first CDC capture",
    ),
    _obj(
        "silver_cdc.observation_quarantine",
        "silver",
        "CDC",
        grain="run_id, asset_id, release_watermark, source_row_index, error_code",
        lineage="control.cdc_dataset_release",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per CDC ingestion run",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_cdc.dim_dataset_release",
        "silver",
        "CDC",
        grain="asset_id, release_watermark",
        lineage="control.cdc_dataset_release",
        scope_method="every retained release watermark per asset",
        cadence="per CDC ingestion run",
        empty_behavior="empty only before the first CDC release",
    ),
    _obj(
        "silver_cdc.dim_measure",
        "silver",
        "CDC",
        grain="asset_id, measure_id, value_type_id",
        scope_method="measures observed in retained releases",
        cadence="per CDC ingestion run",
        empty_behavior="empty only before the first CDC release",
    ),
    _obj(
        "silver_cdc.dim_stratum",
        "silver",
        "CDC",
        grain="stratum_id (sha256 of stratification pairs)",
        scope_method="strata observed in retained releases",
        cadence="per CDC ingestion run",
        empty_behavior="empty only before the first CDC release",
    ),
    _obj(
        "silver_cdc.fact_health_observation",
        "silver",
        "CDC",
        grain="asset_id, release_watermark, source_record_id",
        lineage="silver_cdc.observation_revision, silver_cdc.dim_dataset_release, "
        "silver_cdc.dim_measure, silver_cdc.dim_stratum, "
        "silver_ref.geography_resolution",
        scope_method="registered assets and their declared geography levels",
        cadence="per CDC ingestion run",
        empty_behavior="suppressed and missing rows are retained, never dropped",
    ),
    _obj(
        "gold_cdc.health_observation",
        "gold",
        "CDC",
        grain="asset_id, release_watermark, source_record_id "
        "(published, resolved geography only)",
        lineage="silver_cdc.fact_health_observation",
        scope_method="published releases excluding unsupported provider geographies",
        cadence="per publication",
        empty_behavior="unsupported provider geographies stay queryable in silver",
    ),
    _obj(
        "gold_cdc.latest_release_observation",
        "gold",
        "CDC",
        grain="asset_id, source_record_id (latest watermark per asset)",
        lineage="gold_cdc.health_observation",
        scope_method="latest-watermark projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_cdc.measure_export",
        "publisher",
        "CDC",
        grain="metric_code (one row per published CDC measure)",
        lineage="silver_cdc.dim_measure",
        scope_method="publisher export harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_cdc.metric_publisher",
        "publisher",
        "CDC",
        grain="metric_code (one row per published CDC measure)",
        lineage="gold_cdc.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# FBI UCR.
# ---------------------------------------------------------------------------

_FBI_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.fbi_return_a_agency_code",
        "control",
        "FBI_UCR",
        grain="ori7, agency_key",
        lineage="raw_capture.response_capture, silver_fbi.agency_revision",
        scope_method="owners of shared Return A prefixes from agency_codes.csv",
        cadence="seeded with the first load, extended on crosswalk revision",
        empty_behavior="empty until the first Return A identity load",
    ),
    _obj(
        "control.fbi_return_a_dropped_line",
        "control",
        "FBI_UCR",
        grain="capture_id, parser_contract, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="one decision per distinct dropped Return A line, retaining both physical hashes",
        cadence="with each successful Return A year interpretation",
        empty_behavior="empty when no year has required a pair decision",
    ),
    _obj(
        "control.fbi_return_a_year",
        "control",
        "FBI_UCR",
        grain="release_key, data_year",
        lineage="raw_capture.response_capture",
        scope_method="registered years (2015 through last year) of fbi_ucr/return_a",
        cadence="weekly (fbi_ucr_ingest); an unchanged file is not reloaded",
        empty_behavior="empty until the first Return A year is loaded",
    ),
    _obj(
        "control.fbi_return_a_state_total",
        "control",
        "FBI_UCR",
        grain="release_key, data_year, product_id, state_code",
        lineage="control.fbi_return_a_year",
        scope_method="every state of each loaded Return A year, both products",
        cadence="weekly (fbi_ucr_ingest); written with its year",
        empty_behavior="empty until a Return A year loads under parser contract v2",
    ),
    _obj(
        "silver_fbi.return_a_source_row",
        "silver",
        "FBI_UCR",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="every master-file line a loaded Return A year's facts name",
        cadence="weekly with the Return A load; backfilled by fbi_ucr_ingest",
        empty_behavior="empty until the first Return A year is loaded",
    ),
    _obj(
        "silver_fbi.return_a_county_crosswalk",
        "silver",
        "FBI_UCR",
        grain="release_key, data_year, state_code, fbi_county_code",
        lineage="raw_capture.response_capture, silver_ref.dim_geo_current",
        scope_method="every FBI county code a loaded Return A year uses",
        cadence="per Return A load",
        empty_behavior="empty until the first Return A year is loaded",
    ),
    _obj(
        "control.fbi_ucr_release",
        "control",
        "FBI_UCR",
        grain="run_id; unique per (product_id, refresh_date, run_id)",
        lineage="control.ingestion_run",
        scope_method="registered products in fbi_ucr/registry.py",
        cadence="weekly release check",
        empty_behavior="empty only before the first FBI run",
    ),
    _obj(
        "silver_fbi.agency_revision",
        "silver",
        "FBI_UCR",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of agency directory captures",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first FBI capture",
    ),
    _obj(
        "silver_fbi.observation_revision",
        "silver",
        "FBI_UCR",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of observation captures",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first FBI capture",
    ),
    _obj(
        "silver_fbi.participation_revision",
        "silver",
        "FBI_UCR",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of participation captures",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first FBI capture",
    ),
    _obj(
        "silver_fbi.slice_quarantine",
        "silver",
        "FBI_UCR",
        grain="run_id, product_id, release_key, slice_key, source_row_index, error_code",
        lineage="control.fbi_ucr_release",
        scope_method="one row per rejected slice row; populated only on failure",
        cadence="per FBI ingestion run",
        empty_behavior="empty when every slice conformed",
    ),
    _obj(
        "silver_fbi.dim_ucr_dataset_release",
        "silver",
        "FBI_UCR",
        grain="product_id, release_key",
        lineage="control.fbi_ucr_release",
        scope_method="every retained provider refresh per product",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first FBI release",
    ),
    _obj(
        "silver_fbi.dim_offense_measure",
        "silver",
        "FBI_UCR",
        grain="product_id, measure_id",
        scope_method="registered offenses and measure forms",
        cadence="per registry change",
        empty_behavior="never empty after the first release",
    ),
    _obj(
        "silver_fbi.dim_agency",
        "silver",
        "FBI_UCR",
        grain="ori",
        lineage="silver_fbi.agency_revision",
        scope_method="agency directory of registered reference states",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first directory capture",
    ),
    _obj(
        "silver_fbi.dim_agency_version",
        "silver",
        "FBI_UCR",
        grain="ori, release_key",
        lineage="silver_fbi.dim_agency, silver_fbi.dim_ucr_dataset_release",
        scope_method="one agency version per retained release",
        cadence="per FBI ingestion run",
        empty_behavior="empty only before the first directory capture",
    ),
    _obj(
        "silver_fbi.agency_geography_relationship",
        "silver",
        "FBI_UCR",
        grain="product_id, ori, relationship_type, source_label, "
        "geography_vintage, effective_start",
        lineage="silver_fbi.dim_agency, silver_ref.geography_resolution",
        scope_method=(
            "product-scoped directory evidence: exact state codes, reviewed "
            "crosswalks, and county label matches published as derived"
        ),
        cadence="per FBI ingestion run",
        empty_behavior="unresolved county labels remain as rows without "
        "a resolved geography",
    ),
    _obj(
        "silver_fbi.dim_state_code",
        "silver",
        "FBI_UCR",
        grain="state_code",
        scope_method="registered state-code contract",
        cadence="per registry change",
        empty_behavior="never empty after bootstrap",
    ),
    _obj(
        "silver_fbi.reviewed_place_crosswalk",
        "silver",
        "FBI_UCR",
        grain="ori, place_geo_id, effective_start",
        lineage="silver_fbi.dim_agency",
        scope_method="human-reviewed crosswalk entries only",
        cadence="per review",
        empty_behavior="empty until a crosswalk entry is reviewed",
    ),
    _obj(
        "silver_fbi.fact_reporting_participation",
        "silver",
        "FBI_UCR",
        grain="product_id, release_key, subject_type, subject_code, period",
        lineage="silver_fbi.participation_revision, silver_fbi.dim_ucr_dataset_release",
        scope_method="registered products and expected periods",
        cadence="per FBI ingestion run",
        empty_behavior="coverage absence is recorded, never imputed",
    ),
    _obj(
        "silver_fbi.fact_crime_observation",
        "silver",
        "FBI_UCR",
        grain="product_id, release_key, source_record_id",
        lineage="silver_fbi.observation_revision, "
        "silver_fbi.fact_reporting_participation, silver_fbi.dim_offense_measure",
        scope_method="registered products, offenses, states, and agencies",
        cadence="per FBI ingestion run",
        empty_behavior="an absent month is NULL and never a zero",
    ),
    _obj(
        "gold_fbi.crime_observation",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, source_record_id "
        "(published, unambiguous geography only)",
        lineage="silver_fbi.fact_crime_observation",
        scope_method="published releases excluding ambiguous/unsupported geography",
        cadence="per publication",
        empty_behavior="withheld ambiguous evidence stays queryable in silver",
    ),
    _obj(
        "gold_fbi.derived_calendar_rollup",
        "gold",
        "FBI_UCR",
        grain="metric_code, geo_id, subject_code, grain, window_start (unique index)",
        lineage="gold_fbi.latest_release_observation",
        scope_method="calendar quarters and years of FBI UCR counts whose method is approved in docs/semantics/time_aggregation_methods.json",
        cadence="after each FBI UCR publication run",
        empty_behavior="empty when no FBI UCR method is approved",
    ),
    _obj(
        "gold_fbi.calendar_window_observation",
        "serving",
        "FBI_UCR",
        grain="metric_code, geo_id, subject_code, grain, period_start",
        lineage="gold_fbi.derived_calendar_rollup",
        scope_method="derived calendar windows of the FBI UCR counts with an approved method",
        cadence="after each FBI UCR publication run",
        empty_behavior="empty when no FBI UCR method is approved",
    ),
    _obj(
        "gold_fbi.reporting_coverage",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, subject_type, subject_code, period",
        lineage="silver_fbi.fact_reporting_participation",
        scope_method="published releases",
        cadence="per publication",
        empty_behavior="agency subjects publish no coverage percent by design",
    ),
    _obj(
        "gold_fbi.agency_geography",
        "gold",
        "FBI_UCR",
        grain="relationship_sk (published product-scoped mapping projection)",
        lineage="silver_fbi.agency_geography_relationship",
        scope_method="published directory relationships retain resolved, "
        "unresolved, and ambiguous outcomes",
        cadence="per publication",
        empty_behavior="empty before published agency directory evidence",
    ),
    _obj(
        "gold_fbi.agency_observation_area_filter",
        "gold",
        "FBI_UCR",
        grain="ori, source_record_id (agency grain; never a county/city total)",
        lineage="gold_fbi.crime_observation, gold_fbi.agency_geography",
        scope_method="effective-dated area filter at agency grain",
        cadence="per publication",
        empty_behavior="empty when no agency resolves to the filtered area",
    ),
    _obj(
        "gold_fbi.county_rollup_month",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, measure_id, county geo_id, period",
        lineage="gold_fbi.crime_observation, silver_fbi.agency_geography_relationship",
        scope_method="every county period of one product, recomputed by "
        "gold_fbi.refresh_county_rollup (called by "
        "gold_fbi.refresh_county_agency_rate) in the transaction that "
        "publishes that product",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.county_rollup",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, measure_id, county geo_id, period "
        "(declared-derived aggregate; ETL-053)",
        lineage="gold_fbi.county_rollup_month",
        scope_method="derived sum of reported agency absolute totals through "
        "resolved effective-dated county relationships; a multi-county "
        "agency counts in full in each of its counties",
        cadence="per publication",
        empty_behavior="a county period with no reporting agency publishes "
        "no row and is never a zero",
    ),
    _obj(
        "gold_fbi.latest_county_rollup",
        "gold",
        "FBI_UCR",
        grain="product_id, measure_id, county geo_id, period "
        "(latest refresh per product)",
        lineage="gold_fbi.county_rollup",
        scope_method="latest-refresh projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.county_agency_rate_month",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, measure_id, county geo_id, period",
        lineage="gold_fbi.crime_observation, silver_fbi.agency_geography_relationship",
        scope_method="every county-month of one product, recomputed by "
        "gold_fbi.refresh_county_agency_rate in the transaction that "
        "publishes that product",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.county_agency_rate",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, measure_id, county geo_id, period "
        "(declared-derived rate; ADR-0012)",
        lineage="gold_fbi.county_agency_rate_month",
        scope_method="reported offenses of single-county agencies over those "
        "agencies' FBI populations, per 100,000; multi-county agencies and "
        "agencies without a published population are excluded from both "
        "sides; refused under 50 percent coverage",
        cadence="per publication",
        empty_behavior="a county-month with no usable report carries a refusal "
        "reason and no rate, never a zero",
    ),
    _obj(
        "gold_fbi.latest_county_agency_rate",
        "gold",
        "FBI_UCR",
        grain="product_id, measure_id, county geo_id, period "
        "(latest refresh per product)",
        lineage="gold_fbi.county_agency_rate",
        scope_method="latest-refresh projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.release_fact_count",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, subject_type, period_start",
        lineage="gold_fbi.latest_release_fact",
        scope_method="every subject type and month of one product's newest "
        "published release, recounted by gold_fbi.refresh_release_fact_count "
        "in the transaction that publishes that product",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.return_a_agency_usual",
        "gold",
        "FBI_UCR",
        grain="release_key, ori, data_year",
        lineage="silver_fbi.fact_crime_observation",
        scope_method="every agency-year of a Return A release: the median of "
        "its reported months in the other years within three (ADR-0012 "
        "amendment, 2026-12-28), recomputed by "
        "gold_fbi.refresh_return_a_low_reports when the release is published "
        "and by gold_fbi.fill_county_rollups",
        cadence="per publication",
        empty_behavior="empty only before the first published Return A release",
    ),
    _obj(
        "gold_fbi.return_a_low_report_month",
        "gold",
        "FBI_UCR",
        grain="release_key, ori, period",
        lineage="silver_fbi.fact_crime_observation, gold_fbi.return_a_agency_usual",
        scope_method="the reported agency months at a tenth or less of a "
        "judged usual month of 20 or more offenses",
        cadence="per publication",
        empty_behavior="empty when no agency month is far below its usual",
    ),
    _obj(
        "gold_fbi.county_low_report_month",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, geo_id, period",
        lineage="gold_fbi.county_agency_rate_month, gold_fbi.return_a_agency_usual, "
        "gold_fbi.return_a_low_report_month",
        scope_method="county months whose contributing agencies far below "
        "usual make up a tenth or more of their usual offenses, refreshed by "
        "gold_fbi.refresh_county_agency_rate",
        cadence="per publication",
        empty_behavior="empty when no county month is flagged",
    ),
    _obj(
        "gold_fbi.product_refresh",
        "gold",
        "FBI_UCR",
        grain="product_id",
        lineage="gold_fbi.county_agency_rate_month, gold_fbi.release_fact_count, "
        "gold_fbi.county_rollup_month",
        scope_method="one row per product, stamped by every refresh of its "
        "rate rows, fact counts and county roll-up",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.latest_release_fact",
        "gold",
        "FBI_UCR",
        grain="product_id, release_key, source record (latest refresh per product)",
        lineage="silver_fbi.fact_crime_observation",
        scope_method="the fact columns of latest_release_observation's rows, "
        "without its participation, measure and release joins",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.latest_release_observation",
        "gold",
        "FBI_UCR",
        grain="product_id, source_record_id (latest refresh per product)",
        lineage="gold_fbi.crime_observation",
        scope_method="latest-refresh projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.measure_export",
        "publisher",
        "FBI_UCR",
        grain="metric_code (one row per published FBI measure)",
        lineage="silver_fbi.dim_offense_measure",
        scope_method="publisher export harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_fbi.metric_publisher",
        "publisher",
        "FBI_UCR",
        grain="metric_code (one row per published FBI measure)",
        lineage="gold_fbi.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# USDA NASS.
# ---------------------------------------------------------------------------

_NASS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.usda_nass_release",
        "control",
        "USDA_NASS",
        grain="run_id; unique per (product_id, extraction_watermark, run_id)",
        lineage="control.ingestion_run",
        scope_method="registered products in usda_nass/registry.py",
        cadence="business-daily recent window; monthly full sweep",
        empty_behavior="empty only before the first NASS run",
    ),
    _obj(
        "control.usda_nass_slice",
        "control",
        "USDA_NASS",
        grain="run_id, slice_key",
        lineage="control.usda_nass_release",
        scope_method="registered products x aggregation levels x years",
        cadence="per NASS ingestion run",
        empty_behavior="a preflighted empty slice is recorded as status empty",
    ),
    _obj(
        "silver_nass.observation_revision",
        "silver",
        "USDA_NASS",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of accepted captures",
        cadence="per NASS ingestion run",
        empty_behavior="empty only before the first NASS capture",
    ),
    _obj(
        "silver_nass.observation_quarantine",
        "silver",
        "USDA_NASS",
        grain="run_id, product_id, release_watermark, slice_key, "
        "source_row_index, error_code",
        lineage="control.usda_nass_release",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per NASS ingestion run",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_nass.dim_dataset_release",
        "silver",
        "USDA_NASS",
        grain="product_id, release_watermark",
        lineage="control.usda_nass_release",
        scope_method="every retained release watermark per product",
        cadence="per NASS ingestion run",
        empty_behavior="empty only before the first NASS release",
    ),
    _obj(
        "silver_nass.dim_commodity",
        "silver",
        "USDA_NASS",
        grain="commodity_sk; unique per (sector_desc, group_desc, commodity_desc, "
        "class_desc, prodn_practice_desc, util_practice_desc)",
        scope_method="commodities observed in retained releases",
        cadence="per NASS ingestion run",
        empty_behavior="empty only before the first NASS release",
    ),
    _obj(
        "silver_nass.dim_statistic",
        "silver",
        "USDA_NASS",
        grain="statistic_sk; unique per (source_desc, statisticcat_desc, "
        "short_desc, unit_desc, freq_desc)",
        scope_method="statistics observed in retained releases",
        cadence="per NASS ingestion run",
        empty_behavior="empty only before the first NASS release",
    ),
    _obj(
        "silver_nass.dim_domain",
        "silver",
        "USDA_NASS",
        grain="domain_sk; unique per (domain_desc, domaincat_desc)",
        scope_method="domains observed in retained releases",
        cadence="per NASS ingestion run",
        empty_behavior="empty only before the first NASS release",
    ),
    _obj(
        "silver_nass.fact_crop_observation",
        "silver",
        "USDA_NASS",
        grain="product_id, release_watermark, source_record_id "
        "(the complete Quick Stats grain)",
        lineage="silver_nass.observation_revision, silver_nass.dim_dataset_release, "
        "silver_nass.dim_commodity, silver_nass.dim_statistic, "
        "silver_nass.dim_domain, silver_ref.geography_resolution",
        scope_method="registered products, year window, and aggregation levels",
        cadence="per NASS ingestion run",
        empty_behavior="suppressed values are retained with their own status, "
        "never dropped",
    ),
    _obj(
        "gold_nass.crop_observation",
        "gold",
        "USDA_NASS",
        grain="product_id, release_watermark, source_record_id "
        "(published, resolved geography only)",
        lineage="silver_nass.fact_crop_observation",
        scope_method="published releases excluding unsupported aggregate levels",
        cadence="per publication",
        empty_behavior="unsupported aggregate levels stay queryable in silver",
    ),
    _obj(
        "gold_nass.crop_series",
        "gold",
        "USDA_NASS",
        grain="series_id (md5 of product, commodity, statistic, domain, "
        "geography, frequency)",
        lineage="gold_nass.crop_observation",
        scope_method="derived series over published observations",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_nass.latest_release_observation",
        "gold",
        "USDA_NASS",
        grain="product_id, source_record_id (latest watermark per product)",
        lineage="gold_nass.crop_observation",
        scope_method="latest-watermark projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_nass.measure_export",
        "publisher",
        "USDA_NASS",
        grain="metric_code (one row per published NASS measure)",
        lineage="silver_nass.dim_statistic",
        scope_method="publisher export harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_nass.metric_publisher",
        "publisher",
        "USDA_NASS",
        grain="metric_code (one row per published NASS measure)",
        lineage="gold_nass.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# BEA regional economic accounts.
# ---------------------------------------------------------------------------

_BEA_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.bea_table_capture",
        "control",
        "BEA",
        grain="run_id (one run per registered table)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered tables in bea/registry.py",
        cadence="weekly; an unchanged file adds a capture and no observation",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_bea.dim_line",
        "silver",
        "BEA",
        grain="table_code, line_code",
        scope_method="registered tables x registered lines",
        cadence="per BEA replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_bea.observation_revision",
        "silver",
        "BEA",
        grain="capture_id, source_row_index, year",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per BEA replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_bea.observation_quarantine",
        "silver",
        "BEA",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per BEA replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_bea.fact_observation",
        "silver",
        "BEA",
        grain="table_code, line_code, geo_id, year, capture_id",
        lineage="silver_bea.observation_revision, silver_ref.geography_resolution",
        scope_method=(
            "registered tables x registered lines x nation, states and counties, "
            "and metro areas summed from their counties (marked by derivation)"
        ),
        cadence="per BEA replay",
        empty_behavior="a withheld or unavailable cell keeps its status and no number, never zero",
    ),
    _obj(
        "gold_bea.observation_revision",
        "gold",
        "BEA",
        grain="metric_key, geo_id, year, capture_id (published tables only)",
        lineage="silver_bea.fact_observation, control.bea_table_capture",
        scope_method="published tables; every release kept",
        cadence="per publication",
        empty_behavior="empty only before the first published table",
    ),
    _obj(
        "gold_bea.observation_latest",
        "gold",
        "BEA",
        grain="metric_key, geo_id, year (newest release)",
        lineage="gold_bea.observation_revision",
        scope_method="newest-release projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published table",
    ),
    _obj(
        "gold_bea.disposable_income_real",
        "gold",
        "BEA",
        grain="geo_id, year (newest release of SAINC51 line 53)",
        lineage="gold_bea.observation_revision, gold_fred.fact_fred_observation",
        scope_method=(
            "SAINC51 line 53 deflated by FRED PCEPI and SARPP line 1: the "
            "nation and states BEA publishes disposable income for; the "
            "regional-prices column only for years with a price parity (2008 on)"
        ),
        cadence="per publication",
        empty_behavior=(
            "empty only before SAINC51 is published; a year without twelve PCE "
            "months or without a parity has no deflated figure, never zero"
        ),
    ),
    _obj(
        "gold_bea.measure_export",
        "publisher",
        "BEA",
        grain="source_object_key (table:line)",
        lineage="silver_bea.dim_line",
        scope_method="registered tables x registered lines",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_bea.metric_publisher",
        "publisher",
        "BEA",
        grain="source_object_key (table:line)",
        lineage="gold_bea.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published table",
    ),
)

# ---------------------------------------------------------------------------
# BLS QCEW.
# ---------------------------------------------------------------------------

_QCEW_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.bls_qcew_slice",
        "control",
        "BLS_QCEW",
        grain="run_id, industry_code (one run per year and period)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered industries x periods in bls_qcew/registry.py",
        cadence="monthly; history sweep on request",
        empty_behavior="a period QCEW has not published (HTTP 404) is status empty",
    ),
    _obj(
        "silver_bls_qcew.dim_measure",
        "silver",
        "BLS_QCEW",
        grain="measure_id",
        scope_method="registered measures",
        cadence="per QCEW replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_bls_qcew.dim_industry",
        "silver",
        "BLS_QCEW",
        grain="industry_code",
        scope_method="registered industries",
        cadence="per QCEW replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_bls_qcew.observation_revision",
        "silver",
        "BLS_QCEW",
        grain="capture_id, source_row_index, measure_id, month_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per QCEW replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_bls_qcew.observation_quarantine",
        "silver",
        "BLS_QCEW",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per QCEW replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_bls_qcew.fact_observation",
        "silver",
        "BLS_QCEW",
        grain="measure_id, industry_code, own_code, geo_id, period_start, capture_id",
        lineage="silver_bls_qcew.observation_revision, silver_ref.geography_resolution",
        scope_method="registered industries x ownerships x grains x periods",
        cadence="per QCEW replay",
        empty_behavior="a withheld cell is retained with status withheld, never zero",
    ),
    _obj(
        "gold_bls_qcew.observation_revision",
        "gold",
        "BLS_QCEW",
        grain="measure_id, industry_code, own_code, geo_id, period_start, capture_id (published slices only)",
        lineage="silver_bls_qcew.fact_observation, control.bls_qcew_slice",
        scope_method="published slices; every capture of an observation kept",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_bls_qcew.observation_latest",
        "gold",
        "BLS_QCEW",
        grain="metric_key, geo_id, period_start (newest capture)",
        lineage="gold_bls_qcew.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_bls_qcew.measure_export",
        "publisher",
        "BLS_QCEW",
        grain="source_object_key (measure:industry:ownership)",
        lineage="silver_bls_qcew.dim_measure, silver_bls_qcew.dim_industry",
        scope_method="registered measures x industries x ownerships",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_bls_qcew.metric_publisher",
        "publisher",
        "BLS_QCEW",
        grain="source_object_key (measure:industry:ownership)",
        lineage="gold_bls_qcew.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published slice",
    ),
)

# ---------------------------------------------------------------------------
# Census Building Permits Survey.
# ---------------------------------------------------------------------------

_BPS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_bps_slice",
        "control",
        "CENSUS_BPS",
        grain="run_id, slice_key (one run per frequency, year and month)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered files in census_bps/registry.py",
        cadence="monthly; history sweep on request",
        empty_behavior="a month not yet published (HTTP 404) is status empty",
    ),
    _obj(
        "silver_census_bps.dim_measure",
        "silver",
        "CENSUS_BPS",
        grain="measure_id, structure_type",
        scope_method="registered measures x structure types",
        cadence="per Building Permits replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_census_bps.observation_revision",
        "silver",
        "CENSUS_BPS",
        grain="capture_id, source_row_index, measure_id, structure_type",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per Building Permits replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_census_bps.observation_quarantine",
        "silver",
        "CENSUS_BPS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per Building Permits replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_census_bps.fact_observation",
        "silver",
        "CENSUS_BPS",
        grain="measure_id, structure_type, frequency, geo_id, period_start, capture_id",
        lineage="silver_census_bps.observation_revision, silver_ref.geography_resolution",
        scope_method="registered files x structure types x measures",
        cadence="per Building Permits replay",
        empty_behavior="a jurisdiction absent from a file has no row; an unreported place is not_reported, never zero",
    ),
    _obj(
        "gold_census_bps.observation_revision",
        "gold",
        "CENSUS_BPS",
        grain="measure_id, structure_type, frequency, geo_id, period_start, capture_id (published files only)",
        lineage="silver_census_bps.fact_observation, control.census_bps_slice",
        scope_method="published files; every capture kept",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_census_bps.observation_latest",
        "gold",
        "CENSUS_BPS",
        grain="metric_key, geo_id, period_start (newest capture)",
        lineage="gold_census_bps.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_census_bps.measure_export",
        "publisher",
        "CENSUS_BPS",
        grain="source_object_key (measure:structure:frequency)",
        lineage="silver_census_bps.dim_measure",
        scope_method="registered measures x structure types x frequencies",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_census_bps.metric_publisher",
        "publisher",
        "CENSUS_BPS",
        grain="source_object_key (measure:structure:frequency)",
        lineage="gold_census_bps.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# Census SAIPE and SAHIE.
# ---------------------------------------------------------------------------

_SAE_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_sae_slice",
        "control",
        "CENSUS_SAIPE_SAHIE",
        grain="run_id, geo_level (one run per dataset and estimate year)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered datasets x estimate years x us/state/county",
        cadence="monthly; history sweep on request",
        empty_behavior="a grain the API does not publish (HTTP 204) is status empty",
    ),
    _obj(
        "silver_census_sae.dim_measure",
        "silver",
        "CENSUS_SAIPE_SAHIE",
        grain="dataset_id, measure_id",
        scope_method="registered measures in census_saipe_sahie/registry.py",
        cadence="per SAIPE/SAHIE replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_census_sae.observation_revision",
        "silver",
        "CENSUS_SAIPE_SAHIE",
        grain="capture_id, source_row_index, measure_id",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per SAIPE/SAHIE replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_census_sae.observation_quarantine",
        "silver",
        "CENSUS_SAIPE_SAHIE",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per SAIPE/SAHIE replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_census_sae.fact_estimate",
        "silver",
        "CENSUS_SAIPE_SAHIE",
        grain="dataset_id, measure_id, estimate_year, geo_id, capture_id",
        lineage="silver_census_sae.observation_revision, "
        "silver_ref.geography_resolution",
        scope_method="registered measures x estimate years x grains",
        cadence="per SAIPE/SAHIE replay",
        empty_behavior="a missing estimate is retained with status missing, never zero",
    ),
    _obj(
        "gold_census_sae.estimate_revision",
        "gold",
        "CENSUS_SAIPE_SAHIE",
        grain="dataset_id, measure_id, estimate_year, geo_id, capture_id "
        "(published slices only)",
        lineage="silver_census_sae.fact_estimate, control.census_sae_slice",
        scope_method="published slices; every capture of an estimate kept",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_sae.estimate_latest",
        "gold",
        "CENSUS_SAIPE_SAHIE",
        grain="dataset_id, measure_id, estimate_year, geo_id (newest capture)",
        lineage="gold_census_sae.estimate_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_sae.measure_export",
        "publisher",
        "CENSUS_SAIPE_SAHIE",
        grain="source_dataset, source_measure_code",
        lineage="silver_census_sae.dim_measure",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_census_sae.metric_publisher",
        "publisher",
        "CENSUS_SAIPE_SAHIE",
        grain="source_object_key (dataset:measure)",
        lineage="gold_census_sae.estimate_latest, silver_census_sae.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published slice",
    ),
)

# ---------------------------------------------------------------------------
# CMS long-term care facilities (CMS Form 671 and SNF cost reports).
# ---------------------------------------------------------------------------

_CMS_LTC_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cms_ltc_file",
        "control",
        "CMS_LTC",
        grain="run_id (one read of one catalog release's CSV)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="releases data.cms.gov/data.json lists for the two registered series",
        cadence="monthly; releases not yet published from the same URL",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_cms_ltc.dim_measure",
        "silver",
        "CMS_LTC",
        grain="series_id, measure_id",
        scope_method="registered figures in cms_ltc/registry.py",
        cadence="per CMS replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cms_ltc.quarantine",
        "silver",
        "CMS_LTC",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per CMS replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_cms_ltc.facility_report",
        "silver",
        "CMS_LTC",
        grain="run_id, report_key",
        lineage="raw_capture.response_capture, silver_ref.dim_geo_entity",
        scope_method="every facility row of a replayed file; cost reports placed by county name",
        cadence="per CMS replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cms_ltc.facility_count",
        "silver",
        "CMS_LTC",
        grain="run_id, report_key, measure_id",
        lineage="silver_cms_ltc.facility_report",
        scope_method="registered figures of every stored facility row",
        cadence="per CMS replay",
        empty_behavior="a blank figure is retained with status missing, never zero",
    ),
    _obj(
        "silver_cms_ltc.area_total",
        "silver",
        "CMS_LTC",
        grain="run_id, measure_id, geo_id",
        lineage="silver_cms_ltc.facility_count, silver_cms_ltc.facility_report",
        scope_method="sums of published facility figures by county, state and nation",
        cadence="per CMS replay",
        empty_behavior="an area with no facility figure has no row",
    ),
    _obj(
        "silver_cms_ltc.facility_place",
        "silver",
        "CMS_LTC",
        grain="ccn",
        lineage="silver_cms_ltc.facility_report",
        scope_method="each facility's county from its newest published cost report",
        cadence="per CMS publication",
        empty_behavior="empty only before the first published cost report",
    ),
    _obj(
        "gold_cms_ltc.area_revision",
        "gold",
        "CMS_LTC",
        grain="run_id, measure_id, geo_id (published files only)",
        lineage="silver_cms_ltc.area_total, control.cms_ltc_file",
        scope_method="published files; areas in the shared geography",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_ltc.area_latest",
        "gold",
        "CMS_LTC",
        grain="metric_key, geo_id, period_start (newest capture)",
        lineage="gold_cms_ltc.area_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_ltc.facility_latest",
        "gold",
        "CMS_LTC",
        grain="ccn",
        lineage="silver_cms_ltc.facility_report, silver_cms_ltc.facility_count",
        scope_method="newest published CMS-671 quarter and cost report per facility",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_ltc.facility_history",
        "gold",
        "CMS_LTC",
        grain="ccn",
        lineage="silver_cms_ltc.facility_report, silver_cms_ltc.facility_count",
        scope_method="every facility in any published file, flagged when in the newest quarter",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_ltc.measure_export",
        "publisher",
        "CMS_LTC",
        grain="source_dataset, source_measure_code",
        lineage="silver_cms_ltc.dim_measure",
        scope_method="registered figures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_cms_ltc.metric_publisher",
        "publisher",
        "CMS_LTC",
        grain="source_object_key (series:measure)",
        lineage="gold_cms_ltc.area_latest, silver_cms_ltc.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# NCES IPEDS colleges (directory, housing capacity, fall enrolment).
# ---------------------------------------------------------------------------

_NCES_IPEDS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.nces_ipeds_file",
        "control",
        "NCES_IPEDS",
        grain="run_id (one request of one component's file for one year)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered components and years in nces_ipeds/registry.py",
        cadence="monthly; years not yet answered and the year after the newest published",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_nces_ipeds.dim_measure",
        "silver",
        "NCES_IPEDS",
        grain="measure_id",
        scope_method="registered figures in nces_ipeds/registry.py",
        cadence="per IPEDS replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_nces_ipeds.quarantine",
        "silver",
        "NCES_IPEDS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per IPEDS replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_nces_ipeds.institution",
        "silver",
        "NCES_IPEDS",
        grain="run_id, unitid",
        lineage="raw_capture.response_capture, silver_ref.dim_geo_entity",
        scope_method="every institution of a replayed directory file; county by published code",
        cadence="per IPEDS replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_nces_ipeds.institution_value",
        "silver",
        "NCES_IPEDS",
        grain="run_id, unitid, measure_id",
        lineage="raw_capture.response_capture",
        scope_method="registered figures of every institution of a replayed IC or EF A file",
        cadence="per IPEDS replay",
        empty_behavior="a not-applicable or not-reported figure is retained with its status, never zero",
    ),
    _obj(
        "silver_nces_ipeds.area_total",
        "silver",
        "NCES_IPEDS",
        grain="run_id, measure_id, geo_id",
        lineage="silver_nces_ipeds.institution_value, silver_nces_ipeds.institution",
        scope_method="sums of published institution figures by county, state and nation",
        cadence="per IPEDS replay",
        empty_behavior="an area with no institution figure has no row",
    ),
    _obj(
        "gold_nces_ipeds.area_revision",
        "gold",
        "NCES_IPEDS",
        grain="run_id, measure_id, geo_id (published files only)",
        lineage="silver_nces_ipeds.area_total, control.nces_ipeds_file",
        scope_method="published files",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nces_ipeds.area_latest",
        "gold",
        "NCES_IPEDS",
        grain="metric_key, geo_id, period_year (newest capture)",
        lineage="gold_nces_ipeds.area_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nces_ipeds.institution_year",
        "gold",
        "NCES_IPEDS",
        grain="unitid, period_year",
        lineage="silver_nces_ipeds.institution, silver_nces_ipeds.institution_value",
        scope_method="newest published directory entry and figures per institution and year",
        cadence="per publication",
        empty_behavior="empty only before the first published directory file",
    ),
    _obj(
        "gold_nces_ipeds.measure_export",
        "publisher",
        "NCES_IPEDS",
        grain="source_dataset, source_measure_code",
        lineage="silver_nces_ipeds.dim_measure",
        scope_method="registered figures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_nces_ipeds.metric_publisher",
        "publisher",
        "NCES_IPEDS",
        grain="source_object_key (ipeds:measure)",
        lineage="gold_nces_ipeds.area_latest, silver_nces_ipeds.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)


# ---------------------------------------------------------------------------
# HHS COVID-19 hospital capacity by facility (healthdata.gov anag-cw7u).
# ---------------------------------------------------------------------------

_HHS_HOSPITAL_CAPACITY_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.hhs_hospital_capacity_snapshot",
        "control",
        "HHS_HOSPITAL_CAPACITY",
        grain="snapshot_id (one complete read of the frozen dataset)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered dataset; history runs only",
        cadence="operator-triggered; never read again once published",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.hhs_hospital_capacity_page",
        "control",
        "HHS_HOSPITAL_CAPACITY",
        grain="run_id (one page of one snapshot)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="every page of a snapshot, in order; resumes at the next page",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_hhs_hospital_capacity.dim_measure",
        "silver",
        "HHS_HOSPITAL_CAPACITY",
        grain="measure_id",
        scope_method="registered figures in hhs_hospital_capacity/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_hhs_hospital_capacity.quarantine",
        "silver",
        "HHS_HOSPITAL_CAPACITY",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_hhs_hospital_capacity.facility",
        "silver",
        "HHS_HOSPITAL_CAPACITY",
        grain="snapshot_id, hospital_pk",
        lineage="silver_hhs_hospital_capacity.facility_week_value, silver_ref.dim_geo_entity",
        scope_method="every hospital of a snapshot as its newest week describes it; county by published FIPS code",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_hhs_hospital_capacity.facility_week_value",
        "silver",
        "HHS_HOSPITAL_CAPACITY",
        grain="snapshot_id, hospital_pk, collection_week, measure_id",
        lineage="raw_capture.response_capture",
        scope_method="registered figures of every hospital week of a snapshot",
        cadence="per replay",
        empty_behavior="a suppressed (-999999) or omitted figure is retained with its status, never zero",
    ),
    _obj(
        "silver_hhs_hospital_capacity.area_week",
        "silver",
        "HHS_HOSPITAL_CAPACITY",
        grain="snapshot_id, measure_id, geo_id, collection_week",
        lineage="silver_hhs_hospital_capacity.facility_week_value, silver_hhs_hospital_capacity.facility",
        scope_method="sums of published hospital figures by county, state and nation, with reporting, suppressed and missing counts",
        cadence="per replay",
        empty_behavior="an area week with no hospital has no row",
    ),
    _obj(
        "gold_hhs_hospital_capacity.area_revision",
        "gold",
        "HHS_HOSPITAL_CAPACITY",
        grain="snapshot_id, measure_id, geo_id, period_start (published snapshots only)",
        lineage="silver_hhs_hospital_capacity.area_week, control.hhs_hospital_capacity_snapshot",
        scope_method="published snapshots",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_hhs_hospital_capacity.area_latest",
        "gold",
        "HHS_HOSPITAL_CAPACITY",
        grain="metric_key, geo_id, period_start (newest published snapshot)",
        lineage="gold_hhs_hospital_capacity.area_revision",
        scope_method="newest-snapshot projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_hhs_hospital_capacity.facility_latest",
        "gold",
        "HHS_HOSPITAL_CAPACITY",
        grain="hospital_pk",
        lineage="silver_hhs_hospital_capacity.facility",
        scope_method="every hospital of the newest published snapshot",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_hhs_hospital_capacity.facility_week",
        "gold",
        "HHS_HOSPITAL_CAPACITY",
        grain="hospital_pk, period_start",
        lineage="silver_hhs_hospital_capacity.facility_week_value",
        scope_method="every hospital week of the newest published snapshot, figures with their status",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_hhs_hospital_capacity.measure_export",
        "publisher",
        "HHS_HOSPITAL_CAPACITY",
        grain="source_dataset, source_measure_code",
        lineage="silver_hhs_hospital_capacity.dim_measure",
        scope_method="registered figures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_hhs_hospital_capacity.metric_publisher",
        "publisher",
        "HHS_HOSPITAL_CAPACITY",
        grain="source_object_key (hospital:measure)",
        lineage="silver_hhs_hospital_capacity.area_week, silver_hhs_hospital_capacity.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published snapshot",
    ),
)

# ---------------------------------------------------------------------------
# CDC COVID-19 case surveillance record counts (data.cdc.gov n8mc-b4w4).
# ---------------------------------------------------------------------------

_CDC_COVID_CASES_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cdc_covid_cases_snapshot",
        "control",
        "CDC_COVID_CASES",
        grain="snapshot_id (one complete read of the frozen dataset)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered dataset; history runs only",
        cadence="operator-triggered; never read again once published",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.cdc_covid_cases_slice",
        "control",
        "CDC_COVID_CASES",
        grain="snapshot_id, slice_index (one state and case month)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="every state-month the slice index names; resumes at the next pending slice",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_cdc_covid_cases.dim_measure",
        "silver",
        "CDC_COVID_CASES",
        grain="measure_id",
        scope_method="registered counts in cdc_covid_cases/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cdc_covid_cases.quarantine",
        "silver",
        "CDC_COVID_CASES",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected group, with its record count; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every group conformed",
    ),
    _obj(
        "silver_cdc_covid_cases.slice_group",
        "silver",
        "CDC_COVID_CASES",
        grain="snapshot_id, slice_index, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="every group CDC's API returned per state-month: county, age group, hospitalisation and death text with its record count",
        cadence="per replay",
        empty_behavior="a combination with no published record has no row",
    ),
    _obj(
        "silver_cdc_covid_cases.area_month",
        "silver",
        "CDC_COVID_CASES",
        grain="snapshot_id, measure_id, age_key, geo_id, case_month",
        lineage="silver_cdc_covid_cases.slice_group, silver_ref.dim_geo_entity",
        scope_method="counts of published case records by county, state and nation, month, age group and measure",
        cadence="per replay",
        empty_behavior="an area, month and age group with no published record has no row, never zero",
    ),
    _obj(
        "gold_cdc_covid_cases.area_revision",
        "gold",
        "CDC_COVID_CASES",
        grain="snapshot_id, measure_id, age_key, geo_id, period_start (published snapshots only)",
        lineage="silver_cdc_covid_cases.area_month, control.cdc_covid_cases_snapshot",
        scope_method="published snapshots",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_cdc_covid_cases.area_latest",
        "gold",
        "CDC_COVID_CASES",
        grain="metric_key, geo_id, period_start (newest published snapshot)",
        lineage="gold_cdc_covid_cases.area_revision",
        scope_method="newest-snapshot projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published snapshot",
    ),
    _obj(
        "gold_cdc_covid_cases.measure_export",
        "publisher",
        "CDC_COVID_CASES",
        grain="source_dataset, source_measure_code",
        lineage="silver_cdc_covid_cases.dim_measure",
        scope_method="registered counts",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_cdc_covid_cases.metric_publisher",
        "publisher",
        "CDC_COVID_CASES",
        grain="source_object_key (covid:measure:age)",
        lineage="silver_cdc_covid_cases.area_month, silver_cdc_covid_cases.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published snapshot",
    ),
)

# ---------------------------------------------------------------------------
# CDC FluView ILINet (weekly outpatient influenza-like illness).
# ---------------------------------------------------------------------------

_CDC_ILINET_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cdc_ilinet_release",
        "control",
        "CDC_ILINET",
        grain="release_id (one read of FluView)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the init document and one download per region type",
        cadence="weekly",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.cdc_ilinet_download",
        "control",
        "CDC_ILINET",
        grain="release_id, region_type",
        lineage="raw_capture.response_capture",
        scope_method="national, HHS-region and state downloads of a release",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_cdc_ilinet.dim_measure",
        "silver",
        "CDC_ILINET",
        grain="measure_id",
        scope_method="registered figures in cdc_ilinet/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cdc_ilinet.quarantine",
        "silver",
        "CDC_ILINET",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_cdc_ilinet.region",
        "silver",
        "CDC_ILINET",
        grain="region_type, region",
        lineage="silver_ref.dim_geo_entity",
        scope_method="every ILINet reporting region read, with its placement or why it is not served",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cdc_ilinet.week_value",
        "silver",
        "CDC_ILINET",
        grain="region_type, region, mmwr_year, mmwr_week, measure_id, release_id",
        lineage="raw_capture.response_capture",
        scope_method="each figure as the release that first carried or changed it",
        cadence="per replay",
        empty_behavior="a figure CDC marks X is retained as not_published, never zero",
    ),
    _obj(
        "gold_cdc_ilinet.area_revision",
        "gold",
        "CDC_ILINET",
        grain="release_id, measure_id, geo_id, period_start (published releases only)",
        lineage="silver_cdc_ilinet.week_value, silver_cdc_ilinet.region",
        scope_method="published revisions of served regions",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_cdc_ilinet.area_latest",
        "gold",
        "CDC_ILINET",
        grain="metric_key, geo_id, period_start (newest published revision)",
        lineage="gold_cdc_ilinet.area_revision",
        scope_method="newest-revision projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_cdc_ilinet.measure_export",
        "publisher",
        "CDC_ILINET",
        grain="source_dataset, source_measure_code",
        lineage="silver_cdc_ilinet.dim_measure",
        scope_method="registered figures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_cdc_ilinet.metric_publisher",
        "publisher",
        "CDC_ILINET",
        grain="source_object_key (ilinet:measure)",
        lineage="silver_cdc_ilinet.week_value, silver_cdc_ilinet.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# Religious congregations and membership studies (ARDA 1952-2010, ASARB 2020).
# ---------------------------------------------------------------------------

_RELIGION_CENSUS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.religion_census_release",
        "control",
        "RELIGION_CENSUS",
        grain="release_id (one read of every registered study file)",
        lineage="control.ingestion_run",
        scope_method="every file in religion_census/registry.py",
        cadence="operator-triggered",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.religion_census_file",
        "control",
        "RELIGION_CENSUS",
        grain="release_id, file_key",
        lineage="raw_capture.response_capture",
        scope_method="each study file a release captured, with its checksum",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_religion_census.dim_measure",
        "silver",
        "RELIGION_CENSUS",
        grain="measure_id",
        scope_method="registered measures in religion_census/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_religion_census.study",
        "silver",
        "RELIGION_CENSUS",
        grain="study_key",
        scope_method="registered studies, each with whether it may be served",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_religion_census.study_group",
        "silver",
        "RELIGION_CENSUS",
        grain="study_key, group_key",
        lineage="raw_capture.response_capture",
        scope_method="each religious body or family a study reports",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_religion_census.area",
        "silver",
        "RELIGION_CENSUS",
        grain="study_key, geo_level, source_area",
        lineage="raw_capture.response_capture",
        scope_method="each county, state or nation a study reports, resolved to a geo_id or marked unmapped",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_religion_census.quarantine",
        "silver",
        "RELIGION_CENSUS",
        grain="release_id, file_key, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per row or file set aside; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_religion_census.figure",
        "silver",
        "RELIGION_CENSUS",
        grain="study_key, geo_level, source_area, group_key, measure_id, release_id",
        lineage="raw_capture.response_capture",
        scope_method="each published figure as the release that first carried or changed it",
        cadence="per replay",
        empty_behavior="an empty cell is retained as not_reported, never zero",
    ),
    _obj(
        "gold_religion_census.observation_revision",
        "gold",
        "RELIGION_CENSUS",
        grain="release_id, metric_key, geo_type, source_area, group_key (published releases only)",
        lineage="silver_religion_census.figure, silver_religion_census.area, silver_religion_census.study_group",
        scope_method="published revisions of studies whose publisher allows serving",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_religion_census.observation_latest",
        "gold",
        "RELIGION_CENSUS",
        grain="study_key, geo_type, source_area, group_key, measure_id (newest published)",
        lineage="gold_religion_census.observation_revision",
        scope_method="newest-revision projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_religion_census.study_coverage",
        "gold",
        "RELIGION_CENSUS",
        grain="study_key",
        lineage="silver_religion_census.study",
        scope_method="each served study with its participation note",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_religion_census.measure_export",
        "publisher",
        "RELIGION_CENSUS",
        grain="source_dataset, source_measure_code",
        lineage="silver_religion_census.dim_measure",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_religion_census.metric_publisher",
        "publisher",
        "RELIGION_CENSUS",
        grain="source_object_key (measure_id, all or group)",
        lineage="gold_religion_census.observation_revision, silver_religion_census.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# HealthCare.gov plan premiums by county (CMS landscape files).
# ---------------------------------------------------------------------------
# American Time Use Survey series (BLS).
# ---------------------------------------------------------------------------

_BLS_ATUS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.bls_atus_request",
        "control",
        "BLS_ATUS",
        grain="run_id (one captured API request)",
        lineage="raw_capture.response_capture",
        scope_method="every batch and window of bls_atus/registry.py",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_bls_atus.series_catalog",
        "silver",
        "BLS_ATUS",
        grain="capture_id, series_id",
        lineage="raw_capture.response_capture",
        scope_method="BLS's catalog entry for every series an answer states",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_bls_atus.quarantine",
        "silver",
        "BLS_ATUS",
        grain="capture_id, error_code",
        lineage="raw_capture.response_capture",
        scope_method="answers refused whole; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every answer was read",
    ),
    _obj(
        "silver_bls_atus.fact_figure",
        "silver",
        "BLS_ATUS",
        grain="series_id, year, capture_id",
        lineage="raw_capture.response_capture",
        scope_method="every national annual estimate of every registered series",
        cadence="per replay",
        empty_behavior="an estimate BLS does not publish (2020) is retained as missing with its footnote",
    ),
    _obj(
        "gold_bls_atus.series_definition",
        "gold",
        "BLS_ATUS",
        grain="metric_key (series_id)",
        lineage="silver_bls_atus.series_catalog, control.bls_atus_request",
        scope_method="the newest published catalog entry of each series",
        cadence="per publication",
        empty_behavior="empty only before the first published answer",
    ),
    _obj(
        "gold_bls_atus.observation_revision",
        "gold",
        "BLS_ATUS",
        grain="metric_key, year, capture_id (published answers only)",
        lineage="silver_bls_atus.fact_figure, control.bls_atus_request",
        scope_method="published figures of every capture",
        cadence="per publication",
        empty_behavior="empty only before the first published answer",
    ),
    _obj(
        "gold_bls_atus.observation_latest",
        "gold",
        "BLS_ATUS",
        grain="metric_key, year (newest published)",
        lineage="gold_bls_atus.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published answer",
    ),
    _obj(
        "gold_bls_atus.measure_export",
        "publisher",
        "BLS_ATUS",
        grain="source_object_key",
        lineage="gold_bls_atus.series_definition",
        scope_method="published series",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published answer",
    ),
    _obj(
        "gold_bls_atus.metric_publisher",
        "publisher",
        "BLS_ATUS",
        grain="source_object_key (metric_key)",
        lineage="gold_bls_atus.observation_revision",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published answer",
    ),
)

# ---------------------------------------------------------------------------
# Employer health premiums (AHRQ, MEPS Insurance Component).
# ---------------------------------------------------------------------------

_AHRQ_MEPS_IC_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.ahrq_meps_ic_file",
        "control",
        "AHRQ_MEPS_IC",
        grain="run_id (one captured file)",
        lineage="raw_capture.response_capture",
        scope_method="every file in ahrq_meps_ic/registry.py",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_ahrq_meps_ic.figure_place",
        "silver",
        "AHRQ_MEPS_IC",
        grain="capture_id, geo_id",
        lineage="raw_capture.response_capture",
        scope_method="each state and the nation a file covers",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_ahrq_meps_ic.quarantine",
        "silver",
        "AHRQ_MEPS_IC",
        grain="capture_id, error_code",
        lineage="raw_capture.response_capture",
        scope_method="files refused whole; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every file was read",
    ),
    _obj(
        "silver_ahrq_meps_ic.fact_figure",
        "silver",
        "AHRQ_MEPS_IC",
        grain="metric_key, geo_id, survey_year, capture_id",
        lineage="raw_capture.response_capture",
        scope_method="every figure of every state and the nation",
        cadence="per replay",
        empty_behavior="a withheld figure and a state not shown are retained as missing with the reason",
    ),
    _obj(
        "gold_ahrq_meps_ic.measure_definition",
        "gold",
        "AHRQ_MEPS_IC",
        grain="metric_key",
        scope_method="the measures of ahrq_meps_ic/measures.py",
        cadence="per deployment",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_ahrq_meps_ic.observation_revision",
        "gold",
        "AHRQ_MEPS_IC",
        grain="metric_key, geo_id, year, capture_id (published files only)",
        lineage="silver_ahrq_meps_ic.fact_figure, control.ahrq_meps_ic_file",
        scope_method="published figures of every capture",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_ahrq_meps_ic.observation_latest",
        "gold",
        "AHRQ_MEPS_IC",
        grain="metric_key, geo_id, year (newest published)",
        lineage="gold_ahrq_meps_ic.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_ahrq_meps_ic.measure_export",
        "publisher",
        "AHRQ_MEPS_IC",
        grain="source_object_key",
        lineage="gold_ahrq_meps_ic.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_ahrq_meps_ic.metric_publisher",
        "publisher",
        "AHRQ_MEPS_IC",
        grain="source_object_key (metric_key)",
        lineage="gold_ahrq_meps_ic.observation_revision",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# Household debt (New York Fed Consumer Credit Panel / Equifax).
# ---------------------------------------------------------------------------

_NYFED_HHDC_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.nyfed_hhdc_file",
        "control",
        "NYFED_HHDC",
        grain="run_id (one captured file)",
        lineage="raw_capture.response_capture",
        scope_method="every file in nyfed_hhdc/registry.py",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_nyfed_hhdc.figure_place",
        "silver",
        "NYFED_HHDC",
        grain="capture_id, geo_id",
        lineage="raw_capture.response_capture",
        scope_method="the nation, and each state a state workbook covers",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_nyfed_hhdc.quarantine",
        "silver",
        "NYFED_HHDC",
        grain="capture_id, error_code",
        lineage="raw_capture.response_capture",
        scope_method="files refused whole; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every file was read",
    ),
    _obj(
        "silver_nyfed_hhdc.fact_figure",
        "silver",
        "NYFED_HHDC",
        grain="metric_key, geo_id, period_year, period_quarter, capture_id",
        lineage="raw_capture.response_capture",
        scope_method="every figure of every registered table",
        cadence="per replay",
        empty_behavior="a blank cell is retained as missing with not_published",
    ),
    _obj(
        "gold_nyfed_hhdc.measure_definition",
        "gold",
        "NYFED_HHDC",
        grain="metric_key",
        scope_method="the measures of nyfed_hhdc/measures.py",
        cadence="per deployment",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_nyfed_hhdc.observation_revision",
        "gold",
        "NYFED_HHDC",
        grain="metric_key, geo_id, year, quarter, capture_id (published files only)",
        lineage="silver_nyfed_hhdc.fact_figure, control.nyfed_hhdc_file",
        scope_method="published figures of every capture",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nyfed_hhdc.observation_latest",
        "gold",
        "NYFED_HHDC",
        grain="metric_key, geo_id, year, quarter (newest published)",
        lineage="gold_nyfed_hhdc.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nyfed_hhdc.measure_export",
        "publisher",
        "NYFED_HHDC",
        grain="source_object_key",
        lineage="gold_nyfed_hhdc.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_nyfed_hhdc.metric_publisher",
        "publisher",
        "NYFED_HHDC",
        grain="source_object_key (metric_key)",
        lineage="gold_nyfed_hhdc.observation_revision",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# Suicide, homicide and firearm injury deaths (CDC).
# ---------------------------------------------------------------------------

_CDC_INJURY_DEATHS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cdc_injury_deaths_snapshot",
        "control",
        "CDC_INJURY_DEATHS",
        grain="run_id (one read of one dataset)",
        lineage="raw_capture.response_capture",
        scope_method="the county, state and national datasets of cdc_injury_deaths/registry.py",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.cdc_injury_deaths_page",
        "control",
        "CDC_INJURY_DEATHS",
        grain="run_id, page_number",
        lineage="raw_capture.response_capture",
        scope_method="every page of a read that was not unchanged",
        cadence="per capture",
        empty_behavior="empty only before the first full read",
    ),
    _obj(
        "silver_cdc_injury_deaths.figure_place",
        "silver",
        "CDC_INJURY_DEATHS",
        grain="run_id, geo_id",
        lineage="raw_capture.response_capture",
        scope_method="each county, state and the nation a read names",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cdc_injury_deaths.quarantine",
        "silver",
        "CDC_INJURY_DEATHS",
        grain="run_id, error_code",
        lineage="raw_capture.response_capture",
        scope_method="reads refused whole; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every read was accepted",
    ),
    _obj(
        "silver_cdc_injury_deaths.fact_figure",
        "silver",
        "CDC_INJURY_DEATHS",
        grain="metric_key, geo_id, period_type, period_start, period_end, run_id",
        lineage="raw_capture.response_capture",
        scope_method="figures new or changed since the last published read",
        cadence="per replay",
        empty_behavior="a withheld count, a modeled or unstable rate is retained as missing with the reason",
    ),
    _obj(
        "gold_cdc_injury_deaths.measure_definition",
        "gold",
        "CDC_INJURY_DEATHS",
        grain="metric_key",
        scope_method="the measures of cdc_injury_deaths/registry.py",
        cadence="per deployment",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_cdc_injury_deaths.observation_revision",
        "gold",
        "CDC_INJURY_DEATHS",
        grain="metric_key, geo_id, period_type, period_start, period_end, run_id (published reads only)",
        lineage="silver_cdc_injury_deaths.fact_figure, control.cdc_injury_deaths_snapshot",
        scope_method="every stored figure of every published read",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_cdc_injury_deaths.observation_latest",
        "gold",
        "CDC_INJURY_DEATHS",
        grain="metric_key, geo_id, period_type, period_start, period_end (newest published)",
        lineage="gold_cdc_injury_deaths.observation_revision",
        scope_method="newest-read projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_cdc_injury_deaths.measure_export",
        "publisher",
        "CDC_INJURY_DEATHS",
        grain="source_object_key",
        lineage="gold_cdc_injury_deaths.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_cdc_injury_deaths.metric_publisher",
        "publisher",
        "CDC_INJURY_DEATHS",
        grain="source_object_key (metric_key)",
        lineage="gold_cdc_injury_deaths.observation_revision",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published read",
    ),
)

# ---------------------------------------------------------------------------

_CMS_MARKETPLACE_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.cms_marketplace_file",
        "control",
        "CMS_MARKETPLACE",
        grain="run_id (one captured file)",
        lineage="raw_capture.response_capture",
        scope_method="every file in cms_marketplace/registry.py",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_cms_marketplace.county_listing",
        "silver",
        "CMS_MARKETPLACE",
        grain="capture_id, state_code, source_county",
        lineage="raw_capture.response_capture",
        scope_method="each county a file lists plans for, placed on a geo_id or marked unmapped",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cms_marketplace.enrollment_place",
        "silver",
        "CMS_MARKETPLACE",
        grain="capture_id, source_code",
        lineage="raw_capture.response_capture",
        scope_method="each county, state and the nation an open enrollment file names",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_cms_marketplace.quarantine",
        "silver",
        "CMS_MARKETPLACE",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="rows of a refused file; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every file was read",
    ),
    _obj(
        "silver_cms_marketplace.fact_figure",
        "silver",
        "CMS_MARKETPLACE",
        grain="metric_key, geo_id, plan_year, capture_id",
        lineage="raw_capture.response_capture",
        scope_method="every figure of every placed county, state and the nation",
        cadence="per replay",
        empty_behavior="a county with no such plan and a withheld figure are retained as missing with the reason",
    ),
    _obj(
        "gold_cms_marketplace.measure_definition",
        "gold",
        "CMS_MARKETPLACE",
        grain="metric_key",
        scope_method="the measures of cms_marketplace/measures.py",
        cadence="per deployment",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_cms_marketplace.observation_revision",
        "gold",
        "CMS_MARKETPLACE",
        grain="metric_key, geo_id, year, capture_id (published files only)",
        lineage="silver_cms_marketplace.fact_figure, control.cms_marketplace_file",
        scope_method="published figures of every capture",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_marketplace.observation_latest",
        "gold",
        "CMS_MARKETPLACE",
        grain="metric_key, geo_id, year (newest published)",
        lineage="gold_cms_marketplace.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_marketplace.file_latest",
        "gold",
        "CMS_MARKETPLACE",
        grain="plan_year, file_scope",
        lineage="control.cms_marketplace_file",
        scope_method="the newest published capture of each file",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_marketplace.county_rating_area",
        "gold",
        "CMS_MARKETPLACE",
        grain="plan_year, geo_id, rating_area",
        lineage="silver_cms_marketplace.county_listing",
        scope_method="the rating areas of each listed county",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_marketplace.state_coverage",
        "gold",
        "CMS_MARKETPLACE",
        grain="plan_year, geo_id",
        lineage="silver_cms_marketplace.county_listing",
        scope_method="every state and the District of Columbia, listed or not in the files, for each published plan year",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_cms_marketplace.measure_export",
        "publisher",
        "CMS_MARKETPLACE",
        grain="source_object_key",
        lineage="gold_cms_marketplace.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: a list of constants",
    ),
    _obj(
        "gold_cms_marketplace.metric_publisher",
        "publisher",
        "CMS_MARKETPLACE",
        grain="source_object_key (measure_id, age)",
        lineage="gold_cms_marketplace.observation_revision",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# Vehicle registrations by type (WisDOT Report 28, FHWA MV-1).
# ---------------------------------------------------------------------------

_VEHICLE_REGISTRATIONS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.vehicle_registrations_release",
        "control",
        "VEHICLE_REGISTRATIONS",
        grain="release_id (one read of both publishers)",
        lineage="control.ingestion_run",
        scope_method="WisDOT's index pages, every Report 28 they link, every MV-1 year",
        cadence="monthly",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "control.vehicle_registrations_document",
        "control",
        "VEHICLE_REGISTRATIONS",
        grain="release_id, document_key",
        lineage="raw_capture.response_capture",
        scope_method="each page or file a release captured, with its parse outcome",
        cadence="per capture",
        empty_behavior="empty only before the first run",
    ),
    _obj(
        "silver_vehicle_registrations.wisdot_county",
        "silver",
        "VEHICLE_REGISTRATIONS",
        grain="county_code (WisDOT's own)",
        scope_method="registered counties in vehicle_registrations/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_vehicle_registrations.dim_measure",
        "silver",
        "VEHICLE_REGISTRATIONS",
        grain="measure_id",
        scope_method="registered figures in vehicle_registrations/registry.py",
        cadence="per replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_vehicle_registrations.quarantine",
        "silver",
        "VEHICLE_REGISTRATIONS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per line or file set aside; populated only on failure",
        cadence="per replay",
        empty_behavior="empty when every line conformed",
    ),
    _obj(
        "silver_vehicle_registrations.wisdot_count",
        "silver",
        "VEHICLE_REGISTRATIONS",
        grain="data_year, table_part, county_code, line_key, vehicle_type, release_id",
        lineage="raw_capture.response_capture",
        scope_method="each printed Report 28 figure as the release that first carried or changed it",
        cadence="per replay",
        empty_behavior="a blank cell is retained as blank with no number, never zero",
    ),
    _obj(
        "silver_vehicle_registrations.fhwa_mv1_figure",
        "silver",
        "VEHICLE_REGISTRATIONS",
        grain="data_year, area_name, vehicle_class, ownership, release_id",
        lineage="raw_capture.response_capture",
        scope_method="each MV-1 figure as the release that first carried or changed it",
        cadence="per replay",
        empty_behavior="an empty or dashed cell is retained as not_reported, never zero",
    ),
    _obj(
        "gold_vehicle_registrations.wisdot_registration_latest",
        "gold",
        "VEHICLE_REGISTRATIONS",
        grain="data_year, table_part, county_code, line_key, vehicle_type (newest published)",
        lineage="silver_vehicle_registrations.wisdot_count, silver_vehicle_registrations.wisdot_county",
        scope_method="newest-revision projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_vehicle_registrations.fhwa_mv1_latest",
        "gold",
        "VEHICLE_REGISTRATIONS",
        grain="data_year, area_name, vehicle_class, ownership (newest published)",
        lineage="silver_vehicle_registrations.fhwa_mv1_figure",
        scope_method="newest-revision projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_vehicle_registrations.registration_revision",
        "gold",
        "VEHICLE_REGISTRATIONS",
        grain="release_id, measure_id, geo_id, period_start (published releases only)",
        lineage="silver_vehicle_registrations.wisdot_count, silver_vehicle_registrations.fhwa_mv1_figure",
        scope_method="published revisions of served counties, the state and the nation",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_vehicle_registrations.registration_latest",
        "gold",
        "VEHICLE_REGISTRATIONS",
        grain="metric_key, geo_id, period_start (newest published revision)",
        lineage="gold_vehicle_registrations.registration_revision",
        scope_method="newest-revision projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published release",
    ),
    _obj(
        "gold_vehicle_registrations.measure_export",
        "publisher",
        "VEHICLE_REGISTRATIONS",
        grain="source_dataset, source_measure_code",
        lineage="silver_vehicle_registrations.dim_measure",
        scope_method="registered figures",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_vehicle_registrations.metric_publisher",
        "publisher",
        "VEHICLE_REGISTRATIONS",
        grain="source_object_key (measure_id)",
        lineage="gold_vehicle_registrations.registration_revision, silver_vehicle_registrations.dim_measure",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published release",
    ),
)

# ---------------------------------------------------------------------------
# 2020 Census redistricting data (group quarters by type).
# ---------------------------------------------------------------------------

_DECENNIAL_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_decennial_slice",
        "control",
        "CENSUS_DECENNIAL",
        grain="run_id, geo_level, scope (one request per grain and area)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered slices: nation, states, counties, tracts by state, "
        "blocks of declared counties",
        cadence="operator-triggered; never-answered slices only",
        empty_behavior="an area the API does not publish (HTTP 204) is status empty",
    ),
    _obj(
        "silver_census_decennial.dim_variable",
        "silver",
        "CENSUS_DECENNIAL",
        grain="dataset_id, variable_id",
        scope_method="registered variables in census_decennial/registry.py",
        cadence="per 2020 Census replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_census_decennial.observation_revision",
        "silver",
        "CENSUS_DECENNIAL",
        grain="capture_id, source_row_index, variable_id",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per 2020 Census replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_census_decennial.observation_quarantine",
        "silver",
        "CENSUS_DECENNIAL",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per 2020 Census replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_census_decennial.fact_count",
        "silver",
        "CENSUS_DECENNIAL",
        grain="dataset_id, variable_id, geo_id, capture_id",
        lineage="silver_census_decennial.observation_revision, "
        "silver_ref.geography_resolution",
        scope_method="registered variables x registered slices",
        cadence="per 2020 Census replay",
        empty_behavior="a missing count is retained with status missing, never zero",
    ),
    _obj(
        "gold_census_decennial.count_revision",
        "gold",
        "CENSUS_DECENNIAL",
        grain="dataset_id, variable_id, geo_id, capture_id (published slices only)",
        lineage="silver_census_decennial.fact_count, control.census_decennial_slice",
        scope_method="published slices; blocks are not served",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_decennial.count_latest",
        "gold",
        "CENSUS_DECENNIAL",
        grain="dataset_id, variable_id, geo_id (newest capture)",
        lineage="gold_census_decennial.count_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_decennial.measure_export",
        "publisher",
        "CENSUS_DECENNIAL",
        grain="source_dataset, source_measure_code",
        lineage="silver_census_decennial.dim_variable",
        scope_method="registered variables",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_census_decennial.metric_publisher",
        "publisher",
        "CENSUS_DECENNIAL",
        grain="source_object_key (dataset:variable)",
        lineage="gold_census_decennial.count_latest, silver_census_decennial.dim_variable",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published slice",
    ),
)

# ---------------------------------------------------------------------------
# Census state and local government finance.
# ---------------------------------------------------------------------------

_GOVFIN_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_govfin_slice",
        "control",
        "CENSUS_GOVFIN",
        grain="run_id, slice_key (one run per dataset and period)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method=(
            "Census of Governments editions x their archives; annual finance years and "
            "QTAX years x us/state"
        ),
        cadence="monthly; periods never answered are captured on the next run",
        empty_behavior="a grain the API does not publish (HTTP 204) is status empty",
    ),
    _obj(
        "silver_census_govfin.dim_measure",
        "silver",
        "CENSUS_GOVFIN",
        grain="dataset_id, measure_id",
        scope_method="registered measures in census_govfin/registry.py",
        cadence="per government finance replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_census_govfin.measure_item",
        "silver",
        "CENSUS_GOVFIN",
        grain="measure_id, item_code",
        lineage="silver_census_govfin.unit_amount, silver_census_govfin.state_type_total",
        scope_method="each Census item code read, mapped to the measures it counts toward",
        cadence="per unit-file replay",
        empty_behavior="empty only before the first unit-file replay",
    ),
    _obj(
        "silver_census_govfin.unit_government",
        "silver",
        "CENSUS_GOVFIN",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="every government of an edition's directory file",
        cadence="per unit-file replay",
        empty_behavior="empty only before the first unit-file replay",
    ),
    _obj(
        "silver_census_govfin.unit_amount",
        "silver",
        "CENSUS_GOVFIN",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="every (government, item, amount) record of an edition's unit file",
        cadence="per unit-file replay",
        empty_behavior="a non-numeric amount is kept with status missing, never zero",
    ),
    _obj(
        "silver_census_govfin.state_type_total",
        "silver",
        "CENSUS_GOVFIN",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="Census's state totals at the state-and-local, state and local levels",
        cadence="per unit-file replay",
        empty_behavior="empty for 2002, whose public files carry no state totals",
    ),
    _obj(
        "silver_census_govfin.api_revision",
        "silver",
        "CENSUS_GOVFIN",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="registered annual finance and QTAX rows of each captured slice",
        cadence="per government finance replay",
        empty_behavior="empty only before the first API capture",
    ),
    _obj(
        "silver_census_govfin.quarantine",
        "silver",
        "CENSUS_GOVFIN",
        grain="capture_id, member, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable record; populated only on failure",
        cadence="per government finance replay",
        empty_behavior="empty when every record conformed",
    ),
    _obj(
        "silver_census_govfin.fact_observation",
        "silver",
        "CENSUS_GOVFIN",
        grain="dataset_id, measure_id, government_level, fiscal_year, quarter, geo_id, capture_id",
        lineage=(
            "silver_census_govfin.api_revision, silver_census_govfin.unit_amount, "
            "silver_census_govfin.unit_government, silver_ref.geography_resolution"
        ),
        scope_method="registered measures x periods x nation, states and county areas",
        cadence="per government finance replay",
        empty_behavior="a missing figure is retained with status missing, never zero",
    ),
    _obj(
        "gold_census_govfin.observation_revision",
        "gold",
        "CENSUS_GOVFIN",
        grain="metric_key, geo_id, fiscal_year, quarter, capture_id (published slices only)",
        lineage="silver_census_govfin.fact_observation, control.census_govfin_slice",
        scope_method="published slices; every capture of a figure kept",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_govfin.observation_latest",
        "gold",
        "CENSUS_GOVFIN",
        grain="metric_key, geo_id, fiscal_year, quarter (newest capture)",
        lineage="gold_census_govfin.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published slice",
    ),
    _obj(
        "gold_census_govfin.county_area_government",
        "gold",
        "CENSUS_GOVFIN",
        grain="census_year, government_code",
        lineage="silver_census_govfin.unit_government, control.census_govfin_slice",
        scope_method="local governments of each edition's newest published directory",
        cadence="per publication",
        empty_behavior="empty only before the first published unit file",
    ),
    _obj(
        "gold_census_govfin.tax_mix",
        "gold",
        "CENSUS_GOVFIN",
        grain="dataset_id, government_level, measure_id, fiscal_year, quarter, geo_id",
        lineage="gold_census_govfin.observation_latest",
        scope_method="each tax type's share of taxes in the same dataset, level, period and place",
        cadence="per publication",
        empty_behavior="no share where the total is missing or zero, with the reason",
    ),
    _obj(
        "gold_census_govfin.spending_mix",
        "gold",
        "CENSUS_GOVFIN",
        grain="dataset_id, government_level, measure_id, fiscal_year, geo_id",
        lineage="gold_census_govfin.observation_latest",
        scope_method="each Census spending line's share of direct general spending in the same dataset, level, year and place",
        cadence="per publication",
        empty_behavior="no share where the total is missing or zero, with the reason; county areas only in Census of Governments years",
    ),
    _obj(
        "gold_census_govfin.tax_burden",
        "gold",
        "CENSUS_GOVFIN",
        grain="geo_id, fiscal_year",
        lineage="gold_census_govfin.observation_latest, gold_bea.observation_latest",
        scope_method="taxes against BEA personal income and population for the same place and year",
        cadence="per publication",
        empty_behavior="no ratio where the BEA denominator is not loaded, with the reason",
    ),
    _obj(
        "gold_census_govfin.measure_export",
        "publisher",
        "CENSUS_GOVFIN",
        grain="source_object_key (dataset:measure:government level)",
        lineage="silver_census_govfin.dim_measure",
        scope_method="registered measures x government levels",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_census_govfin.metric_publisher",
        "publisher",
        "CENSUS_GOVFIN",
        grain="source_object_key (dataset:measure:government level)",
        lineage="gold_census_govfin.observation_latest, gold_census_govfin.measure_export",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published slice",
    ),
)

# ---------------------------------------------------------------------------
# IRS Statistics of Income county-to-county migration.
# ---------------------------------------------------------------------------

_IRS_MIGRATION_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.irs_migration_file",
        "control",
        "IRS_MIGRATION",
        grain="run_id (one run per direction and pair of filing years)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered files in irs_migration/registry.py",
        cadence="monthly; an unchanged file adds a capture and no flow",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_irs_migration.flow_revision",
        "silver",
        "IRS_MIGRATION",
        grain="capture_id, source_row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per SOI migration replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_irs_migration.flow_quarantine",
        "silver",
        "IRS_MIGRATION",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or unresolved row; populated only on failure",
        cadence="per SOI migration replay",
        empty_behavior="empty when every row conformed and resolved",
    ),
    _obj(
        "silver_irs_migration.fact_flow",
        "silver",
        "IRS_MIGRATION",
        grain="direction, year_pair, subject_geo_id, counterpart_code, capture_id",
        lineage="silver_irs_migration.flow_revision, silver_ref.dim_geo_entity",
        scope_method="registered files; county flows with both ends resolved and SOI's own categories",
        cadence="per SOI migration replay",
        empty_behavior="a deleted category is withheld with no value, never zero; a flow under SOI's threshold (20 returns; 10 or 20 before 2018-2019) is in its Other flows category",
    ),
    _obj(
        "gold_irs_migration.flow_revision",
        "gold",
        "IRS_MIGRATION",
        grain="direction, year_pair, subject_geo_id, counterpart_code, capture_id (published files only)",
        lineage="silver_irs_migration.fact_flow, control.irs_migration_file",
        scope_method="published files; every capture kept",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_migration.flow_latest",
        "gold",
        "IRS_MIGRATION",
        grain="direction, year_pair, subject_geo_id, counterpart_code (newest capture)",
        lineage="gold_irs_migration.flow_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_migration.total_observation_revision",
        "gold",
        "IRS_MIGRATION",
        grain="metric_key, geo_id, year_pair, capture_id (file totals only)",
        lineage="gold_irs_migration.flow_revision",
        scope_method="the six header rows of each county, one row per measure",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_migration.total_observation_latest",
        "gold",
        "IRS_MIGRATION",
        grain="metric_key, geo_id, year_pair (newest capture)",
        lineage="gold_irs_migration.total_observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_migration.measure_export",
        "publisher",
        "IRS_MIGRATION",
        grain="source_object_key (direction:category:measure)",
        scope_method="registered directions x total categories x measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered, not harvested",
    ),
    _obj(
        "gold_irs_migration.metric_publisher",
        "publisher",
        "IRS_MIGRATION",
        grain="source_object_key (direction:category:measure)",
        lineage="gold_irs_migration.total_observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

_IRS_SOI_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.irs_soi_file",
        "control",
        "IRS_SOI",
        grain="run_id (one run per product and tax year)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered files in irs_soi/registry.py; the newest two years and every year never published",
        cadence="monthly; an unchanged file adds a capture and no observation",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_irs_soi.dim_measure",
        "silver",
        "IRS_SOI",
        grain="measure_id",
        scope_method="the curated items in irs_soi/registry.py, written at replay",
        cadence="per SOI income replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_irs_soi.dim_agi_band",
        "silver",
        "IRS_SOI",
        grain="agi_band",
        scope_method="the AGI bands in irs_soi/registry.py, written at replay",
        cadence="per SOI income replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_irs_soi.observation_revision",
        "silver",
        "IRS_SOI",
        grain="capture_id, source_row_index, measure_id",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per SOI income replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_irs_soi.observation_quarantine",
        "silver",
        "IRS_SOI",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable row; row 0 for a file refused whole",
        cadence="per SOI income replay",
        empty_behavior="empty when every row was read",
    ),
    _obj(
        "silver_irs_soi.fact_observation",
        "silver",
        "IRS_SOI",
        grain="file_kind, metric_key, tax_year, geo_id, capture_id",
        lineage="silver_irs_soi.observation_revision, silver_ref.dim_geo_entity",
        scope_method="registered files; every row read, resolved or unmapped",
        cadence="per SOI income replay",
        empty_behavior="a cell that is not a number is missing with SOI's text, never zero",
    ),
    _obj(
        "gold_irs_soi.observation_revision",
        "gold",
        "IRS_SOI",
        grain="file_kind, metric_key, tax_year, geo_id, capture_id (published files, resolved places)",
        lineage="silver_irs_soi.fact_observation, control.irs_soi_file",
        scope_method="published files; every capture kept",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_soi.observation_latest",
        "gold",
        "IRS_SOI",
        grain="metric_key, geo_id, tax_year (county files first, newest capture)",
        lineage="gold_irs_soi.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_irs_soi.measure_export",
        "publisher",
        "IRS_SOI",
        grain="source_object_key (measure or measure:agi band)",
        scope_method="registered items x AGI bands",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay writes the dimensions",
    ),
    _obj(
        "gold_irs_soi.metric_publisher",
        "publisher",
        "IRS_SOI",
        grain="source_object_key (measure or measure:agi band)",
        lineage="gold_irs_soi.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

_NDCP_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.dol_childcare_file",
        "control",
        "DOL_CHILDCARE",
        grain="run_id (one run per read of a registered NDCP release)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered releases in dol_childcare/registry.py, every one read each month",
        cadence="monthly; an unchanged workbook adds a capture and no price",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.dol_childcare_page",
        "control",
        "DOL_CHILDCARE",
        grain="release, request_key (one API page of a read not yet captured)",
        lineage="",
        scope_method="the pages of a read stopped before its capture, kept to resume it",
        cadence="per read; removed once the read's capture is committed",
        empty_behavior="empty whenever no read is stopped part way",
    ),
    _obj(
        "silver_dol_childcare.price_revision",
        "silver",
        "DOL_CHILDCARE",
        grain="capture_id, source_row_index, metric_key",
        lineage="raw_capture.response_capture",
        scope_method=(
            "deterministic replay of committed captures; a price that repeats the "
            "newest stored one is not stored again"
        ),
        cadence="per NDCP replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_dol_childcare.observation_quarantine",
        "silver",
        "DOL_CHILDCARE",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable row; row 0 for a workbook refused whole",
        cadence="per NDCP replay",
        empty_behavior="empty when every row was read",
    ),
    _obj(
        "silver_dol_childcare.fact_price",
        "silver",
        "DOL_CHILDCARE",
        grain="metric_key, geo_id, study_year, capture_id",
        lineage="silver_dol_childcare.price_revision, silver_ref.dim_geo_entity",
        scope_method="registered releases x eight prices x every county and study year",
        cadence="per NDCP replay",
        empty_behavior="a blank price cell is missing (provider_missing), never zero",
    ),
    _obj(
        "gold_dol_childcare.measure_definition",
        "gold",
        "DOL_CHILDCARE",
        grain="metric_key",
        scope_method="the eight measures in dol_childcare/registry.py",
        cadence="per deploy",
        empty_behavior="never empty",
    ),
    _obj(
        "gold_dol_childcare.observation_revision",
        "gold",
        "DOL_CHILDCARE",
        grain="metric_key, geo_id, study_year, capture_id (published reads, resolved counties)",
        lineage="silver_dol_childcare.fact_price, control.dol_childcare_file",
        scope_method="published reads; every stored price kept",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_dol_childcare.observation_latest",
        "gold",
        "DOL_CHILDCARE",
        grain="metric_key, geo_id, study_year (newest stored price)",
        lineage="gold_dol_childcare.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_dol_childcare.measure_export",
        "publisher",
        "DOL_CHILDCARE",
        grain="source_object_key (metric_key)",
        scope_method="the eight registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty",
    ),
    _obj(
        "gold_dol_childcare.metric_publisher",
        "publisher",
        "DOL_CHILDCARE",
        grain="source_object_key (metric_key)",
        lineage="silver_dol_childcare.fact_price, control.dol_childcare_file",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published read",
    ),
)

_EIA_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.eia_read",
        "control",
        "EIA",
        grain="run_id (one run per read of a window of weeks)",
        lineage="control.ingestion_run",
        scope_method="the window plan_window names: the whole history once, then eight weeks back",
        cadence="weekly",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "control.eia_page",
        "control",
        "EIA",
        grain="run_id, page_index",
        lineage="control.eia_read, raw_capture.response_capture",
        scope_method="every page of every read, in order",
        cadence="weekly",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_eia.price_revision",
        "silver",
        "EIA",
        grain="capture_id, row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per EIA replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_eia.observation_quarantine",
        "silver",
        "EIA",
        grain="capture_id, row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected answer row; populated only on failure",
        cadence="per EIA replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_eia.fact_retail_price",
        "silver",
        "EIA",
        grain="series_id, week_start, capture_id",
        lineage="silver_eia.price_revision, silver_ref.geography_resolution",
        scope_method="registered gasoline grades x every area EIA publishes them for",
        cadence="per EIA replay",
        empty_behavior="a week with no reported price keeps the row as missing, never zero",
    ),
    _obj(
        "silver_eia.energy_price_revision",
        "silver",
        "EIA",
        grain="capture_id, row_index",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures of the energy routes",
        cadence="per EIA replay",
        empty_behavior="empty only before the first energy capture",
    ),
    _obj(
        "silver_eia.fact_energy_price",
        "silver",
        "EIA",
        grain="series_id, period_start, capture_id",
        lineage="silver_eia.energy_price_revision, silver_ref.geography_resolution",
        scope_method=(
            "registered energy routes (residential electricity, natural gas, "
            "heating oil and propane, diesel) x every nation and state area EIA "
            "publishes them for"
        ),
        cadence="per EIA replay",
        empty_behavior=(
            "a period with no reported price keeps the row as missing, never "
            "zero; a summer heating fuel week has no row (not surveyed)"
        ),
    ),
    _obj(
        "gold_eia.observation_revision",
        "gold",
        "EIA",
        grain="series_id, week_start, capture_id (published reads only)",
        lineage="silver_eia.fact_retail_price, silver_eia.fact_energy_price, control.eia_read",
        scope_method="published reads; every reading of a week kept",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_eia.observation_latest",
        "gold",
        "EIA",
        grain="series_id, week_start (newest reading)",
        lineage="gold_eia.observation_revision",
        scope_method="newest-reading projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_eia.measure_export",
        "publisher",
        "EIA",
        grain="source_object_key (EIA product code)",
        lineage="silver_eia.fact_retail_price, silver_eia.fact_energy_price",
        scope_method="registered gasoline grades and energy metrics",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "gold_eia.metric_publisher",
        "publisher",
        "EIA",
        grain="source_object_key (EIA product code)",
        lineage="gold_eia.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published read",
    ),
)

# ---------------------------------------------------------------------------
# Census County Business Patterns.
# ---------------------------------------------------------------------------

_CBP_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_cbp_file",
        "control",
        "CENSUS_CBP",
        grain="run_id (one run per level and year)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered files in census_cbp/registry.py",
        cadence="monthly; an unchanged file adds a capture and no observation",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_census_cbp.observation_revision",
        "silver",
        "CENSUS_CBP",
        grain="capture_id, source_row_index, measure",
        lineage="raw_capture.response_capture",
        scope_method="deterministic replay of committed captures",
        cadence="per County Business Patterns replay",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_census_cbp.observation_quarantine",
        "silver",
        "CENSUS_CBP",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per rejected source row; populated only on failure",
        cadence="per County Business Patterns replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_census_cbp.fact_observation",
        "silver",
        "CENSUS_CBP",
        grain="measure, naics_key, geo_id, year, capture_id",
        lineage="silver_census_cbp.observation_revision, silver_ref.geography_resolution",
        scope_method="registered files x the total and two-digit sectors x four measures",
        cadence="per County Business Patterns replay",
        empty_behavior="a D or S cell keeps its status and no number, never zero; a cell of fewer than three establishments is not published",
    ),
    _obj(
        "gold_census_cbp.measure_definition",
        "gold",
        "CENSUS_CBP",
        grain="measure",
        scope_method="the four registered measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_census_cbp.sector_definition",
        "gold",
        "CENSUS_CBP",
        grain="naics_key",
        scope_method="the total and the two-digit NAICS 2017 sectors",
        cadence="static",
        empty_behavior="never empty: the sectors are registered",
    ),
    _obj(
        "gold_census_cbp.observation_revision",
        "gold",
        "CENSUS_CBP",
        grain="metric_key, geo_id, year, capture_id (published files only)",
        lineage="silver_census_cbp.fact_observation, control.census_cbp_file",
        scope_method="published files; every capture kept",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_census_cbp.observation_latest",
        "gold",
        "CENSUS_CBP",
        grain="metric_key, geo_id, year (newest capture)",
        lineage="gold_census_cbp.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_census_cbp.measure_export",
        "publisher",
        "CENSUS_CBP",
        grain="source_object_key (measure:sector)",
        lineage="gold_census_cbp.measure_definition, gold_census_cbp.sector_definition",
        scope_method="registered measures x sectors",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_census_cbp.metric_publisher",
        "publisher",
        "CENSUS_CBP",
        grain="source_object_key (measure:sector)",
        lineage="gold_census_cbp.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# Census LEHD LODES.
# ---------------------------------------------------------------------------

_LODES_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.census_lodes_slice",
        "control",
        "CENSUS_LODES",
        grain="run_id (one run per state and year)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="registered states x the configured newest years",
        cadence="monthly; an unchanged vintage fetches only its version and checksum list",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.census_lodes_file",
        "control",
        "CENSUS_LODES",
        grain="run_id, family",
        lineage="control.census_lodes_slice, raw_capture.response_capture",
        scope_method="the four registered files of each state-year",
        cadence="per capture",
        empty_behavior="a run whose vintage is unchanged records no file",
    ),
    _obj(
        "silver_census_lodes.quarantine",
        "silver",
        "CENSUS_LODES",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable block row; populated only on failure",
        cadence="per LODES replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_census_lodes.fact_area",
        "silver",
        "CENSUS_LODES",
        grain="run_id, family, column_code, geo_id",
        lineage="control.census_lodes_file, silver_ref.dim_geo_entity",
        scope_method="residence and workplace columns summed from blocks to counties",
        cadence="per LODES replay",
        empty_behavior="a column the Bureau does not publish for the year or job type is not_available, never 0",
    ),
    _obj(
        "silver_census_lodes.fact_flow",
        "silver",
        "CENSUS_LODES",
        grain="run_id, part, home_geo_id, work_geo_id",
        lineage="control.census_lodes_file",
        scope_method="origin-destination block pairs summed to county pairs",
        cadence="per LODES replay",
        empty_behavior="a county pair with no jobs has no row",
    ),
    _obj(
        "gold_census_lodes.measure_definition",
        "gold",
        "CENSUS_LODES",
        grain="measure",
        scope_method="the five registered measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_census_lodes.observation_fact",
        "gold",
        "CENSUS_LODES",
        grain="metric_key, geo_id, year, release_key, run_id",
        lineage="silver_census_lodes.fact_area, silver_census_lodes.fact_flow",
        scope_method="county and state sums of each published state-year",
        cadence="per publication (refresh_observation_fact)",
        empty_behavior="empty only before the first published state-year",
    ),
    _obj(
        "gold_census_lodes.coverage_gap",
        "gold",
        "CENSUS_LODES",
        grain="run_id, metric_key",
        lineage="gold_census_lodes.observation_fact",
        scope_method=(
            "published state-years whose state total of jobs or resident "
            "workers is under a tenth of the state's upper-quartile year "
            "(LEHD had not yet covered that file), and residence totals of "
            "state-years with no workplace total; the measures the file "
            "feeds are not served"
        ),
        cadence="rebuilt with every refresh_observation_fact",
        empty_behavior="empty when every published state-year was covered",
    ),
    _obj(
        "gold_census_lodes.observation_revision",
        "gold",
        "CENSUS_LODES",
        grain="metric_key, geo_id, year, run_id (published vintages only)",
        lineage="gold_census_lodes.observation_fact",
        scope_method=(
            "published state-years; measures a coverage gap hides left out; "
            "every vintage kept"
        ),
        cadence="per publication",
        empty_behavior="empty only before the first published state-year",
    ),
    _obj(
        "gold_census_lodes.observation_latest",
        "gold",
        "CENSUS_LODES",
        grain="metric_key, geo_id, year (newest vintage)",
        lineage="gold_census_lodes.observation_revision",
        scope_method="newest-vintage projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published state-year",
    ),
    _obj(
        "gold_census_lodes.measure_export",
        "publisher",
        "CENSUS_LODES",
        grain="source_object_key (measure)",
        lineage="gold_census_lodes.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_census_lodes.metric_publisher",
        "publisher",
        "CENSUS_LODES",
        grain="source_object_key (measure)",
        lineage="gold_census_lodes.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published state-year",
    ),
)

# ---------------------------------------------------------------------------
# EPA air quality (AirData annual monitor files).
# ---------------------------------------------------------------------------

_AQS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.epa_aqs_file",
        "control",
        "EPA_AQS",
        grain="run_id (one run per read of a year's file)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered AirData annual monitor years",
        cadence="monthly; a read whose bytes equal the year's last published capture is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_epa_aqs.quarantine",
        "silver",
        "EPA_AQS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated monitor row; populated only on failure",
        cadence="per EPA replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_epa_aqs.monitor_fact",
        "silver",
        "EPA_AQS",
        grain="run_id, monitor_id, sample_duration, pollutant_standard, event_type",
        lineage="control.epa_aqs_file, silver_ref.dim_geo_entity",
        scope_method="every in-scope monitor-year row of every replayed file",
        cadence="per EPA replay",
        empty_behavior="an empty statistic is missing, never 0",
    ),
    _obj(
        "gold_epa_aqs.measure_definition",
        "gold",
        "EPA_AQS",
        grain="measure",
        scope_method="the two published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_epa_aqs.monitor_observation",
        "gold",
        "EPA_AQS",
        grain="run_id, monitor_id, sample_duration, pollutant_standard, event_type",
        lineage="silver_epa_aqs.monitor_fact, control.epa_aqs_file",
        scope_method="published monitor-year rows: the lineage of every county figure",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_epa_aqs.observation_revision",
        "gold",
        "EPA_AQS",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_epa_aqs.monitor_observation",
        scope_method="the highest complete monitor per county, year and read",
        cadence="per publication",
        empty_behavior="a county with no complete monitor has no row",
    ),
    _obj(
        "gold_epa_aqs.observation_latest",
        "gold",
        "EPA_AQS",
        grain="metric_key, geo_id, year (newest read)",
        lineage="gold_epa_aqs.observation_revision",
        scope_method="newest-read projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_epa_aqs.measure_export",
        "publisher",
        "EPA_AQS",
        grain="source_object_key (measure)",
        lineage="gold_epa_aqs.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_epa_aqs.metric_publisher",
        "publisher",
        "EPA_AQS",
        grain="source_object_key (measure)",
        lineage="gold_epa_aqs.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# NOAA U.S. Climate Normals 1991-2020 (annual/seasonal, by station).
# ---------------------------------------------------------------------------

_NORMALS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.noaa_normals_file",
        "control",
        "NOAA_NORMALS",
        grain="run_id (one run per read of the archive)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered 1991-2020 annual/seasonal archive",
        cadence="quarterly; a read whose bytes equal the last published capture is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_noaa_normals.quarantine",
        "silver",
        "NOAA_NORMALS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated station file; populated only on failure",
        cadence="per normals replay",
        empty_behavior="empty when every station file conformed",
    ),
    _obj(
        "silver_noaa_normals.station",
        "silver",
        "NOAA_NORMALS",
        grain="run_id, station_id",
        lineage="control.noaa_normals_file, silver_ref.dim_geo_geometry_version",
        scope_method="every station of every replayed archive, with its assigned county and boundary vintage",
        cadence="per normals replay",
        empty_behavior="a station outside every county is kept, unmapped with its reason",
    ),
    _obj(
        "silver_noaa_normals.station_normal",
        "silver",
        "NOAA_NORMALS",
        grain="run_id, station_id, variable",
        lineage="silver_noaa_normals.station",
        scope_method="every registered annual normal a station publishes",
        cadence="per normals replay",
        empty_behavior="a withheld normal is missing or not applicable, never 0",
    ),
    _obj(
        "silver_noaa_normals.station_monthly_normal",
        "silver",
        "NOAA_NORMALS",
        grain="run_id, station_id, variable, month",
        lineage="silver_noaa_normals.station",
        scope_method="every registered monthly normal a station publishes, one row per calendar month",
        cadence="per normals replay",
        empty_behavior="a withheld normal is missing or not applicable, never 0",
    ),
    _obj(
        "gold_noaa_normals.measure_definition",
        "gold",
        "NOAA_NORMALS",
        grain="measure",
        scope_method="the six annual and seven monthly published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_noaa_normals.station_observation",
        "gold",
        "NOAA_NORMALS",
        grain="run_id, station_id, variable",
        lineage="silver_noaa_normals.station_normal, silver_noaa_normals.station, control.noaa_normals_file",
        scope_method="published station normals: the lineage of every county figure",
        cadence="per publication",
        empty_behavior="empty only before the first published archive",
    ),
    _obj(
        "gold_noaa_normals.station_monthly_observation",
        "gold",
        "NOAA_NORMALS",
        grain="run_id, station_id, variable, month",
        lineage="silver_noaa_normals.station_monthly_normal, silver_noaa_normals.station, control.noaa_normals_file",
        scope_method="published monthly station normals: the lineage of every monthly county figure",
        cadence="per publication",
        empty_behavior="empty only before the first published monthly archive",
    ),
    _obj(
        "gold_noaa_normals.observation_revision",
        "gold",
        "NOAA_NORMALS",
        grain="metric_key, geo_id, year, month, run_id",
        lineage="gold_noaa_normals.station_observation, gold_noaa_normals.station_monthly_observation",
        scope_method="the mean of standard or representative stations per county and read",
        cadence="per publication",
        empty_behavior="a county with no such station has no row",
    ),
    _obj(
        "gold_noaa_normals.observation_latest",
        "gold",
        "NOAA_NORMALS",
        grain="metric_key, geo_id, year, month (newest read)",
        lineage="gold_noaa_normals.observation_revision",
        scope_method="newest-read projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published archive",
    ),
    _obj(
        "gold_noaa_normals.measure_export",
        "publisher",
        "NOAA_NORMALS",
        grain="source_object_key (measure)",
        lineage="gold_noaa_normals.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_noaa_normals.metric_publisher",
        "publisher",
        "NOAA_NORMALS",
        grain="source_object_key (measure)",
        lineage="gold_noaa_normals.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published archive",
    ),
)

# ---------------------------------------------------------------------------
# Monthly Treasury Statement, Table 9: federal receipts and outlays, nation.
# ---------------------------------------------------------------------------

_TREASURY_MTS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.treasury_mts_page",
        "control",
        "TREASURY_MTS",
        grain="run_id, page_number",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="every page of a Table 9 read from three months before the newest published statement",
        cadence="monthly",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_treasury_mts.quarantine",
        "silver",
        "TREASURY_MTS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated statement line; populated only on failure",
        cadence="per Table 9 replay",
        empty_behavior="empty when every line conformed",
    ),
    _obj(
        "silver_treasury_mts.statement_line",
        "silver",
        "TREASURY_MTS",
        grain="record_date, line_code",
        lineage="control.treasury_mts_page, raw_capture.response_capture",
        scope_method="the current published row of every statement month and line; a heading line is missing",
        cadence="per Table 9 replay; only changed or new lines are written",
        empty_behavior="a heading line's null carries no number, never 0",
    ),
    _obj(
        "silver_treasury_mts.statement_line_revision",
        "silver",
        "TREASURY_MTS",
        grain="record_date, line_code, run_id",
        lineage="silver_treasury_mts.statement_line",
        scope_method="every row a later read replaced, as it was published",
        cadence="per Table 9 replay",
        empty_behavior="empty until Treasury restates a published month",
    ),
    _obj(
        "gold_treasury_mts.line_definition",
        "gold",
        "TREASURY_MTS",
        grain="line_code",
        scope_method="the registered Table 9 lines (receipts 20 to 120, outlays 140 to 340)",
        cadence="static",
        empty_behavior="never empty: the lines are registered",
    ),
    _obj(
        "gold_treasury_mts.statement_line_revision",
        "gold",
        "TREASURY_MTS",
        grain="record_date, line_code, run_id",
        lineage="silver_treasury_mts.statement_line, silver_treasury_mts.statement_line_revision, control.treasury_mts_page",
        scope_method="every statement line of a published page, current and replaced",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_treasury_mts.observation_revision",
        "gold",
        "TREASURY_MTS",
        grain="metric_key, year, run_id",
        lineage="gold_treasury_mts.statement_line_revision",
        scope_method="every published fiscal-year total (September fiscal-year-to-date column), current and replaced",
        cadence="per publication",
        empty_behavior="a fiscal year with no September statement yet has no row",
    ),
    _obj(
        "gold_treasury_mts.observation_latest",
        "gold",
        "TREASURY_MTS",
        grain="metric_key, year",
        lineage="silver_treasury_mts.statement_line, control.treasury_mts_page",
        scope_method="the current published fiscal-year total of each registered line",
        cadence="per publication",
        empty_behavior="a fiscal year with no September statement yet has no row",
    ),
    _obj(
        "gold_treasury_mts.outlays_by_function",
        "gold",
        "TREASURY_MTS",
        grain="period_kind, statement_date, line_code",
        lineage="silver_treasury_mts.statement_line, control.treasury_mts_page, gold_treasury_mts.line_definition",
        scope_method="each budget function's outlays and share of total outlays: fiscal years, the open fiscal year to date, months",
        cadence="per publication",
        empty_behavior="a share is null with unavailable_reason when the line or the total is not published",
    ),
    _obj(
        "gold_treasury_mts.measure_export",
        "publisher",
        "TREASURY_MTS",
        grain="source_object_key (measure)",
        lineage="gold_treasury_mts.line_definition",
        scope_method="registered lines",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_treasury_mts.metric_publisher",
        "publisher",
        "TREASURY_MTS",
        grain="source_object_key (measure)",
        lineage="gold_treasury_mts.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published September statement",
    ),
)

# ---------------------------------------------------------------------------
# USAspending federal award obligations by place of performance.
# ---------------------------------------------------------------------------

_USASPENDING_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.usaspending_request",
        "control",
        "USASPENDING",
        grain="run_id, fiscal_year, geo_layer, cut_kind, cut_key",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="every geography read and agency-list page of the fiscal years a run works on",
        cadence="weekly; history reads continue from requests never captured",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_usaspending.quarantine",
        "silver",
        "USASPENDING",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated place or agency; populated only on failure",
        cadence="per USAspending replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_usaspending.agency_year",
        "silver",
        "USASPENDING",
        grain="fiscal_year, agency_code",
        lineage="control.usaspending_request, raw_capture.response_capture",
        scope_method="the awarding agencies USAspending names for each fiscal year",
        cadence="per USAspending replay; only changed agencies are written",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_usaspending.geography_amount",
        "silver",
        "USASPENDING",
        grain="fiscal_year, geo_layer, cut_kind, cut_key, shape_code",
        lineage="control.usaspending_request, raw_capture.response_capture",
        scope_method="the current published obligations of every request key and place; an empty shape code is kept unsupported",
        cadence="per USAspending replay; only changed, new or withdrawn rows are written",
        empty_behavior="a null amount carries no number, never 0",
    ),
    _obj(
        "silver_usaspending.geography_amount_revision",
        "silver",
        "USASPENDING",
        grain="fiscal_year, geo_layer, cut_kind, cut_key, shape_code, run_id",
        lineage="silver_usaspending.geography_amount",
        scope_method="every row a later answer replaced or no longer listed, as it was published",
        cadence="per USAspending replay",
        empty_behavior="empty until a fiscal year is read again with a change",
    ),
    _obj(
        "gold_usaspending.measure_definition",
        "gold",
        "USASPENDING",
        grain="measure",
        scope_method="the registered measures: all awards and five award type groups",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_usaspending.geography_amount_served",
        "gold",
        "USASPENDING",
        grain="fiscal_year, geo_layer, cut_kind, cut_key, shape_code, run_id",
        lineage="silver_usaspending.geography_amount, silver_usaspending.geography_amount_revision, control.usaspending_request, silver_ref.dim_geo_entity",
        scope_method="every placed, published row, current and replaced",
        cadence="per publication",
        empty_behavior="a place the shared geography does not hold has no row",
    ),
    _obj(
        "gold_usaspending.observation_revision",
        "gold",
        "USASPENDING",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_usaspending.geography_amount_served",
        scope_method="every published fiscal-year amount of each measure, current and replaced",
        cadence="per publication",
        empty_behavior="a place the shared geography does not hold has no row",
    ),
    _obj(
        "gold_usaspending.observation_latest",
        "gold",
        "USASPENDING",
        grain="metric_key, geo_id, year",
        lineage="silver_usaspending.geography_amount, control.usaspending_request, silver_ref.dim_geo_entity",
        scope_method="the current published amount of each measure, place and fiscal year",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_usaspending.awards_by_award_type",
        "gold",
        "USASPENDING",
        grain="fiscal_year, geo_id, award_group",
        lineage="gold_usaspending.geography_amount_served",
        scope_method="each award type group's obligations and share of the place's all-award total",
        cadence="per publication",
        empty_behavior="a share is null with unavailable_reason when the total is not published",
    ),
    _obj(
        "gold_usaspending.awards_by_agency",
        "gold",
        "USASPENDING",
        grain="fiscal_year, geo_id, agency_code",
        lineage="gold_usaspending.geography_amount_served",
        scope_method="each awarding agency's obligations and share of the place's all-award total",
        cadence="per publication",
        empty_behavior="a share is null with unavailable_reason when the total is not published",
    ),
    _obj(
        "gold_usaspending.measure_export",
        "publisher",
        "USASPENDING",
        grain="source_object_key (measure)",
        lineage="gold_usaspending.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_usaspending.metric_publisher",
        "publisher",
        "USASPENDING",
        grain="source_object_key (measure)",
        lineage="gold_usaspending.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published read",
    ),
)

# ---------------------------------------------------------------------------
# NOAA nClimDiv county monthly temperature and precipitation, 1895 onward.
# ---------------------------------------------------------------------------

_CLIMDIV_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.noaa_climdiv_file",
        "control",
        "NOAA_CLIMDIV",
        grain="run_id, file_element",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the newest county file per registered element the NCEI directory lists",
        cadence="monthly; a file name already published is already_loaded and is not downloaded",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_noaa_climdiv.quarantine",
        "silver",
        "NOAA_CLIMDIV",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable, out-of-range or repeated county line; populated only on failure",
        cadence="per nClimDiv replay",
        empty_behavior="empty when every line conformed",
    ),
    _obj(
        "silver_noaa_climdiv.county_month",
        "silver",
        "NOAA_CLIMDIV",
        grain="ncei_state_code, county_fips, measure, year, month",
        lineage="control.noaa_climdiv_file, raw_capture.response_capture, silver_ref.dim_geo_entity",
        scope_method="the current published value of every county month; a month NCEI has not published is missing",
        cadence="per nClimDiv replay; only changed or new months are written",
        empty_behavior="a missing month carries no number, never 0",
    ),
    _obj(
        "silver_noaa_climdiv.county_month_revision",
        "silver",
        "NOAA_CLIMDIV",
        grain="ncei_state_code, county_fips, measure, year, month, run_id",
        lineage="silver_noaa_climdiv.county_month",
        scope_method="every value a later release replaced, as it was published",
        cadence="per nClimDiv replay",
        empty_behavior="empty until NCEI revises a published month",
    ),
    _obj(
        "gold_noaa_climdiv.measure_definition",
        "gold",
        "NOAA_CLIMDIV",
        grain="measure",
        scope_method="the six registered monthly measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_noaa_climdiv.observation_revision",
        "gold",
        "NOAA_CLIMDIV",
        grain="metric_key, geo_id, year, month, run_id",
        lineage="silver_noaa_climdiv.county_month, silver_noaa_climdiv.county_month_revision, control.noaa_climdiv_file",
        scope_method="every published value of a resolved county month, current and replaced",
        cadence="per publication",
        empty_behavior="a county the shared geography does not hold has no row",
    ),
    _obj(
        "gold_noaa_climdiv.observation_latest",
        "gold",
        "NOAA_CLIMDIV",
        grain="metric_key, geo_id, year, month",
        lineage="silver_noaa_climdiv.county_month, control.noaa_climdiv_file",
        scope_method="the current published value of each resolved county month",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_noaa_climdiv.measure_export",
        "publisher",
        "NOAA_CLIMDIV",
        grain="source_object_key (measure)",
        lineage="gold_noaa_climdiv.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_noaa_climdiv.metric_publisher",
        "publisher",
        "NOAA_CLIMDIV",
        grain="source_object_key (measure)",
        lineage="gold_noaa_climdiv.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# NOAA Storm Events Database and NWS zone-county files.
# ---------------------------------------------------------------------------

_STORM_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.noaa_storm_events_file",
        "control",
        "NOAA_STORM_EVENTS",
        grain="run_id, file_name",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the NWS zone-county files and the newest details file of every year the listings name",
        cadence="monthly; a file name already published is already_loaded and is not downloaded",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_noaa_storm_events.quarantine",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated event or zone row; populated only on failure",
        cadence="per Storm Events replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_noaa_storm_events.zone_county",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="zone_file, state, zone, county_fips5",
        lineage="control.noaa_storm_events_file, raw_capture.response_capture, silver_ref.dim_geo_entity",
        scope_method="every zone and county row of every published NWS zone-county file",
        cadence="per zone-county file",
        empty_behavior="empty only before the first read",
    ),
    _obj(
        "silver_noaa_storm_events.event",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="event_id",
        lineage="control.noaa_storm_events_file, raw_capture.response_capture",
        scope_method="the current published version of every event; withdrawn events kept and not counted",
        cadence="per Storm Events replay; only changed or new events are written",
        empty_behavior="a blank death, injury or damage field is not reported, never 0",
    ),
    _obj(
        "silver_noaa_storm_events.event_revision",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="event_id, run_id, superseded_by_run_id",
        lineage="silver_noaa_storm_events.event",
        scope_method="every event version a later file replaced or withdrew",
        cadence="per Storm Events replay",
        empty_behavior="empty until NCEI revises a published year",
    ),
    _obj(
        "silver_noaa_storm_events.event_place",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="event_id, geo_id",
        lineage="silver_noaa_storm_events.event, silver_noaa_storm_events.zone_county, silver_ref.dim_geo_entity",
        scope_method="each county a current event is counted in: its own county, or every county of a matched zone",
        cadence="per Storm Events replay; only changed placements are written",
        empty_behavior="an unplaced, withdrawn or marine event has no row",
    ),
    _obj(
        "silver_noaa_storm_events.place_year",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="metric_key, geo_id, year",
        lineage="silver_noaa_storm_events.event, silver_noaa_storm_events.event_place",
        scope_method="counts and impact sums per county, state and nation, year and measure",
        cadence="per Storm Events replay; only changed figures are written",
        empty_behavior="a place and year with no reported event of a type has no row",
    ),
    _obj(
        "silver_noaa_storm_events.state_year",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="state_fips, year",
        lineage="silver_noaa_storm_events.event",
        scope_method="per state code and year, events reported and where they were counted",
        cadence="per Storm Events replay; only changed counts are written",
        empty_behavior="a state and year with no reported event has no row",
    ),
    _obj(
        "silver_noaa_storm_events.event_type",
        "silver",
        "NOAA_STORM_EVENTS",
        grain="event_type_key",
        lineage="silver_noaa_storm_events.place_year",
        scope_method="every event type a replay has counted",
        cadence="per Storm Events replay",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_noaa_storm_events.recording_era",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="first_year",
        scope_method="the three recording eras of the Storm Events Database",
        cadence="static",
        empty_behavior="never empty: the eras are registered",
    ),
    _obj(
        "gold_noaa_storm_events.place_kind",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="geo_type",
        scope_method="the geography types counts are kept for",
        cadence="static",
        empty_behavior="never empty: the types are registered",
    ),
    _obj(
        "gold_noaa_storm_events.measure_definition",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="measure",
        lineage="silver_noaa_storm_events.event_type",
        scope_method="one count measure per published event type, all types, and six impact measures",
        cadence="per publication",
        empty_behavior="never empty: the impact measures are registered",
    ),
    _obj(
        "gold_noaa_storm_events.year_release",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="year",
        lineage="control.noaa_storm_events_file",
        scope_method="the newest published details file of every year",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_noaa_storm_events.observation_revision",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="metric_key, geo_id, year",
        lineage="silver_noaa_storm_events.place_year, gold_noaa_storm_events.year_release",
        scope_method="every count and impact of a year with a published file",
        cadence="per publication",
        empty_behavior="a year with no published file has no row",
    ),
    _obj(
        "gold_noaa_storm_events.observation_latest",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="metric_key, geo_id, year",
        lineage="gold_noaa_storm_events.observation_revision",
        scope_method="the current count and impact of each place, year and measure",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_noaa_storm_events.event_detail",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="geo_id, event_id",
        lineage="silver_noaa_storm_events.event_place, silver_noaa_storm_events.event",
        scope_method="every current event counted in a county, as NCEI published it",
        cadence="per publication",
        empty_behavior="a county with no placed event has no row",
    ),
    _obj(
        "gold_noaa_storm_events.state_coverage",
        "gold",
        "NOAA_STORM_EVENTS",
        grain="geo_id, year",
        lineage="silver_noaa_storm_events.state_year, gold_noaa_storm_events.year_release",
        scope_method="per state and year, events reported and where they were counted",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_noaa_storm_events.measure_export",
        "publisher",
        "NOAA_STORM_EVENTS",
        grain="source_object_key (measure)",
        lineage="gold_noaa_storm_events.measure_definition",
        scope_method="registered and published measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the impact measures are registered",
    ),
    _obj(
        "gold_noaa_storm_events.metric_publisher",
        "publisher",
        "NOAA_STORM_EVENTS",
        grain="source_object_key (measure)",
        lineage="gold_noaa_storm_events.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# FCC Broadband Data Collection (fixed availability summaries).
# ---------------------------------------------------------------------------

_BDC_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.fcc_bdc_read",
        "control",
        "FCC_BDC",
        grain="run_id (one run per read of a registered vintage)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered December 31 availability vintages",
        cadence="monthly; a read whose files equal the vintage's last published read is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.fcc_bdc_file",
        "control",
        "FCC_BDC",
        grain="run_id, slice_key (one row per downloaded file)",
        lineage="control.fcc_bdc_read, raw_capture.response_capture",
        scope_method="each read's national other-geographies summary and each state's place summary",
        cadence="monthly, with each read",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_fcc_bdc.quarantine",
        "silver",
        "FCC_BDC",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated row; populated only on failure",
        cadence="per FCC replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_fcc_bdc.availability_row",
        "silver",
        "FCC_BDC",
        grain="run_id, geo_id, technology",
        lineage="control.fcc_bdc_file, silver_ref.dim_geo_entity",
        scope_method="total-area residential rows for the registered technologies at the nation, states, counties and places",
        cadence="per FCC replay",
        empty_behavior="a share with no units is missing (no_units), never 0",
    ),
    _obj(
        "gold_fcc_bdc.measure_definition",
        "gold",
        "FCC_BDC",
        grain="measure",
        scope_method="the six published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_fcc_bdc.availability_observation",
        "gold",
        "FCC_BDC",
        grain="run_id, geo_id, technology",
        lineage="silver_fcc_bdc.availability_row, control.fcc_bdc_read, control.fcc_bdc_file",
        scope_method="published rows with their file revision: the lineage of every served figure",
        cadence="per publication",
        empty_behavior="empty only before the first published vintage",
    ),
    _obj(
        "gold_fcc_bdc.observation_revision",
        "gold",
        "FCC_BDC",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_fcc_bdc.availability_observation",
        scope_method="every published read's measures by geography",
        cadence="per publication",
        empty_behavior="empty only before the first published vintage",
    ),
    _obj(
        "gold_fcc_bdc.observation_latest",
        "gold",
        "FCC_BDC",
        grain="metric_key, geo_id, year (newest read)",
        lineage="gold_fcc_bdc.observation_revision",
        scope_method="newest-read projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published vintage",
    ),
    _obj(
        "gold_fcc_bdc.measure_export",
        "publisher",
        "FCC_BDC",
        grain="source_object_key (measure)",
        lineage="gold_fcc_bdc.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_fcc_bdc.metric_publisher",
        "publisher",
        "FCC_BDC",
        grain="source_object_key (measure)",
        lineage="gold_fcc_bdc.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published vintage",
    ),
)

# ---------------------------------------------------------------------------
# FEMA National Risk Index and disaster declarations.
# ---------------------------------------------------------------------------

_FEMA_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.fema_nri_run",
        "control",
        "FEMA_NRI",
        grain="run_id (one run per read of a stream)",
        lineage="control.ingestion_run",
        scope_method="the two FEMA streams: the NRI county layer and OpenFEMA declarations",
        cadence="daily; an NRI read whose pages match the last published read is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.fema_nri_page",
        "control",
        "FEMA_NRI",
        grain="run_id, page_index",
        lineage="control.fema_nri_run, raw_capture.response_capture",
        scope_method="every committed page of every read",
        cadence="per capture",
        empty_behavior="a run with no page failed and was withdrawn",
    ),
    _obj(
        "silver_fema_nri.quarantine",
        "silver",
        "FEMA_NRI",
        grain="capture_id, record_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated record; populated only on failure",
        cadence="per FEMA replay",
        empty_behavior="empty when every record conformed",
    ),
    _obj(
        "silver_fema_nri.nri_fact",
        "silver",
        "FEMA_NRI",
        grain="run_id, geo_id, field",
        lineage="control.fema_nri_page, silver_ref.dim_geo_entity",
        scope_method="every registered NRI field of every county of a replayed read",
        cadence="per FEMA replay",
        empty_behavior="a field whose rating is not a measurement carries its status and no number",
    ),
    _obj(
        "silver_fema_nri.declaration_revision",
        "silver",
        "FEMA_NRI",
        grain="declaration_id, revision_hash",
        lineage="control.fema_nri_page, silver_ref.dim_geo_entity",
        scope_method="every revision of every declaration area row read",
        cadence="per FEMA replay",
        empty_behavior="a statewide or tribal-area row is kept as an area, never a county",
    ),
    _obj(
        "gold_fema_nri.measure_definition",
        "gold",
        "FEMA_NRI",
        grain="measure",
        scope_method="the twenty-seven published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_fema_nri.nri_observation",
        "gold",
        "FEMA_NRI",
        grain="metric_key, geo_id, run_id (published NRI reads)",
        lineage="silver_fema_nri.nri_fact, control.fema_nri_run",
        scope_method="published NRI reads; every version kept",
        cadence="per publication",
        empty_behavior="empty only before the first published NRI read",
    ),
    _obj(
        "gold_fema_nri.declaration_count",
        "gold",
        "FEMA_NRI",
        grain="metric_key, geo_id, year",
        lineage="silver_fema_nri.declaration_revision, control.fema_nri_run",
        scope_method="distinct declarations per county, year and type from the newest revision of each row",
        cadence="per publication",
        empty_behavior="a county-year with no declaration has no row",
    ),
    _obj(
        "gold_fema_nri.declaration_count_by_incident",
        "gold",
        "FEMA_NRI",
        grain="metric_key, geo_id, year",
        lineage="silver_fema_nri.declaration_revision, control.fema_nri_run",
        scope_method="distinct declarations of any type per county, year and FEMA incident type from the newest revision of each row",
        cadence="per publication",
        empty_behavior="a county-year with no declaration of the incident type has no row",
    ),
    _obj(
        "gold_fema_nri.observation_revision",
        "gold",
        "FEMA_NRI",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_fema_nri.nri_observation, gold_fema_nri.declaration_count, gold_fema_nri.declaration_count_by_incident",
        scope_method="both streams in the observation shape",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_fema_nri.observation_latest",
        "gold",
        "FEMA_NRI",
        grain="metric_key, geo_id, year (newest release)",
        lineage="gold_fema_nri.observation_revision",
        scope_method="newest-release projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_fema_nri.measure_export",
        "publisher",
        "FEMA_NRI",
        grain="source_object_key (measure)",
        lineage="gold_fema_nri.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_fema_nri.metric_publisher",
        "publisher",
        "FEMA_NRI",
        grain="source_object_key (measure)",
        lineage="gold_fema_nri.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published read",
    ),
)

# ---------------------------------------------------------------------------
# Elections: seat terms, governors and MEDSL results.
# ---------------------------------------------------------------------------

_ELECTIONS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.elections_run",
        "control",
        "ELECTIONS",
        grain="run_id (one run per read of a stream)",
        lineage="control.ingestion_run",
        scope_method="the six streams: legislators, governors and four MEDSL results files",
        cadence="monthly; a read whose files match the last published read is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.elections_file",
        "control",
        "ELECTIONS",
        grain="run_id, file_index",
        lineage="control.elections_run, raw_capture.response_capture",
        scope_method="every committed file of every read",
        cadence="per capture",
        empty_behavior="a run with no file failed and was withdrawn",
    ),
    _obj(
        "silver_elections.quarantine",
        "silver",
        "ELECTIONS",
        grain="capture_id, record_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated record; populated only on failure",
        cadence="per elections replay",
        empty_behavior="empty when every record conformed",
    ),
    _obj(
        "silver_elections.seat_term",
        "silver",
        "ELECTIONS",
        grain="run_id, term_key",
        lineage="control.elections_file, silver_ref.dim_geo_entity",
        scope_method="every congressional and governor term span ending on or after 1969-01-01",
        cadence="per elections replay",
        empty_behavior="a term whose party changed is one span per affiliation",
    ),
    _obj(
        "silver_elections.candidate_result",
        "silver",
        "ELECTIONS",
        grain="run_id, result_key",
        lineage="control.elections_file, silver_ref.dim_geo_entity",
        scope_method="every MEDSL row of a replayed results file",
        cadence="per elections replay",
        empty_behavior="a House row's area is its district, kept and never served as a place",
    ),
    _obj(
        "gold_elections.office_definition",
        "gold",
        "ELECTIONS",
        grain="office",
        lineage="",
        scope_method="the four offices",
        cadence="static",
        empty_behavior="never empty: the offices are registered",
    ),
    _obj(
        "gold_elections.party_definition",
        "gold",
        "ELECTIONS",
        grain="party_code",
        lineage="",
        scope_method="the four party codes",
        cadence="static",
        empty_behavior="never empty: the parties are registered",
    ),
    _obj(
        "gold_elections.current_read",
        "gold",
        "ELECTIONS",
        grain="stream",
        lineage="control.elections_run",
        scope_method="the newest published read of each stream",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_elections.seat_term",
        "gold",
        "ELECTIONS",
        grain="term_key (current reads)",
        lineage="silver_elections.seat_term, gold_elections.current_read",
        scope_method="resolved seat-term spans of the current legislators and governors reads",
        cadence="per publication",
        empty_behavior="empty only before the first published read",
    ),
    _obj(
        "gold_elections.candidate_tally",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, area, candidate",
        lineage="silver_elections.candidate_result, control.elections_run",
        scope_method="every published read; one mode per area, filtered by run_id when stored",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.contest_tally",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, area",
        lineage="gold_elections.candidate_tally",
        scope_method="contest totals of every published read, stored per read by sync_contest_result",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.contest_result_store",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, area",
        lineage="gold_elections.contest_tally",
        scope_method="contest rows of the current reads, written once when a read is published",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.candidate_total",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, area, candidate",
        lineage="gold_elections.candidate_tally, gold_elections.current_read",
        scope_method="one mode per area: the TOTAL line where published, else the sum of modes",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.contest_result",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, area",
        lineage="gold_elections.contest_result_store, gold_elections.current_read",
        scope_method="major-party votes, total votes and the leading party per contest and area",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "silver_elections.district_county_share",
        "silver",
        "ELECTIONS",
        grain="run_id, plan_key, state_fips, district, county_fips",
        lineage="raw_capture.response_capture, control.elections_file",
        scope_method="the census population of each county piece of each House district, per tabulated plan",
        cadence="once per registered plan",
        empty_behavior="empty only before the first published district read",
    ),
    _obj(
        "gold_elections.district_plan_definition",
        "gold",
        "ELECTIONS",
        grain="plan_key",
        lineage="",
        scope_method="the Census tabulations of House plans by county piece",
        cadence="static",
        empty_behavior="never empty: the plans are registered",
    ),
    _obj(
        "gold_elections.house_plan_year",
        "gold",
        "ELECTIONS",
        grain="election_year",
        lineage="gold_elections.district_plan_definition",
        scope_method="the plan each House general election from 2006 was held under",
        cadence="static",
        empty_behavior="never empty: the years are registered",
    ),
    _obj(
        "gold_elections.district_county_share",
        "gold",
        "ELECTIONS",
        grain="plan_key, state_code, district, geo_id",
        lineage="silver_elections.district_county_share, control.elections_run",
        scope_method="newest published read of each plan, resolved counties only",
        cadence="once per registered plan",
        empty_behavior="empty only before the first published district read",
    ),
    _obj(
        "gold_elections.precinct_county_check",
        "gold",
        "ELECTIONS",
        grain="run_id, office, election_year, stage, special, state_code",
        lineage="gold_elections.contest_result_store, gold_elections.current_read",
        scope_method="each state's county sums from the precinct read against the statewide file's count",
        cadence="per publication",
        empty_behavior="empty only before the first published precinct read",
    ),
    _obj(
        "gold_elections.county_house_district",
        "gold",
        "ELECTIONS",
        grain="geo_id, election_year, district",
        lineage="gold_elections.district_county_share, gold_elections.house_plan_year, "
        "gold_elections.contest_result",
        scope_method="each House district covering a county from 2006, its population share and the district's result",
        cadence="per publication",
        empty_behavior="empty only before the first published district read",
    ),
    _obj(
        "gold_elections.measure_definition",
        "gold",
        "ELECTIONS",
        grain="measure",
        lineage="",
        scope_method="the three published presidential measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_elections.observation_revision",
        "gold",
        "ELECTIONS",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_elections.contest_result",
        scope_method="presidential general-election measures by county and state in the observation shape",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.observation_latest",
        "gold",
        "ELECTIONS",
        grain="metric_key, geo_id, year (newest release)",
        lineage="gold_elections.observation_revision",
        scope_method="newest-release projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.measure_export",
        "publisher",
        "ELECTIONS",
        grain="source_object_key (measure)",
        lineage="gold_elections.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_elections.metric_publisher",
        "publisher",
        "ELECTIONS",
        grain="source_object_key (measure)",
        lineage="gold_elections.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published results read",
    ),
    _obj(
        "gold_elections.lean_measure_definition",
        "gold",
        "ELECTIONS",
        grain="measure",
        scope_method="the five measures a lean group compares, one at a time (ADR-0014)",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_elections.lean_band_definition",
        "gold",
        "ELECTIONS",
        grain="lean_band",
        scope_method="the four bands of the window-start two-party margin",
        cadence="static",
        empty_behavior="never empty: the bands are registered",
    ),
    _obj(
        "gold_elections.lean_peer_definition",
        "gold",
        "ELECTIONS",
        grain="peer_type",
        scope_method="the peer groups a lean comparison can be narrowed to",
        cadence="static",
        empty_behavior="never empty: the peer types are registered",
    ),
    _obj(
        "gold_elections.lean_refresh",
        "gold",
        "ELECTIONS",
        grain="refresh_id",
        scope_method="one row per daily rebuild check, rebuilt or unchanged",
        cadence="daily (elections_lean_groups)",
        empty_behavior="empty only before the first rebuild check",
    ),
    _obj(
        "gold_elections.lean_place_change",
        "gold",
        "ELECTIONS",
        grain="window_start_year, window_end_year, measure, geo_id",
        lineage="gold_elections.observation_latest, gold_bea.observation_latest, "
        "gold_bls_qcew.observation_latest, gold_census_sae.estimate_latest, "
        "gold_bls.provider_annual_average, gold_fred.fact_fred_observation, "
        "gold_usda_ers.observation_latest, gold_census_govfin.tax_burden",
        scope_method="every county with a presidential vote at the window's start and the "
        "measure at both ends, windows between election years from 2000",
        cadence="rebuilt daily when an input published",
        empty_behavior="empty until the elections and an economic source are loaded",
    ),
    _obj(
        "gold_elections.lean_group_change",
        "gold",
        "ELECTIONS",
        grain="window_start_year, window_end_year, measure, peer_type, peer_group, lean_band",
        lineage="gold_elections.lean_place_change",
        scope_method="every lean band within every peer group that holds a county",
        cadence="rebuilt with gold_elections.lean_place_change",
        empty_behavior="empty when gold_elections.lean_place_change is",
    ),
    # Governor tenures with taxes and public money (taxes-and-public-money T-6).
    _obj(
        "gold_elections.governor_fiscal_measure_definition",
        "gold",
        "ELECTIONS",
        grain="measure",
        scope_method="the fiscal measures the governor table compares",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_elections.governor_tenure",
        "gold",
        "ELECTIONS",
        grain="state_fips, tenure_number",
        lineage="gold_elections.seat_term",
        scope_method="every governor term, consecutive terms of one holder and party joined",
        cadence="with gold_elections.seat_term",
        empty_behavior="empty until the governor stream is loaded",
    ),
    _obj(
        "gold_elections.governor_fiscal_series",
        "gold",
        "ELECTIONS",
        grain="measure, geo_id, year",
        lineage="gold_census_govfin.tax_burden, gold_bea.observation_revision",
        scope_method="every state and the nation in every year both inputs publish",
        cadence="with its inputs (views)",
        empty_behavior="empty until Census government finance or the BEA state tables are loaded",
    ),
    _obj(
        "gold_elections.governor_term_fiscal",
        "gold",
        "ELECTIONS",
        grain="tenure_key, measure",
        lineage="gold_elections.governor_tenure, gold_elections.governor_fiscal_series",
        scope_method="every governor tenure and fiscal measure; a value only where both "
        "window years are published for the state and the nation",
        cadence="with its inputs (views)",
        empty_behavior="empty until the governor stream is loaded; values null until "
        "Census government finance and BEA state tables are",
    ),
    _obj(
        "gold_elections.governor_term_tax_mix",
        "gold",
        "ELECTIONS",
        grain="tenure_key, tax_group",
        lineage="gold_elections.governor_tenure, gold_elections.governor_fiscal_series, "
        "gold_census_govfin.observation_revision",
        scope_method="every governor tenure whose window's last fiscal year Census publishes",
        cadence="with its inputs (views)",
        empty_behavior="empty until Census government finance is loaded",
    ),
)

# ---------------------------------------------------------------------------
# FHFA annual House Price Index.
# ---------------------------------------------------------------------------

_HPI_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.fhfa_hpi_file",
        "control",
        "FHFA_HPI",
        grain="run_id (one run per read of a registered workbook)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered workbooks (the county file)",
        cadence="monthly; a read whose bytes equal the last published file's is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_fhfa_hpi.observation_revision",
        "silver",
        "FHFA_HPI",
        grain="capture_id, source_row_index, measure",
        lineage="control.fhfa_hpi_file, raw_capture.response_capture",
        scope_method="every county-year row of every replayed workbook, four measures each",
        cadence="per FHFA replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_fhfa_hpi.observation_quarantine",
        "silver",
        "FHFA_HPI",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated workbook row; populated only on failure",
        cadence="per FHFA replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_fhfa_hpi.fact_observation",
        "silver",
        "FHFA_HPI",
        grain="measure, geo_id, year, capture_id",
        lineage="silver_fhfa_hpi.observation_revision, silver_ref.dim_geo_entity",
        scope_method="conformed county-year observations of every replayed workbook",
        cadence="per FHFA replay",
        empty_behavior="a missing index is missing with a reason, never 0",
    ),
    _obj(
        "gold_fhfa_hpi.measure_definition",
        "gold",
        "FHFA_HPI",
        grain="measure",
        scope_method="the two published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_fhfa_hpi.observation_revision",
        "gold",
        "FHFA_HPI",
        grain="metric_key, geo_id, year, run_id (published vintages only)",
        lineage="silver_fhfa_hpi.fact_observation, control.fhfa_hpi_file",
        scope_method="published workbooks; every vintage kept",
        cadence="per publication",
        empty_behavior="empty only before the first published workbook",
    ),
    _obj(
        "gold_fhfa_hpi.observation_latest",
        "gold",
        "FHFA_HPI",
        grain="metric_key, geo_id, year (newest vintage)",
        lineage="gold_fhfa_hpi.observation_revision",
        scope_method="newest-vintage projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published workbook",
    ),
    _obj(
        "gold_fhfa_hpi.measure_export",
        "publisher",
        "FHFA_HPI",
        grain="source_object_key (measure)",
        lineage="gold_fhfa_hpi.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_fhfa_hpi.metric_publisher",
        "publisher",
        "FHFA_HPI",
        grain="source_object_key (measure)",
        lineage="gold_fhfa_hpi.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published workbook",
    ),
)

# ---------------------------------------------------------------------------
# HUD Fair Market Rents and income limits.
# ---------------------------------------------------------------------------

_HUD_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.hud_fmr_il_file",
        "control",
        "HUD_FMR_IL",
        grain="run_id (one run per read of a registered edition or API read)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered FMR and income-limit editions (fiscal year, original or revised) and HUD User API reads",
        cadence="monthly; a read whose bytes equal the edition's last published read is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "control.hud_fmr_il_api_capture",
        "control",
        "HUD_FMR_IL",
        grain="run_id, slice_key (one row per API answer)",
        lineage="control.hud_fmr_il_file, raw_capture.response_capture",
        scope_method="every HUD User API answer of an API read: state lists, county lists, state FMRs, county income limits",
        cadence="monthly, with each API read",
        empty_behavior="empty when only workbooks were read",
    ),
    _obj(
        "silver_hud_fmr_il.observation_revision",
        "silver",
        "HUD_FMR_IL",
        grain="capture_id, source_row_index, measure",
        lineage="control.hud_fmr_il_file, raw_capture.response_capture",
        scope_method="every county and New England town row of every replayed edition, each measure",
        cadence="per HUD replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_hud_fmr_il.observation_quarantine",
        "silver",
        "HUD_FMR_IL",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated workbook row; populated only on failure",
        cadence="per HUD replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_hud_fmr_il.fact_observation",
        "silver",
        "HUD_FMR_IL",
        grain="measure, geo_id, fiscal_year, capture_id",
        lineage="silver_hud_fmr_il.observation_revision, silver_ref.dim_geo_entity",
        scope_method="conformed observations of every replayed edition; town rows held as unsupported",
        cadence="per HUD replay",
        empty_behavior="an empty cell is missing with a reason, never 0",
    ),
    _obj(
        "gold_hud_fmr_il.measure_definition",
        "gold",
        "HUD_FMR_IL",
        grain="measure",
        scope_method="the nine published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_hud_fmr_il.observation_revision",
        "gold",
        "HUD_FMR_IL",
        grain="metric_key, geo_id, year, run_id (published editions only)",
        lineage="silver_hud_fmr_il.fact_observation, control.hud_fmr_il_file",
        scope_method="published county rows of every edition; originals and revisions kept",
        cadence="per publication",
        empty_behavior="empty only before the first published edition",
    ),
    _obj(
        "gold_hud_fmr_il.observation_latest",
        "gold",
        "HUD_FMR_IL",
        grain="metric_key, geo_id, year (edition in force)",
        lineage="gold_hud_fmr_il.observation_revision",
        scope_method="revised edition over the original, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published edition",
    ),
    _obj(
        "gold_hud_fmr_il.measure_export",
        "publisher",
        "HUD_FMR_IL",
        grain="source_object_key (measure)",
        lineage="gold_hud_fmr_il.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_hud_fmr_il.metric_publisher",
        "publisher",
        "HUD_FMR_IL",
        grain="source_object_key (measure)",
        lineage="gold_hud_fmr_il.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published edition",
    ),
)

# ---------------------------------------------------------------------------
# NCES Common Core of Data (public schools, placed by EDGE geocodes).
# ---------------------------------------------------------------------------

_CCD_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.nces_ccd_file",
        "control",
        "NCES_CCD",
        grain="run_id (one run per read of a registered file)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered CCD school-universe and EDGE geocode files per school year",
        cadence="quarterly; a read whose bytes equal the file's last published capture is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_nces_ccd.quarantine",
        "silver",
        "NCES_CCD",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable or repeated row; populated only on failure",
        cadence="per NCES replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_nces_ccd.school_location",
        "silver",
        "NCES_CCD",
        grain="run_id, ncessch",
        lineage="control.nces_ccd_file, silver_ref.dim_geo_entity",
        scope_method="every school of every replayed EDGE geocode file, with its county resolved by code",
        cadence="per NCES replay",
        empty_behavior="a county code the shared geography lacks is unmapped, never matched by name",
    ),
    _obj(
        "silver_nces_ccd.school_directory",
        "silver",
        "NCES_CCD",
        grain="run_id, ncessch",
        lineage="control.nces_ccd_file",
        scope_method="every school of every replayed directory file",
        cadence="per NCES replay",
        empty_behavior="empty only before the first directory replay",
    ),
    _obj(
        "silver_nces_ccd.school_count",
        "silver",
        "NCES_CCD",
        grain="run_id, ncessch, measure",
        lineage="control.nces_ccd_file",
        scope_method="every registered school count of every replayed membership, staff and lunch file",
        cadence="per NCES replay",
        empty_behavior="a count NCES did not report is missing or suppressed, never 0",
    ),
    _obj(
        "gold_nces_ccd.measure_definition",
        "gold",
        "NCES_CCD",
        grain="measure",
        scope_method="the ten published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_nces_ccd.school_placement",
        "gold",
        "NCES_CCD",
        grain="school_year, ncessch",
        lineage="silver_nces_ccd.school_location, control.nces_ccd_file",
        scope_method="the newest published geocode file per school year",
        cadence="per publication",
        empty_behavior="empty only before the first published geocode file",
    ),
    _obj(
        "gold_nces_ccd.school_observation",
        "gold",
        "NCES_CCD",
        grain="run_id, ncessch, measure",
        lineage="silver_nces_ccd.school_count, silver_nces_ccd.school_directory, gold_nces_ccd.school_placement",
        scope_method="published school values: the lineage of every county and state figure",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nces_ccd.observation_revision",
        "gold",
        "NCES_CCD",
        grain="metric_key, geo_id, year, run_id",
        lineage="gold_nces_ccd.school_observation",
        scope_method="county and state sums of placed schools per file and read",
        cadence="per publication",
        empty_behavior="a grain where no placed school reported has a row with no value, never 0",
    ),
    _obj(
        "gold_nces_ccd.observation_latest",
        "gold",
        "NCES_CCD",
        grain="metric_key, geo_id, year (newest release and read)",
        lineage="gold_nces_ccd.observation_revision",
        scope_method="newest-release projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_nces_ccd.measure_export",
        "publisher",
        "NCES_CCD",
        grain="source_object_key (measure)",
        lineage="gold_nces_ccd.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_nces_ccd.metric_publisher",
        "publisher",
        "NCES_CCD",
        grain="source_object_key (measure)",
        lineage="gold_nces_ccd.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

# ---------------------------------------------------------------------------
# USDA ERS county codes and atlases.
# ---------------------------------------------------------------------------

_ERS_OBJECTS: tuple[WarehouseObject, ...] = (
    _obj(
        "control.usda_ers_file",
        "control",
        "USDA_ERS",
        grain="run_id (one run per read of a registered file)",
        lineage="control.ingestion_run, raw_capture.response_capture",
        scope_method="the registered RUCC, Typology and Food Environment Atlas files",
        cadence="monthly; a read whose bytes equal the file's last published capture is unchanged",
        empty_behavior="empty only before the first capture",
    ),
    _obj(
        "silver_usda_ers.observation_revision",
        "silver",
        "USDA_ERS",
        grain="capture_id, source_row_index",
        lineage="control.usda_ers_file, raw_capture.response_capture",
        scope_method="every registered attribute of every replayed file, one row per county",
        cadence="per ERS replay",
        empty_behavior="empty only before the first replay",
    ),
    _obj(
        "silver_usda_ers.observation_quarantine",
        "silver",
        "USDA_ERS",
        grain="capture_id, source_row_index, error_code",
        lineage="raw_capture.response_capture",
        scope_method="one row per unreadable, out-of-domain or repeated row; populated only on failure",
        cadence="per ERS replay",
        empty_behavior="empty when every row conformed",
    ),
    _obj(
        "silver_usda_ers.fact_observation",
        "silver",
        "USDA_ERS",
        grain="attribute, geo_id, capture_id",
        lineage="silver_usda_ers.observation_revision, silver_ref.dim_geo_entity",
        scope_method="conformed county observations of every replayed file",
        cadence="per ERS replay",
        empty_behavior="a sentinel or an unset flag carries its reason and no number, never 0",
    ),
    _obj(
        "gold_usda_ers.measure_definition",
        "gold",
        "USDA_ERS",
        grain="measure",
        scope_method="the eighteen published measures",
        cadence="static",
        empty_behavior="never empty: the measures are registered",
    ),
    _obj(
        "gold_usda_ers.observation_revision",
        "gold",
        "USDA_ERS",
        grain="metric_key, geo_id, year, run_id (published captures only)",
        lineage="silver_usda_ers.fact_observation, control.usda_ers_file",
        scope_method="published files; every capture kept",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_usda_ers.observation_latest",
        "gold",
        "USDA_ERS",
        grain="metric_key, geo_id, year (newest capture)",
        lineage="gold_usda_ers.observation_revision",
        scope_method="newest-capture projection, never a replacement",
        cadence="per publication",
        empty_behavior="empty only before the first published file",
    ),
    _obj(
        "gold_usda_ers.measure_export",
        "publisher",
        "USDA_ERS",
        grain="source_object_key (measure)",
        lineage="gold_usda_ers.measure_definition",
        scope_method="registered measures",
        cadence="per glossary harvest",
        empty_behavior="never empty: the metrics are registered",
    ),
    _obj(
        "gold_usda_ers.metric_publisher",
        "publisher",
        "USDA_ERS",
        grain="source_object_key (measure)",
        lineage="gold_usda_ers.observation_latest",
        scope_method="publisher view harvested into the glossary",
        cadence="per glossary harvest",
        empty_behavior="empty only before the first published file",
    ),
)

ALL_OBJECTS: tuple[WarehouseObject, ...] = (
    _SHARED_OBJECTS
    + _REFERENCE_OBJECTS
    + _GLOSSARY_OBJECTS
    + _LEGACY_SERVING_OBJECTS
    + _ACS_OBJECTS
    + _BLS_OBJECTS
    + _FRED_OBJECTS
    + _PEP_OBJECTS
    + _CDC_OBJECTS
    + _FBI_OBJECTS
    + _NASS_OBJECTS
    + _ERS_OBJECTS
    + _CCD_OBJECTS
    + _HPI_OBJECTS
    + _HUD_OBJECTS
    + _FEMA_OBJECTS
    + _GOVFIN_OBJECTS
    + _ELECTIONS_OBJECTS
    + _BDC_OBJECTS
    + _AQS_OBJECTS
    + _NORMALS_OBJECTS
    + _CLIMDIV_OBJECTS
    + _TREASURY_MTS_OBJECTS
    + _USASPENDING_OBJECTS
    + _STORM_OBJECTS
    + _LODES_OBJECTS
    + _CBP_OBJECTS
    + _IRS_MIGRATION_OBJECTS
    + _IRS_SOI_OBJECTS
    + _SAE_OBJECTS
    + _DECENNIAL_OBJECTS
    + _CMS_LTC_OBJECTS
    + _NCES_IPEDS_OBJECTS
    + _HHS_HOSPITAL_CAPACITY_OBJECTS
    + _CDC_COVID_CASES_OBJECTS
    + _CDC_ILINET_OBJECTS
    + _VEHICLE_REGISTRATIONS_OBJECTS
    + _RELIGION_CENSUS_OBJECTS
    + _CMS_MARKETPLACE_OBJECTS
    + _AHRQ_MEPS_IC_OBJECTS
    + _BLS_ATUS_OBJECTS
    + _NYFED_HHDC_OBJECTS
    + _CDC_INJURY_DEATHS_OBJECTS
    + _BPS_OBJECTS
    + _QCEW_OBJECTS
    + _BEA_OBJECTS
    + _EIA_OBJECTS
    + _NDCP_OBJECTS
)


def _rule(
    rule_id: str,
    severity: str,
    dimension: str,
    summary: str,
    objects: Iterable[str],
    automation: str = "automated",
    automation_note: str = "",
    enforced_grains: Iterable[EnforcedGrain] = (),
) -> QualityRule:
    return QualityRule(
        rule_id=rule_id,
        severity=severity,
        dimension=dimension,
        summary=summary,
        objects=tuple(objects),
        automation=automation,
        automation_note=automation_note,
        enforced_grains=tuple(enforced_grains),
    )


def _names(*groups: tuple[WarehouseObject, ...]) -> tuple[str, ...]:
    return tuple(entry.name for group in groups for entry in group)


def _layer_names(layer: str, *groups: tuple[WarehouseObject, ...]) -> tuple[str, ...]:
    return tuple(
        entry.name for group in groups for entry in group if entry.layer == layer
    )


#: Declared rule registry. DQ-001 assigns identities and severities; the
#: implementations land under DQ-002 through DQ-004 and must not renumber ids.
ALL_RULES: tuple[QualityRule, ...] = (
    # -- shared capture/lineage --------------------------------------------
    _rule(
        "DQ-SHARED-001",
        "BLOCK",
        "capture_integrity",
        "Every response_capture payload_checksum verifies against its "
        "immutable payload blob: a release certification rehashes every "
        "capture in scope, and a scheduled sweep rehashes a bounded window "
        "of the newest ones and states the window it read, with the number "
        "of captures outside it in the evidence.",
        ("raw_capture.response_capture", "raw_capture.payload_blob"),
    ),
    _rule(
        "DQ-SHARED-002",
        "BLOCK",
        "capture_integrity",
        (
            "Every capture has exactly one valid request/run lineage chain: "
            "a request claiming capture has one, and a capture's request "
            "reached a terminal status that holds bytes -- captured, empty, "
            "or quarantined. Planned, running, failed, or a missing request "
            "row is bytes nothing accounts for."
        ),
        (
            "raw_capture.response_capture",
            "control.ingestion_request",
            "control.ingestion_run",
        ),
    ),
    _rule(
        "DQ-SHARED-003",
        "QUARANTINE",
        "reconciliation",
        "Successful requests reconcile to captures; empty requests reconcile "
        "to explicit empty outcomes; the remainder is quarantined, never lost.",
        (
            "control.ingestion_run",
            "control.ingestion_request",
            "raw_capture.response_capture",
            "control.capture_quarantine",
        ),
    ),
    _rule(
        "DQ-SHARED-004",
        "BLOCK",
        "completeness",
        "The manifest's schema components are all recorded as applied before "
        "any publication is certified.",
        ("control.schema_migration_state",),
        automation="automated",
        automation_note=(
            "`quality.reconciliation.verify_manifest_ledger` compares the "
            "bootstrap manifest's assets against the rows "
            "`utility.warehouse_manifest.apply_manifest` writes as it applies "
            "them, reporting missing and drifted assets as separate outcomes -- "
            "a step that never ran here and a step that ran against a file that "
            "has since changed are different faults with different answers. A "
            "warehouse recording no manifest asset answers `not_applicable` "
            "rather than passing: it predates the ledger, which is "
            "indistinguishable here from never having been built, and a rule "
            "that read nothing must not certify a publication."
        ),
    ),
    _rule(
        "DQ-SHARED-005",
        "BLOCK",
        "revision_integrity",
        "Publisher-ready events are unique per (source, contract version, "
        "watermark) and serving refresh state never precedes its event.",
        (
            "control.publisher_ready_event",
            "control.serving_refresh_state",
            "control.serving_refresh_chunk_state",
        ),
        automation="unimplemented",
        automation_note=(
            "The uniqueness half the warehouse refuses and the ordering half "
            "nothing measures. `(source_code, publisher_contract_version, "
            "source_watermark)` is a UNIQUE constraint on "
            "`control.publisher_ready_event` -- the grain declared below, so it "
            "is checked against the warehouse rather than asserted here. "
            "Nothing refuses or measures the ordering: "
            "`control.serving_refresh_state` is keyed by source alone and holds "
            "no reference to the event it should not precede, so the two are "
            "comparable only by reading both, which no executor does."
        ),
        enforced_grains=(
            EnforcedGrain(
                "control.publisher_ready_event",
                (
                    "source_code",
                    "publisher_contract_version",
                    "source_watermark",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-SHARED-006",
        "BLOCK",
        "revision_integrity",
        "Quality evidence is append-only: results never mutate beyond a "
        "warning's review status, every terminal run records its finish, and "
        "each run's results are unique per rule, object, and partition.",
        ("control.data_quality_run", "control.data_quality_result"),
        automation="unimplemented",
        automation_note=(
            "Two of these three claims the warehouse refuses and the third "
            "leaves no trace to measure. A terminal run with no finish is "
            "rejected by `data_quality_run_terminal_has_finish`, and a second "
            "result for one (run, rule, object, partition) by "
            "`data_quality_result_one_per_rule_object_partition` -- the grain "
            "declared below, so the constraint is checked against the warehouse "
            "rather than asserted here. What is unimplemented is the append- "
            "only claim itself: `control.data_quality_result` carries "
            "`evaluated_at` and no audit column, so a row whose counts or "
            "verdict were rewritten after the run is indistinguishable from one "
            "written that way. Measuring it needs a column or a trigger first, "
            "which is a schema decision."
        ),
        enforced_grains=(
            EnforcedGrain(
                "control.data_quality_result",
                ("quality_run_id", "rule_id", "object_name", "partition_key"),
            ),
        ),
    ),
    # -- shared geography reference ----------------------------------------
    _rule(
        "DQ-REF-001",
        "BLOCK",
        "uniqueness",
        "Geography reference tables are unique at their declared grains.",
        _names(_REFERENCE_OBJECTS),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: each reference table's natural key is a "
            "UNIQUE constraint, so a violation is refused at write time and "
            "never becomes an evidence row a certification could cite. "
            "`dim_geo` and `dim_geo_current` carry no constraint because they "
            "are projections of the versioned tables above them. The grains are "
            "declared below and checked against the warehouse, which is the "
            "proof this note used to say was still needed."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_ref.dim_geo_type",
                ("geo_type",),
            ),
            EnforcedGrain(
                "silver_ref.dim_geo_entity",
                ("geo_id",),
            ),
            EnforcedGrain(
                "silver_ref.dim_geo_entity_version",
                ("geo_sk", "geography_vintage", "attribute_checksum"),
            ),
            EnforcedGrain(
                "silver_ref.dim_geo_geometry_version",
                (
                    "geo_sk",
                    "boundary_vintage",
                    "geometry_source",
                    "resolution",
                    "geometry_checksum",
                ),
            ),
            EnforcedGrain(
                "silver_ref.bridge_geo_relationship_version",
                (
                    "parent_geo_sk",
                    "related_geo_sk",
                    "relationship_type",
                    "geography_vintage",
                ),
            ),
            EnforcedGrain(
                "silver_ref.geography_resolution",
                (
                    "provider_source",
                    "provider_dataset",
                    "source_geo_type",
                    "source_code",
                    "source_vintage",
                ),
            ),
            EnforcedGrain(
                "silver_ref.dim_time",
                ("date_key",),
            ),
        ),
    ),
    _rule(
        "DQ-REF-002",
        "BLOCK",
        "referential_integrity",
        "Every entity version, geometry version, and relationship resolves to "
        "a live geography entity of a known type.",
        (
            "silver_ref.dim_geo_entity",
            "silver_ref.dim_geo_entity_version",
            "silver_ref.dim_geo_geometry_version",
            "silver_ref.bridge_geo_relationship_version",
            "silver_ref.dim_geo_type",
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_ref.dim_geo_entity_version",
                ("geo_sk",),
                kind="foreign_key",
                constraint_name="dim_geo_entity_version_geo_sk_fkey",
                references="silver_ref.dim_geo_entity",
                referenced_columns=("geo_sk",),
            ),
            EnforcedGrain(
                "silver_ref.dim_geo_geometry_version",
                ("geo_sk",),
                kind="foreign_key",
                constraint_name="dim_geo_geometry_version_geo_sk_fkey",
                references="silver_ref.dim_geo_entity",
                referenced_columns=("geo_sk",),
            ),
            EnforcedGrain(
                "silver_ref.bridge_geo_relationship_version",
                ("parent_geo_sk",),
                kind="foreign_key",
                constraint_name="bridge_geo_relationship_version_parent_geo_sk_fkey",
                references="silver_ref.dim_geo_entity",
                referenced_columns=("geo_sk",),
            ),
            EnforcedGrain(
                "silver_ref.bridge_geo_relationship_version",
                ("related_geo_sk",),
                kind="foreign_key",
                constraint_name="bridge_geo_relationship_version_related_geo_sk_fkey",
                references="silver_ref.dim_geo_entity",
                referenced_columns=("geo_sk",),
            ),
            EnforcedGrain(
                "silver_ref.dim_geo_entity",
                ("geo_type",),
                kind="foreign_key",
                constraint_name="dim_geo_entity_geo_type_fkey",
                references="silver_ref.dim_geo_type",
                referenced_columns=("geo_type",),
            ),
        ),
        automation="enforced",
        automation_note=(
            "Foreign keys in "
            "`src/data_ingestion_toolbox/silver_ref/DDL/silver_ref.sql` refuse "
            "every part of this rule at write time. An entity version, a "
            "geometry version, and both ends of a relationship must each "
            "resolve to a live `dim_geo_entity`, and that entity's `geo_type` "
            "must be one `dim_geo_type` declares -- which is the 'of a known "
            "type' clause. There is nothing left to measure afterwards: an "
            "unresolvable row cannot be stored."
        ),
    ),
    _rule(
        "DQ-REF-003",
        "QUARANTINE",
        "referential_integrity",
        "Every provider geography either resolves through geography_resolution "
        "or is explicitly recorded as unresolved/unsupported.",
        ("silver_ref.geography_resolution",),
    ),
    _rule(
        "DQ-REF-004",
        "WARN",
        "conformance",
        "Relationship overlap weights and hierarchy shapes stay within "
        "reviewed bounds after a geography reload.",
        ("silver_ref.bridge_geo_relationship_version",),
        automation="unimplemented",
        automation_note=(
            "Each weight's range the warehouse refuses and the shape nothing "
            "measures. `overlap_weight` is constrained to [0, 1] and "
            "`overlap_area_m2` to non-negative by "
            "`bridge_geo_relationship_version_overlap_weight_check` and its "
            "area counterpart, so a single impossible weight is rejected at "
            "write time. What is unmeasured is the hierarchy shape the rule "
            "also claims: whether one parent's children's weights sum to what a "
            "reviewed bound expects, and whether a reload changed them. A per- "
            "row range is not a shape, and no executor reads the relationships "
            "back as a set."
        ),
    ),
    _rule(
        "DQ-REF-005",
        "BLOCK",
        "conformance",
        "The current-geography projections expose exactly one current version "
        "per entity.",
        ("silver_ref.dim_geo", "silver_ref.dim_geo_current"),
        automation="automated",
        automation_note=(
            "Measured by `current_geography_projection`, in both directions. "
            "The half that earns the rule is loss: `dim_geo_current` reaches "
            "its attribute choice through an inner join, so an entity with no "
            "version row leaves the projection with no trace and no count "
            "anywhere goes red. The duplicate half is a guard rather than a "
            "live defect -- and not for the reason the earlier note gave. It "
            "credited `DISTINCT ON`, which covers the attribute and geometry "
            "choices but not the state lookup on `(geo_type = 'state', "
            "state_fips)`; what actually prevents that fan-out is "
            "`dim_geo_entity_check1` forcing `geo_id = 'state:' || "
            "state_fips` together with `geo_id` being UNIQUE. Relax that "
            "CHECK and every geography in the affected state is served twice, "
            "which is what the duplicate count is kept for. The rule also "
            "holds `dim_geo`'s row count against `dim_geo_current`'s -- equal "
            "today because one projects the other, which is what makes a "
            "future divergence between two names consumers use "
            "interchangeably visible."
        ),
    ),
    _rule(
        "DQ-REF-006",
        "INFO",
        "completeness",
        "The time dimension covers the full configured observation range.",
        ("silver_ref.dim_time",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: no executor compares `silver_ref.dim_time`'s "
            "coverage against the configured observation range, so a gap shows "
            "only as observations that resolve no time key."
        ),
    ),
    # -- glossary and cross-source serving ---------------------------------
    _rule(
        "DQ-GLOSSARY-001",
        "BLOCK",
        "referential_integrity",
        "Every publisher registry row resolves to a live metric_publisher "
        "view, and every published source has exactly one registry row.",
        _names(_GLOSSARY_OBJECTS)
        + (
            "gold_census.metric_publisher",
            "gold_bls.metric_publisher",
            "gold_fred.metric_publisher",
            "gold_irs_migration.metric_publisher",
            "gold_irs_soi.metric_publisher",
            "gold_pep.metric_publisher",
            "gold_census_sae.metric_publisher",
            "gold_census_decennial.metric_publisher",
            "gold_cms_ltc.metric_publisher",
            "gold_nces_ipeds.metric_publisher",
            "gold_hhs_hospital_capacity.metric_publisher",
            "gold_cdc_covid_cases.metric_publisher",
            "gold_cdc_ilinet.metric_publisher",
            "gold_vehicle_registrations.metric_publisher",
            "gold_religion_census.metric_publisher",
            "gold_cms_marketplace.metric_publisher",
            "gold_ahrq_meps_ic.metric_publisher",
            "gold_bls_atus.metric_publisher",
            "gold_nyfed_hhdc.metric_publisher",
            "gold_cdc_injury_deaths.metric_publisher",
            "gold_census_govfin.metric_publisher",
            "gold_cdc.metric_publisher",
            "gold_census_bps.metric_publisher",
            "gold_fbi.metric_publisher",
            "gold_nass.metric_publisher",
            "gold_bea.metric_publisher",
            "gold_eia.metric_publisher",
            "gold_dol_childcare.metric_publisher",
            "gold_census_cbp.metric_publisher",
            "gold_census_lodes.metric_publisher",
            "gold_bls_qcew.metric_publisher",
            "gold_epa_aqs.metric_publisher",
            "gold_noaa_normals.metric_publisher",
            "gold_noaa_climdiv.metric_publisher",
            "gold_treasury_mts.metric_publisher",
            "gold_usaspending.metric_publisher",
            "gold_noaa_storm_events.metric_publisher",
            "gold_fcc_bdc.metric_publisher",
            "gold_fema_nri.metric_publisher",
            "gold_fhfa_hpi.metric_publisher",
            "gold_hud_fmr_il.metric_publisher",
            "gold_nces_ccd.metric_publisher",
            "gold_usda_ers.metric_publisher",
        ),
    ),
    _rule(
        "DQ-GLOSSARY-002",
        "BLOCK",
        "uniqueness",
        "Metric catalog identity is unique per metric_code and per source "
        "object key; no harvest may fork a metric identity.",
        ("gold_glossary.dim_metric_catalog", "gold_glossary.dim_source_system"),
        enforced_grains=(
            EnforcedGrain(
                "gold_glossary.dim_metric_catalog",
                ("metric_code",),
                constraint_name="dim_metric_catalog_metric_code_key",
            ),
            EnforcedGrain(
                "gold_glossary.dim_metric_catalog",
                ("source_code", "source_object_type", "source_object_key"),
                constraint_name=(
                    "dim_metric_catalog_source_code_source_object_type_source_ob_key"
                ),
            ),
        ),
        automation="enforced",
        automation_note=(
            "Both halves of this rule are unique constraints in "
            "`sql/gold_contract/002_gold_glossary_schema.sql`: a second row "
            "for one `metric_code`, or a second identity for one "
            "`(source_code, source_object_type, source_object_key)`, is "
            "refused at write time. A harvest cannot fork a metric identity "
            "because the database will not store the fork."
        ),
    ),
    _rule(
        "DQ-GLOSSARY-003",
        "BLOCK",
        "conformance",
        "Legacy gold.* compatibility views stay column- and row-consistent "
        "with the glossary contract objects they project.",
        _names(_LEGACY_SERVING_OBJECTS),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: nothing compares the legacy `gold.*` compatibility "
            "views against the glossary contracts they project, so a column or "
            "row divergence is found only by a consumer."
        ),
    ),
    _rule(
        "DQ-GLOSSARY-004",
        "INFO",
        "freshness",
        "Publisher harvest watermarks advance with each publication event.",
        ("gold_glossary.publisher_harvest_state", "control.publisher_ready_event"),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: DQ-GLOSSARY-001 measures publisher liveness, and no "
            "executor checks that each harvest watermark advanced with its "
            "publication event."
        ),
    ),
    # -- per-source uniqueness at declared grain ---------------------------
    _rule(
        "DQ-ACS-001",
        "BLOCK",
        "uniqueness",
        "ACS silver and gold facts are unique at their declared grains.",
        (
            "silver_census.fact_demographics",
            "gold_census.fact_acs_observation",
            "gold_census.rpt_acs_observations",
            "gold_census.mv_acs_latest",
            "gold_census.acs_tract_comparable",
            "gold_census.age_structure_summary",
            "gold_census.tract_decade_change",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: unique indexes on the ACS silver fact and "
            "both serving relations refuse a duplicate at write time, so it "
            "never becomes an evidence row. The serving grains are wider than "
            "the silver one -- they add the geography and the metric code the "
            "catalog publishes -- and both are declared below and checked "
            "against the warehouse. `fact_acs_observation` carries no index "
            "because it is a view over the silver fact; `acs_tract_comparable` "
            "is a view grouped by its own grain, so it holds one row per 2020 "
            "tract, release and variable by construction; `tract_decade_change` "
            "is a join of the crosswalk to the geography dimension on unique "
            "keys, so it holds the crosswalk's primary key, one row per part; "
            "the age structure summary's unique index holds one row per place "
            "and release."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census.fact_demographics",
                ("dataset", "table_id", "variable_code", "geo_id", "estimate_year"),
            ),
            EnforcedGrain(
                "gold_census.rpt_acs_observations",
                (
                    "geo_id",
                    "observation_date",
                    "dataset_code",
                    "vintage_year",
                    "variable_code",
                    "metric_code",
                ),
            ),
            EnforcedGrain(
                "gold_census.mv_acs_latest",
                (
                    "geo_id",
                    "dataset_code",
                    "vintage_year",
                    "variable_code",
                    "metric_code",
                ),
            ),
            EnforcedGrain(
                "gold_census.age_structure_summary",
                ("geo_id", "dataset_code", "vintage_year", "observation_date"),
            ),
        ),
    ),
    _rule(
        "DQ-ACS-002",
        "QUARANTINE",
        "reconciliation",
        "Configured acs1/acs5 dataset-years reconcile to metadata, slice "
        "ledgers, captures, and observations; ACS1 source-confirmed absence "
        "is valid emptiness.",
        (
            "control.acs_ingestion_slices",
            "raw_census.acs_datasets",
            "silver_census.fact_demographics",
        ),
    ),
    _rule(
        "DQ-ACS-003",
        "BLOCK",
        "conformance",
        "Census sentinel and null interpretation is preserved with exact "
        "source text; estimate/MOE pairing is checked without fabrication.",
        ("silver_census.fact_demographics", "gold_census.fact_acs_observation"),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: the parser preserves Census sentinel text and the "
            "estimate/MOE pairing, and no executor reads the stored rows back "
            "to confirm neither was fabricated."
        ),
    ),
    _rule(
        "DQ-ACS-004",
        "BLOCK",
        "referential_integrity",
        "Every published ACS observation resolves its variable metadata and geography.",
        (
            "silver_census.fact_demographics",
            "gold_census.fact_acs_observation",
            "gold_census.dim_acs_variable",
            "silver_ref.geography_resolution",
        ),
        automation="automated",
        automation_note=(
            "Measured by `acs_published_row_resolution`, in the two "
            "directions the serving view actually admits. "
            "`gold_census.fact_acs_observation` is "
            "`silver_census.fact_demographics` inner joined to "
            "`dim_acs_variable`, so a published row always resolves its "
            "variable -- the join is the resolution -- and a silver row whose "
            "variable the dimension does not carry is not published at all. "
            "It was captured, parsed, stored, and silently declined, and "
            "nothing counted it. `DQ-ACS-007` cannot: its published side "
            "applies the same inner join, so such a row is absent from both "
            "sides of its comparison and its groups agree while the "
            "observation is gone. "
            "The geography half is the opposite shape. "
            "`fact_demographics.geo_sk` is NOT NULL with a foreign key, so "
            "the database guarantees the row resolved at silver; the view "
            "then publishes `geo_id`, a different, nullable, unconstrained "
            "column, so a published observation can carry no geography or one "
            "disagreeing with the entity it resolved to."
        ),
    ),
    _rule(
        "DQ-ACS-005",
        "WARN",
        "plausibility",
        "Year-over-year ACS changes are monitored stratified by variable, "
        "dataset, and geography level; overlapping vintages are never "
        "compared as independent samples.",
        ("gold_census.fact_acs_observation",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: no plausibility executor exists for ACS, so a year- "
            "over-year change stratified by variable, dataset and geography "
            "level is never evaluated and overlapping vintages are never "
            "checked for being compared as independent."
        ),
    ),
    _rule(
        "DQ-ACS-006",
        "INFO",
        "freshness",
        "ACS vintage freshness is evaluated against annual release "
        "availability per dataset.",
        ("gold_census.mv_acs_latest",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: ACS vintage freshness is not evaluated against the "
            "annual release calendar per dataset; the catalog's "
            "`freshness_state` is set by the harvest, not by this rule."
        ),
    ),
    _rule(
        "DQ-ACS-007",
        "BLOCK",
        "conformance",
        "ACS serving contract views preserve the published fact's identity, "
        "values, and metric codes.",
        (
            "gold_census.fact_observation",
            "gold_census.v_metric_latest_by_geo",
            "gold_census.v_metric_timeseries_by_geo",
            "gold_census.metric_publisher",
            "gold_census.dim_acs_table",
        ),
        automation="automated",
        automation_note=(
            "`quality.sources.acs_contract_conformance` reads the conformance direction, which is the one that cannot lag: every group of served rows must trace to published facts with the same count and the same values. Grouped by `(metric_code, vintage)` rather than compared row by row, because the row-level form is a join between two hundred-million-row relations -- the first attempt at this rule was exactly that, passed on the fixture warehouse, and timed out after fifty minutes against 99,783,997 real rows. Two grouped scans answer the same question in 815 seconds: a row the warehouse does not hold changes its group's count, an altered value changes its digest -- taken over a rendering that distinguishes NULL from every number, so a withheld value is compared as a withheld value -- and a wrongly derived metric code produces a served group with no published counterpart. What is given up is the identity of the offending row; evidence names the group. Completeness is deliberately not measured: the serving layer is rebuilt a year at a time with a commit per chunk, so a fact published since the last refresh is legitimately absent and DQ-ACS-002 measures that ledger. A group whose silver rows moved after the last refresh is exempt for the same reason. Measured one served release partition at a time since the history loads made the served relation 1.19 billion rows: each outcome names its partition and carries that partition's fingerprint (newest `updated_at`, file node, write counters) as its watermark, a scheduled run re-measures only partitions whose fingerprint moved since their last pass, and the monthly sweep and release certification re-measure all of them."
        ),
    ),
    _rule(
        "DQ-BLS-001",
        "BLOCK",
        "uniqueness",
        "BLS silver and gold facts are unique at (series_id, period).",
        (
            "silver_bls.fact_labor_statistics",
            "gold_bls.fact_bls_observation",
            "gold_bls.provider_annual_average",
            "gold_bls.calendar_window_observation",
            "gold_bls.rpt_bls_observations",
            "gold_bls.mv_bls_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: (series_id, year, period) is a UNIQUE "
            "constraint on the silver fact, and the two serving relations carry "
            "unique indexes at their own wider grains, adding the geography and "
            "the published metric code. A duplicate is refused at write time, "
            "so it never becomes an evidence row. `fact_bls_observation` "
            "carries no index because it is a view over the silver fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bls.fact_labor_statistics",
                ("series_id", "year", "period"),
            ),
            EnforcedGrain(
                "gold_bls.rpt_bls_observations",
                ("geo_id", "observation_date", "series_id", "metric_code"),
            ),
            EnforcedGrain(
                "gold_bls.mv_bls_latest",
                ("geo_id", "series_id", "metric_code"),
            ),
        ),
    ),
    _rule(
        "DQ-BLS-002",
        "QUARANTINE",
        "reconciliation",
        "Request-sized series/year chunks reconcile so a partial backfill "
        "cannot appear complete; provider 'No Data Available' counts as "
        "emptiness only for the exact request.",
        (
            "control.bls_ingestion_slices",
            "silver_bls.observation_revision",
            "silver_bls.fact_labor_statistics",
        ),
    ),
    _rule(
        "DQ-BLS-003",
        "BLOCK",
        "conformance",
        "Series-ID grammar, program ownership, period codes, annual-average "
        "handling, and footnotes conform to synchronized metadata.",
        (
            "raw_bls.bls_datasets",
            "raw_bls.bls_series",
            "silver_bls.fact_labor_statistics",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: the series-id grammar, program ownership, period "
            "codes and annual-average handling are enforced by the parser and "
            "the registry, and no executor reads the stored rows back against "
            "synchronized metadata."
        ),
    ),
    _rule(
        "DQ-BLS-004",
        "BLOCK",
        "referential_integrity",
        "Every published BLS observation resolves its series and survey "
        "dimensions and its geography, and every measure-identified program's "
        "rows resolve a measure identity.",
        (
            "gold_bls.fact_bls_observation",
            "gold_bls.dim_bls_series",
            "gold_bls.dim_bls_survey",
            "gold_bls.dim_bls_measure",
            # The two the geography half actually reads. A rule may only
            # report against a relation it declares, and this half compares
            # the conformed facts with the resolution ledger rather than the
            # served projection: gold cannot hold a geography silver dropped,
            # so silver is where the drop is visible.
            "silver_bls.fact_labor_statistics",
            "silver_ref.geography_resolution",
        ),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_geography_accountability` compares the "
            "geographies the provider published, taken from "
            "`silver_bls.observation_revision` before any join, against the "
            "union of `silver_bls.fact_labor_statistics` and "
            "`silver_ref.geography_resolution`, and reports any that are in "
            "neither. It was unimplementable while an unresolved row was "
            "dropped rather than recorded: the comparison had only one side. "
            "Measure identity resolution stays proved by DB-036's test rather "
            "than by this rule. "
            "BLS does not block on a partly loaded reference the way Census "
            "ACS does, and the difference is deliberate: its DAG already "
            "refuses to run at all until the shared thresholds in "
            "`silver_ref.geography_guard` are met (DAG-020), and past that "
            "point a single missing county should be recorded and served "
            "around rather than used to withhold the other three thousand. "
            "ACS blocks because its transform rebuilds full history, where a "
            "missing geography means the reference backfill has not run."
        ),
    ),
    _rule(
        "DQ-BLS-005",
        "INFO",
        "temporal_integrity",
        "Expected frequency and published observation range are evaluated "
        "per series, never as one universal monthly requirement.",
        ("silver_bls.fact_labor_statistics",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: expected frequency and published range per series "
            "are not evaluated, so a series that stopped publishing is "
            "indistinguishable from one between releases."
        ),
    ),
    _rule(
        "DQ-BLS-006",
        "WARN",
        "revision_integrity",
        "Revision and benchmark changes are tracked without overwriting "
        "prior captured revisions.",
        ("silver_bls.observation_revision", "gold_bls.fact_bls_observation"),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: revisions are retained by the capture-first design "
            "(`silver_bls.observation_revision`), and no executor tracks a "
            "benchmark change or reports when one lands."
        ),
    ),
    _rule(
        "DQ-BLS-007",
        "BLOCK",
        "conformance",
        "BLS serving contract views preserve the published fact's identity, "
        "values, and metric codes, and the measure export publishes the grains "
        "the fact rows actually carry.",
        (
            "gold_bls.fact_observation",
            "gold_bls.v_metric_latest_by_geo",
            "gold_bls.v_metric_timeseries_by_geo",
            "gold_bls.measure_export",
            "gold_bls.metric_publisher",
        ),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_contract_conformance` is DQ-ACS-007's shape against BLS's identity: a metric code is the series except where a measure-identified programme publishes one metric across every geography it covers, so the published side reads `gold_bls.dim_bls_measure` -- the mapping the refresh itself uses rather than a restatement of its rule. It runs in about a minute. The published side excludes `M13`, the annual average the serving view deliberately does not serve as a month (DQ-BLS-008 reconciles it); counting it read every series-year BLS averages as unbacked, which is how the weekly run of 2026-10-12 failed 3,366 groups. Its first real run failed with 46 groups and the failure was real: the serving contract had been widened to publish a withheld observation and BLS had not been re-served since, so the API advertised `publishes_value_status: true` while its served rows still excluded every withheld value. No other guard could see that -- the schema tests check the columns exist and the capability test checks the flag matches the columns, and only this rule compares served data against published data."
        ),
    ),
    _rule(
        "DQ-BLS-008",
        "WARN",
        "reconciliation",
        "A derived calendar year agrees with BLS's own annual average wherever "
        "BLS publishes one, and a derived window holds a value only when every "
        "month is reported.",
        (
            "gold_bls.derived_calendar_rollup",
            "gold_bls.provider_annual_average",
        ),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_derived_annual_reconciliation` compares each complete derived year with the `M13` annual average BLS published for the same series and geography (ADR-0007: where both exist, a disagreement is a finding). The tolerance is one unit in the last place BLS published the annual average to (read from its source text), or a millionth of the value, whichever is larger: BLS averages its unrounded months and rounds to the series' published precision, while the derived year averages the months as published, already rounded, so the two sides carry two half-unit roundings and can differ by up to one unit and by nothing else. That precision varies -- one decimal for CPI indexes before 2007 and for CES employment, three for current CPI -- and the first weekly run on a full warehouse, with a fixed third-decimal tolerance, reported 289 one-decimal years (CPI-U 1990: 130.658 derived, 130.7 published) that were BLS's rounding, not disagreements; the second run, at half a unit, still reported 145 one-decimal years a little over 0.05 apart (the monthly rounding the half-unit bound left out). A disagreement is recorded as `warn`, matching the rule's WARN severity. The completeness half is enforced rather than measured: the table's CHECK refuses a value on a window missing a month and a reason on a complete one."
        ),
    ),
    _rule(
        "DQ-BLS-009",
        "WARN",
        "temporal_integrity",
        "A CPI metro BLS publishes every other month carries no value in two "
        "consecutive months: a value in an off month is not BLS's cadence.",
        ("silver_bls.fact_labor_statistics",),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_bimonthly_cadence` reads the monthly CPI series of every BLS metro other than New York, Chicago and Los Angeles (which BLS publishes monthly) and reports each pair of consecutive months that both hold a value (grocery-and-gasoline-prices). Average prices are not checked: BLS states no every-other-month cadence for them."
        ),
    ),
    _rule(
        "DQ-BLS-010",
        "WARN",
        "freshness",
        "A stored BLS series or area list has refreshed within six months: "
        "a list kept through download.bls.gov's refusals is dated, not wrong, "
        "until it ages past the point ADR-0015 says to revisit.",
        ("raw_bls.bls_list_refresh",),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_list_freshness` reads `raw_bls.bls_list_refresh`, which each BLS list loader writes in the transaction that stores the list (`bls/list_refresh.py`), and warns on every list whose last refresh -- or, for a list refused since before any refresh was recorded, the start of the refusal -- is more than six months old. The evidence names the list, how it last refreshed (`download`, `api_catalog` or `manual`) and the latest refusal. A list the owner downloaded by hand into `manual_downloads/bls/` is dated by the file's modified time, so a warning means: download that list again (ADR-0015). One row per list, so the read is trivially small and needs no speed gate."
        ),
    ),
    _rule(
        "DQ-BLS-011",
        "BLOCK",
        "conformance",
        "A stored BLS value is the number BLS published: the silver fact "
        "equals the source token it was read from, digit for digit.",
        ("silver_bls.fact_labor_statistics",),
        automation="automated",
        automation_note=(
            "`quality.sources.bls_value_exactness` compares every valid silver fact whose `source_value` is a numeric token with that token read as NUMERIC, and fails on each row where they differ, naming the series, period, stored value and token (ETL-142). It exists because the silver transform once let polars infer the value column's decimal scale from the first 100 rows of a program and rounded every later value to it: CES average hourly earnings of 32.75 were stored as 33, current CPI indexes lost two of their three decimals, and JOLTS and CPS rates lost theirs, while DQ-BLS-007 passed because it compares serving with silver, not silver with the publication. Rows loaded before `027_acs_bls_fact_lineage.sql` carry no token and are not read; the transform writes the token with every value it changes, so a corrected row is covered. One pass over the fact table (about 7 million rows), with no join."
        ),
    ),
    _rule(
        "DQ-FRED-001",
        "BLOCK",
        "uniqueness",
        "FRED silver and gold facts are unique at (series_id, observation_date).",
        (
            "silver_fred.fact_economic_indicators",
            "gold_fred.fact_fred_observation",
            "gold_fred.rpt_fred_observations",
            "gold_fred.mv_fred_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: (series_id, observation_date) is a UNIQUE "
            "constraint on `silver_fred.fact_economic_indicators`, and both "
            "serving relations carry unique indexes that add the published "
            "metric code and the two real-time bounds a revision is dated by. A "
            "duplicate is refused at write time, so it never becomes an "
            "evidence row. `fact_fred_observation` carries no index because it "
            "is a view over the silver fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fred.fact_economic_indicators",
                ("series_id", "observation_date"),
            ),
            EnforcedGrain(
                "gold_fred.rpt_fred_observations",
                (
                    "observation_date",
                    "series_id",
                    "metric_code",
                    "realtime_start",
                    "realtime_end",
                ),
            ),
            EnforcedGrain(
                "gold_fred.mv_fred_latest",
                ("series_id", "metric_code", "realtime_start", "realtime_end"),
            ),
        ),
    ),
    _rule(
        "DQ-FRED-002",
        "QUARANTINE",
        "reconciliation",
        "Configured series, requested date ranges, captures, silver revisions, "
        "and published current observations reconcile per domain.",
        (
            "control.fred_ingestion_slices",
            "raw_fred.fred_datasets",
            "silver_fred.fact_economic_indicators",
        ),
    ),
    _rule(
        "DQ-FRED-003",
        "BLOCK",
        "conformance",
        "The FRED missing marker stays distinct from numeric zero, and every "
        "configured series has metadata and exactly one domain owner.",
        (
            "raw_fred.fred_series",
            "silver_fred.observation_revision",
            "silver_fred.fact_economic_indicators",
        ),
        automation="automated",
        automation_note=(
            "Measured by `fred_missing_marker_and_series_ownership`. The zero "
            "half is an `AGENTS.md` invariant -- never silently convert a "
            "missing value to zero -- and FRED publishes its missing marker as "
            '`"."` in a numeric field, the shape that becomes `0` when a '
            "parser is careless. "
            "`fact_economic_indicators_published_value_check` already refuses "
            "one direction (a `valid` row carries a value) and not the other: "
            "a row marked `missing` carrying a number anyway, which is what a "
            "zero-filling parser produces. That, and any disagreement between "
            "`is_missing` and `value_status` -- two columns recording one fact "
            "-- are counted. The ownership half counts a series appearing "
            "under more than one domain, and a series in the fact with no "
            "`raw_fred.fred_series` row, whose units and frequency nobody can "
            "state."
        ),
    ),
    _rule(
        "DQ-FRED-004",
        "BLOCK",
        "temporal_integrity",
        "Observation dates validate against each series' frequency and "
        "source observation range.",
        (
            "silver_fred.fact_economic_indicators",
            "gold_fred.dim_fred_series",
            "raw_fred.fred_series",
        ),
        automation="automated",
        automation_note=(
            "Measured by `fred_observation_dates_within_the_published_range`, "
            "in the two halves the summary names. The range comes from "
            "`raw_fred.fred_series`, which is where FRED's own "
            "`observation_start`/`observation_end` live -- added to this "
            "rule's objects because it is what the summary's \"source "
            'observation range" refers to. Both bounds are nullable and a '
            "null narrows nothing, so each side is tested only where the "
            "provider stated it. "
            "The frequency half checks period-start alignment for `Monthly`, "
            "`Quarterly`, `Semiannual` and `Annual`, and deliberately "
            "constrains neither daily nor weekly series: a weekly series is "
            "dated by its own week-ending day, which varies per series, so a "
            "rule there would refuse dates FRED legitimately publishes. A "
            "frequency string in neither list is reported as unrecognised "
            "rather than skipped, so the arm cannot quietly come to cover "
            "nothing if a label changes."
        ),
    ),
    _rule(
        "DQ-FRED-005",
        "INFO",
        "freshness",
        "Freshness windows apply per frequency; daily through annual series "
        "never share one threshold.",
        ("gold_fred.mv_fred_latest",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: per-frequency freshness windows are declared and "
            "not evaluated; DQ-FRED-002 measures the ledger, not the window."
        ),
    ),
    _rule(
        "DQ-FRED-006",
        "WARN",
        "plausibility",
        "Unusually large FRED changes warn and are never automatic invalidation.",
        ("gold_fred.fact_fred_observation",),
    ),
    _rule(
        "DQ-FRED-007",
        "BLOCK",
        "conformance",
        "FRED serving contract views preserve the published fact's identity, "
        "values, and metric codes.",
        (
            "gold_fred.fact_observation",
            "gold_fred.v_metric_latest_by_geo",
            "gold_fred.v_metric_timeseries_by_geo",
            "gold_fred.metric_publisher",
        ),
    ),
    _rule(
        "DQ-FRED-008",
        "BLOCK",
        "conformance",
        "A stored FRED value is the number FRED published: the silver fact "
        "equals the source token it was read from, digit for digit.",
        ("silver_fred.fact_economic_indicators",),
        automation="automated",
        automation_note=(
            "`quality.sources.fred_value_exactness` compares every valid silver fact whose `source_value` is a numeric token with that token read as NUMERIC, and fails on each row where they differ, naming the series, date, stored value and token (ETL-142). The FRED transform had the polars scale inference DQ-BLS-011 describes: MORTGAGE30US 7.21 was stored as 7 and CPIAUCSL 337.476 as 337.5. DQ-FRED-007 compares serving with silver and so could not see it."
        ),
    ),
    # -- Census PEP --------------------------------------------------------
    _rule(
        "DQ-PEP-001",
        "BLOCK",
        "uniqueness",
        "PEP facts are unique at the capture grain and at the natural key "
        "(dataset, vintage, metric, geography, year).",
        (
            "silver_pep.fact_population_estimate",
            "gold_pep.population_estimate_revision",
            "gold_pep.population_estimate_latest",
            "gold_pep.rpt_pep_observations",
            "gold_pep.mv_pep_latest",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented, and only half of this rule could be enforced. The "
            "capture grain is the fact table's primary key. The natural key is "
            "not a constraint and must not become one: a second capture of the "
            "same vintage is legitimate, and "
            "`gold_pep.population_estimate_revision` resolves it by capture "
            "recency rather than refusing it -- so `pep_fact_natural_key_idx` "
            "is a lookup index, not a key, despite its name. Natural-key "
            "uniqueness is therefore a property of that view, which produces it "
            "by construction, and nothing measures either half."
        ),
    ),
    _rule(
        "DQ-PEP-002",
        "BLOCK",
        "completeness",
        "Only captures with a complete release_load verdict publish; an "
        "incomplete load carries its reason and never feeds gold.",
        (
            "silver_pep.release_load",
            "gold_pep.population_estimate_revision",
        ),
    ),
    _rule(
        "DQ-PEP-003",
        "QUARANTINE",
        "reconciliation",
        "Registered datasets and vintages reconcile to captures, loads, and "
        "published observations; registry-excluded levels are valid emptiness.",
        (
            "silver_pep.pep_dataset",
            "silver_pep.pep_release",
            "silver_pep.fact_population_estimate",
        ),
    ),
    _rule(
        "DQ-PEP-004",
        "BLOCK",
        "conformance",
        "The frozen Census null-sentinel set and value_status semantics hold; "
        "only valid rows carry a number; component sign rules hold.",
        (
            "silver_pep.observation_revision",
            "silver_pep.fact_population_estimate",
            "silver_pep.dim_measure",
        ),
    ),
    _rule(
        "DQ-PEP-005",
        "BLOCK",
        "revision_integrity",
        "Prior vintages are retained; current-revision selection within a "
        "vintage is by capture recency; latest-vintage selection is a "
        "separate projection.",
        (
            "gold_pep.population_estimate_revision",
            "gold_pep.population_estimate_latest",
            "gold_pep.population_change",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: prior vintages are retained by the revision model "
            "and current-revision selection is by capture recency in the "
            "projection; no executor reads the relations back to confirm "
            "either."
        ),
    ),
    _rule(
        "DQ-PEP-006",
        "WARN",
        "plausibility",
        "Vintage-over-vintage revisions to the same (metric, geography, year) "
        "warn and never automatically invalidate.",
        ("gold_pep.population_estimate_revision",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: no plausibility executor exists for PEP, so a "
            "vintage-over-vintage revision to the same (metric, geography, "
            "year) is never warned about."
        ),
    ),
    _rule(
        "DQ-PEP-007",
        "BLOCK",
        "conformance",
        "PEP publisher exports preserve metric identity and the annual time grain.",
        ("gold_pep.measure_export", "gold_pep.metric_publisher"),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: no executor confirms the PEP publisher exports "
            "preserve metric identity and the annual time grain."
        ),
    ),
    # -- CDC ---------------------------------------------------------------
    _rule(
        "DQ-CDC-001",
        "BLOCK",
        "uniqueness",
        "CDC facts are unique at (asset, release watermark, source record).",
        (
            "silver_cdc.fact_health_observation",
            "gold_cdc.health_observation",
            "gold_cdc.latest_release_observation",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: (asset_id, release_watermark, "
            "source_record_id) is a UNIQUE constraint on the CDC fact relation, "
            "so a duplicate is refused at write time and never becomes an "
            "evidence row. The two gold relations carry no constraint because "
            "they are views over that fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("asset_id", "release_watermark", "source_record_id"),
            ),
        ),
    ),
    _rule(
        "DQ-CDC-002",
        "QUARANTINE",
        "revision_integrity",
        "Release watermarks advance monotonically per asset; backward "
        "watermarks, schema changes, and dataset replacements quarantine "
        "rather than overwrite.",
        ("control.cdc_dataset_release", "silver_cdc.dim_dataset_release"),
    ),
    _rule(
        "DQ-CDC-003",
        "BLOCK",
        "completeness",
        "A CDC release publishes only when complete; partial pages cannot "
        "advance the published watermark, and a bulk release's paged total "
        "must equal CDC's own count(*).",
        (
            "control.cdc_dataset_release",
            "control.cdc_release_page",
            "silver_cdc.fact_health_observation",
            "gold_cdc.health_observation",
        ),
    ),
    _rule(
        "DQ-CDC-004",
        "BLOCK",
        "conformance",
        "Suppression semantics are exact: CDI suppression is absent datavalue "
        "with footnotes retained; PLACES suppression requires the suppression "
        "footnote; suppressed and missing are never zero.",
        ("silver_cdc.fact_health_observation", "silver_cdc.observation_quarantine"),
    ),
    _rule(
        "DQ-CDC-005",
        "BLOCK",
        "referential_integrity",
        "Every CDC observation resolves its release, measure, stratum, and "
        "geography status; confidence intervals stay ordered.",
        (
            "silver_cdc.fact_health_observation",
            "silver_cdc.dim_measure",
            "silver_cdc.dim_stratum",
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("asset_id", "release_watermark"),
                kind="foreign_key",
                constraint_name=(
                    "fact_health_observation_asset_id_release_watermark_fkey"
                ),
                references="silver_cdc.dim_dataset_release",
                referenced_columns=("asset_id", "release_watermark"),
            ),
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("asset_id", "measure_id", "value_type_id"),
                kind="foreign_key",
                constraint_name=(
                    "fact_health_observation_asset_id_measure_id_value_type_id_fkey"
                ),
                references="silver_cdc.dim_measure",
            ),
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("stratum_id",),
                kind="foreign_key",
                constraint_name="fact_health_observation_stratum_id_fkey",
                references="silver_cdc.dim_stratum",
                referenced_columns=("stratum_id",),
            ),
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("geography_status",),
                kind="check",
                constraint_name="fact_health_observation_geography_status_check",
            ),
            EnforcedGrain(
                "silver_cdc.fact_health_observation",
                ("confidence_lower", "confidence_upper"),
                kind="check",
                constraint_name="fact_health_observation_check2",
            ),
        ),
        automation="enforced",
        automation_note=(
            "Every clause is refused by "
            "`src/data_ingestion_toolbox/cdc/DDL/silver_cdc.sql` "
            "at write time. Foreign keys resolve the release, the measure "
            "identity and the stratum; a CHECK holds `geography_status` to "
            "the three values it may take; and a CHECK refuses an inverted "
            "confidence interval. An observation that violates any of them "
            "cannot be stored, so there is no population to measure after the "
            "fact."
        ),
    ),
    _rule(
        "DQ-CDC-006",
        "INFO",
        "freshness",
        "Freshness is evaluated per asset cadence: CDI irregular, PLACES "
        "annual, both checked weekly.",
        ("silver_cdc.dim_dataset_release",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: per-asset freshness cadence is declared and not "
            "evaluated; DQ-CDC-002 measures the slice ledger, not the cadence."
        ),
    ),
    _rule(
        "DQ-CDC-007",
        "BLOCK",
        "conformance",
        "CDC publisher exports preserve measure identity, and every served "
        "observation's span is a time grain its measure publishes.",
        (
            "gold_cdc.measure_export",
            "gold_cdc.metric_publisher",
            "gold_cdc.health_observation",
        ),
        automation="automated",
        automation_note=(
            "Measured by `cdc_publisher_export_conformance`. "
            "The identity arm reads the export. `source_object_key` "
            "is `asset_id || ':' || measure_id || ':' || value_type_id`, so a "
            "component containing that delimiter makes the key ambiguous -- "
            "`a:b` + `c` and `a` + `b:c` compose to the same string -- and "
            "nothing downstream can take it apart; the composed key is held "
            "unique as well, because a collision arriving any other way has "
            "the same consequence. "
            "The grain arm asks whether the data supports the claim: "
            "`gold_cdc.health_observation` carries `period_start` and "
            "`period_end` as integer years, so an annual observation is one "
            "where they are equal and any other spans several years "
            "(`MULTI_YEAR`); each served span must be a grain the measure's "
            "publisher row claims. The publisher used to write "
            "`ARRAY['ANNUAL']` as a literal, and the first weekly run on a "
            "loaded warehouse (2026-10-12) failed 40,086 rows on it: CDC's "
            "Chronic Disease Indicators publish cancer incidence (`CAN01`) "
            "as 2015-2019. The publisher now reads the grain from the rows, "
            "and `MULTI_YEAR`, outside the calendar vocabulary, is refused "
            "by the comparison check rather than held as one year's value. "
            "Evidence names each measure and span once, not per geography."
        ),
    ),
    # -- FBI UCR -----------------------------------------------------------
    _rule(
        "DQ-FBI-001",
        "BLOCK",
        "uniqueness",
        "FBI facts are unique at (product, release, source record) and "
        "participation at (product, release, subject, period).",
        (
            "silver_fbi.fact_crime_observation",
            "silver_fbi.fact_reporting_participation",
            "gold_fbi.crime_observation",
            "gold_fbi.latest_release_observation",
            "gold_fbi.latest_release_fact",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: both grains are UNIQUE constraints -- on "
            "the crime-observation fact and on the reporting-participation fact "
            "-- so a duplicate is refused at write time and never becomes an "
            "evidence row. The gold relations carry no constraint because "
            "they are views over those facts."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fbi.fact_crime_observation",
                ("product_id", "release_key", "source_record_id"),
            ),
            EnforcedGrain(
                "silver_fbi.fact_reporting_participation",
                ("product_id", "release_key", "subject_type", "subject_code", "period"),
            ),
        ),
    ),
    _rule(
        "DQ-FBI-002",
        "BLOCK",
        "referential_integrity",
        "No crime observation publishes without a reporting-participation "
        "coverage interpretation; coverage basis is recorded, never imputed.",
        (
            "silver_fbi.fact_crime_observation",
            "silver_fbi.fact_reporting_participation",
            "gold_fbi.crime_observation",
            "gold_fbi.reporting_coverage",
        ),
    ),
    _rule(
        "DQ-FBI-003",
        "BLOCK",
        "conformance",
        "Reported and not_reported stay distinct: a published zero is a "
        "value, an absent month is NULL, and no rule conflates them.",
        ("silver_fbi.fact_crime_observation", "gold_fbi.crime_observation"),
    ),
    _rule(
        "DQ-FBI-004",
        "BLOCK",
        "conformance",
        "The agency aggregation boundary holds: agency-grain observations "
        "are never summed into county or city totals, and every resolved "
        "relationship claims the confidence its evidence earns -- `exact` "
        "from the registered state-code contract, `reviewed` from a reviewed "
        "crosswalk, `derived` from a county label match, and nothing claims "
        "more than that.",
        (
            "gold_fbi.agency_observation_area_filter",
            "gold_fbi.agency_geography",
            "silver_fbi.agency_geography_relationship",
            "silver_fbi.reviewed_place_crosswalk",
            "silver_fbi.dim_state_code",
        ),
    ),
    _rule(
        "DQ-FBI-005",
        "QUARANTINE",
        "reconciliation",
        "Every release reconciles directory and observation slice counts to "
        "silver revisions and quarantines before publication; ambiguous "
        "geography is withheld from gold but stays queryable.",
        (
            "control.fbi_ucr_release",
            "silver_fbi.agency_revision",
            "silver_fbi.observation_revision",
            "silver_fbi.participation_revision",
            "silver_fbi.slice_quarantine",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: the release replay reconciles slice counts and "
            "refuses an incomplete set, and no executor reads a published "
            "release back to confirm the reconciliation held or that ambiguous "
            "geography stayed out of gold."
        ),
    ),
    _rule(
        "DQ-FBI-006",
        "BLOCK",
        "revision_integrity",
        "Release identity comes from provider refresh_date; /LATEST is "
        "capture input, a backward refresh quarantines, and prior releases "
        "are retained.",
        (
            "silver_fbi.dim_ucr_dataset_release",
            "silver_fbi.dim_agency",
            "silver_fbi.dim_agency_version",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: release identity comes from the provider's refresh "
            "date by construction, and no executor confirms a backward refresh "
            "quarantined or that prior releases were retained."
        ),
    ),
    _rule(
        "DQ-FBI-007",
        "BLOCK",
        "conformance",
        "Measure identity separation holds: counted-entity bases never share "
        "a measure, and only absolute totals carry the additive-within-"
        "subject characteristic.",
        (
            "silver_fbi.dim_offense_measure",
            "gold_fbi.measure_export",
            "gold_fbi.metric_publisher",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: measure identity separation is a property of the "
            "registry's measure definitions, and no executor reads the "
            "published measures back to confirm counted-entity bases never "
            "share one."
        ),
    ),
    _rule(
        "DQ-FBI-008",
        "BLOCK",
        "reconciliation",
        "The derived county roll-up (ETL-053) sums only reported agency "
        "absolute totals through resolved effective-dated county "
        "relationships, states reporting-versus-mapped coverage and its "
        "contributing ORIs, flags multi-county contributors, publishes no "
        "row for a county period with no reporting agency, and derives no "
        "rate.",
        (
            "gold_fbi.county_rollup",
            "gold_fbi.latest_county_rollup",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented as a measured rule: both views read "
            "`gold_fbi.county_rollup_month`, recomputed from "
            "`gold_fbi.crime_observation` and the resolved county "
            "relationships in the transaction that publishes each product, "
            "and DQ-FBI-014 fails a published product whose rows were never "
            "computed. The derivation semantics -- "
            "reported-only summation, the no-zero rule, the multi-county "
            "whole-count rule, and the derived labeling -- are pinned by "
            "the ETL-053 static contract tests in "
            "tests/unit/fbi_ucr/test_fbi_county_rollup.py and real "
            "warehouse/API tests in tests/integration/database/"
            "test_fbi_ucr_pipeline.py and tests/e2e/test_fbi_ucr_pipeline.py; no executor "
            "reads the published roll-up back against an independent "
            "recomputation."
        ),
    ),
    _rule(
        "DQ-FBI-009",
        "BLOCK",
        "uniqueness",
        "A derived FBI UCR window is unique per metric, subject and calendar "
        "window, and holds a value only when every month in it is reported.",
        ("gold_fbi.derived_calendar_rollup", "gold_fbi.calendar_window_observation"),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: a unique index refuses a second row for "
            "one metric, geography, subject, grain and window, and the table's "
            "CHECK accepts either a complete window with a value and no reason "
            "or an incomplete one with a reason and no value, so a month FBI "
            "marks `not_reported` can never be summed as zero. The builder "
            "counts the expected months from the calendar, not from the rows "
            "that exist."
        ),
        enforced_grains=(
            EnforcedGrain(
                "gold_fbi.derived_calendar_rollup",
                ("metric_code", "geo_id", "subject_code", "grain", "window_start"),
            ),
        ),
    ),
    _rule(
        "DQ-FBI-017",
        "BLOCK",
        "conformance",
        "A near-empty agency month (ADR-0012 amendment, 2026-12-28) is a "
        "tenth or less of a judged usual month of 20 or more offenses; an "
        "agency-year is judged only on six or more reference months; a "
        "flagged county month names its agencies, whose usual offenses are a "
        "tenth or more of the county's; each is one row per its grain.",
        (
            "gold_fbi.return_a_agency_usual",
            "gold_fbi.return_a_low_report_month",
            "gold_fbi.county_low_report_month",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: each table's primary key refuses a second "
            "row for its grain, and its CHECK refuses a row outside the rule "
            "(judged exactly when six or more reference months; a flagged "
            "month at a tenth or less of a usual of 20 or more; a flagged "
            "county month with agencies weighing a tenth or more). Which "
            "months are flagged is the refresh's choice; the tests run it on "
            "the real months of nine agencies."
        ),
        enforced_grains=(
            EnforcedGrain(
                "gold_fbi.return_a_agency_usual", ("release_key", "ori", "data_year")
            ),
            EnforcedGrain(
                "gold_fbi.return_a_low_report_month", ("release_key", "ori", "period")
            ),
            EnforcedGrain(
                "gold_fbi.county_low_report_month",
                ("product_id", "release_key", "geo_id", "period"),
            ),
        ),
    ),
    _rule(
        "DQ-FBI-010",
        "BLOCK",
        "reconciliation",
        "A county crime rate (ADR-0012) divides the reported offenses of "
        "exactly the agencies it lists as contributing by exactly their FBI "
        "populations; no contributing agency is also excluded as "
        "multi-county; a rate is present exactly when no refusal reason is; "
        "and no rate is published under the 50 percent coverage floor.",
        (
            "gold_fbi.county_agency_rate",
            "gold_fbi.latest_county_agency_rate",
        ),
    ),
    _rule(
        "DQ-FBI-014",
        "BLOCK",
        "freshness",
        "Every published product's county crime rate, fact counts and stored "
        "county roll-up were refreshed in or after that product's newest "
        "publication (the refresh stamp, not the row stamps, which the churn "
        "rule leaves on unchanged rows); a product with county-linked "
        "agencies and a published release has served rate rows and stored "
        "county roll-up rows, and a product with published facts has counts.",
        (
            "gold_fbi.product_refresh",
            "gold_fbi.county_agency_rate_month",
            "gold_fbi.release_fact_count",
            "gold_fbi.county_rollup_month",
        ),
    ),
    _rule(
        "DQ-FBI-011",
        "WARN",
        "reconciliation",
        "Violent and property totals summed from the Return A master file's "
        "offense components equal the CDE's published totals for every "
        "agency and month both publish; a gap of at most three offenses or 5 "
        "percent is the CDE's revision after the master file was cut and "
        "warns, naming the month, and a larger gap fails.",
        ("gold_fbi.latest_release_observation",),
    ),
    _rule(
        "DQ-FBI-016",
        "WARN",
        "completeness",
        "Each Return A line is an agency, an exact repeat or a dropped line "
        "with evidence for the current capture and parser contract. "
        "The reported offenses of a state's agencies "
        "agree with the CDE's state row in every year the CDE publishes "
        "whole (a state-year with no Return A total, or summing to 0 "
        "against more, fails): a gap beyond 25 "
        "offenses or 2 percent warns, beyond 10 percent fails, each "
        "state-year named. An absent owner or an unrecognized label on a "
        "shared prefix warns.",
        (
            "control.fbi_return_a_state_total",
            "control.fbi_return_a_year",
            "control.fbi_return_a_dropped_line",
            "silver_fbi.fact_crime_observation",
            "control.fbi_return_a_agency_code",
        ),
    ),
    _rule(
        "DQ-FBI-015",
        "BLOCK",
        "referential_integrity",
        "Every FBI fact names a source row silver still holds: a CDE fact its "
        "observation or participation revision row, a Return A fact the "
        "master-file line it was read from.",
        (
            "silver_fbi.fact_crime_observation",
            "silver_fbi.fact_reporting_participation",
            "silver_fbi.observation_revision",
            "silver_fbi.participation_revision",
            "silver_fbi.return_a_source_row",
        ),
    ),
    # -- USDA NASS ---------------------------------------------------------
    _rule(
        "DQ-NASS-001",
        "BLOCK",
        "uniqueness",
        "NASS facts are unique at the complete Quick Stats grain "
        "(product, release watermark, source record), never commodity/year.",
        (
            "silver_nass.fact_crop_observation",
            "gold_nass.crop_observation",
            "gold_nass.latest_release_observation",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: (product_id, release_watermark, "
            "source_record_id) -- the complete Quick Stats grain, which the "
            "source record id digests -- is a UNIQUE constraint on the NASS "
            "fact relation, so a duplicate is refused at write time and never "
            "becomes an evidence row. The two gold relations carry no "
            "constraint because they are views over that fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("product_id", "release_watermark", "source_record_id"),
            ),
        ),
    ),
    _rule(
        "DQ-NASS-002",
        "QUARANTINE",
        "completeness",
        "The slice ledger reconciles preflight counts to captured rows; "
        "over-limit and partial slices never advance the published watermark.",
        ("control.usda_nass_release", "control.usda_nass_slice"),
    ),
    _rule(
        "DQ-NASS-003",
        "BLOCK",
        "conformance",
        "The full Quick Stats suppression vocabulary maps each symbol to its "
        "own value status, applies independently to CV values, and retains "
        "exact provider text.",
        ("silver_nass.fact_crop_observation", "silver_nass.observation_quarantine"),
    ),
    _rule(
        "DQ-NASS-004",
        "BLOCK",
        "referential_integrity",
        "Every NASS observation resolves its release, commodity, statistic, "
        "and domain dimensions; unsupported geography is explicit.",
        (
            "silver_nass.fact_crop_observation",
            "silver_nass.dim_dataset_release",
            "silver_nass.dim_commodity",
            "silver_nass.dim_statistic",
            "silver_nass.dim_domain",
            "silver_nass.observation_revision",
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("product_id", "release_watermark"),
                kind="foreign_key",
                constraint_name=(
                    "fact_crop_observation_product_id_release_watermark_fkey"
                ),
                references="silver_nass.dim_dataset_release",
                referenced_columns=("product_id", "release_watermark"),
            ),
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("commodity_sk",),
                kind="foreign_key",
                constraint_name="fact_crop_observation_commodity_sk_fkey",
                references="silver_nass.dim_commodity",
                referenced_columns=("commodity_sk",),
            ),
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("statistic_sk",),
                kind="foreign_key",
                constraint_name="fact_crop_observation_statistic_sk_fkey",
                references="silver_nass.dim_statistic",
                referenced_columns=("statistic_sk",),
            ),
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("domain_sk",),
                kind="foreign_key",
                constraint_name="fact_crop_observation_domain_sk_fkey",
                references="silver_nass.dim_domain",
                referenced_columns=("domain_sk",),
            ),
            EnforcedGrain(
                "silver_nass.fact_crop_observation",
                ("geo_type", "geo_id"),
                kind="check",
                constraint_name="fact_crop_observation_check4",
            ),
        ),
        automation="enforced",
        automation_note=(
            "`src/data_ingestion_toolbox/usda_nass/DDL/silver_nass.sql` refuses every "
            "clause at write time. NOT NULL foreign keys resolve the release, "
            "commodity, statistic and domain dimensions, and the CHECK "
            "`(geo_type = 'unsupported') = (geo_id IS NULL)` is the 'explicit "
            "unsupported geography' clause stated exactly: a row may not claim "
            "an unsupported geography while carrying an id, nor carry no id "
            "while claiming a supported one."
        ),
    ),
    _rule(
        "DQ-NASS-005",
        "BLOCK",
        "conformance",
        "additive_behavior propagates into series and publisher "
        "characteristics; not_established stays visibly unknown.",
        (
            "gold_nass.crop_series",
            "gold_nass.measure_export",
            "gold_nass.metric_publisher",
            "gold_bls_qcew.metric_publisher",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: `additive_behavior` propagation into series and "
            "publisher characteristics is a property of the publisher DDL, and "
            "no executor reads the published characteristics back."
        ),
    ),
    _rule(
        "DQ-NASS-006",
        "INFO",
        "freshness",
        "Survey products follow revised-until-final expectations and the "
        "census product periodic-final; recent-window and full sweeps "
        "reconcile to the same retained releases.",
        ("silver_nass.dim_dataset_release",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: survey revised-until-final expectations and the "
            "recent-window/full-sweep agreement are declared and not evaluated."
        ),
    ),
    # -- EIA retail gasoline (grocery-and-gasoline-prices) ---------------------
    _rule(
        "DQ-EIA-001",
        "BLOCK",
        "uniqueness",
        "EIA prices are unique per (series, week, capture): a week EIA revises "
        "is a second reading beside the first.",
        (
            "silver_eia.fact_retail_price",
            "silver_eia.fact_energy_price",
            "gold_eia.observation_revision",
            "gold_eia.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_eia.fact_retail_price",
                ("series_id", "week_start", "capture_id"),
            ),
            EnforcedGrain(
                "silver_eia.fact_energy_price",
                ("series_id", "period_start", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-EIA-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed read accounts for every captured row, and no captured "
        "read is left unreplayed.",
        (
            "control.eia_read",
            "control.eia_page",
            "silver_eia.price_revision",
            "silver_eia.energy_price_revision",
            "silver_eia.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-EIA-003",
        "BLOCK",
        "conformance",
        "A price is a positive number in its route's stated unit or a missing "
        "period with no number; a missing period is never zero.",
        (
            "silver_eia.fact_retail_price",
            "silver_eia.fact_energy_price",
            "silver_eia.price_revision",
            "gold_eia.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid row "
            "without a value, a missing row with one, and any value that is not "
            "positive; the revision's unit is fixed to $/GAL."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_eia.fact_retail_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="eia_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_eia.fact_retail_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="eia_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_eia.fact_energy_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="eia_energy_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_eia.fact_energy_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="eia_energy_fact_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-EIA-004",
        "WARN",
        "referential_integrity",
        "Every area EIA publishes resolves to the shared reference: the nation, "
        "a state by its USPS code, or an EIA PADD or city loaded as a provider area.",
        ("silver_eia.fact_retail_price",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented as an executor: each read ledgers every area in "
            "`silver_ref.geography_resolution` and the shared DQ-SHARED geography "
            "rules read that ledger, but no EIA-specific rule fails on an "
            "unmapped area."
        ),
    ),
    _rule(
        "DQ-EIA-005",
        "WARN",
        "temporal_integrity",
        "A heating oil or propane price falls in a month EIA surveys (October "
        "to March): a value outside the season is kept as published and "
        "reported, never dropped.",
        ("silver_eia.fact_energy_price",),
        automation="automated",
        automation_note=(
            "`quality.sources.eia_outside_survey_season` reports every valid "
            "energy price the replay flagged `outside_survey_season` (a month "
            "the route's registry entry does not survey) in a published read "
            "(home-heating-fuel-prices). A summer week EIA does not publish has "
            "no row and is not a finding."
        ),
    ),
    # -- HealthCare.gov plan premiums (health-insurance-premiums) -----------
    _rule(
        "DQ-MARKET-001",
        "BLOCK",
        "uniqueness",
        "A Marketplace figure has one row per measure, place, plan year "
        "and captured file; a corrected file is a second row beside the first.",
        (
            "silver_cms_marketplace.fact_figure",
            "silver_cms_marketplace.county_listing",
            "silver_cms_marketplace.enrollment_place",
            "gold_cms_marketplace.observation_revision",
            "gold_cms_marketplace.observation_latest",
            "gold_cms_marketplace.county_rating_area",
            "gold_cms_marketplace.state_coverage",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cms_marketplace.fact_figure",
                ("metric_key", "geo_id", "plan_year", "capture_id"),
            ),
            EnforcedGrain(
                "silver_cms_marketplace.county_listing",
                ("capture_id", "state_code", "source_county"),
            ),
        ),
    ),
    _rule(
        "DQ-MARKET-002",
        "BLOCK",
        "conformance",
        "A county with no plan of a metal level has a missing figure with its "
        "reason and no number, never a zero or another county's figure; so has "
        "a figure CMS withholds or a state did not report.",
        (
            "silver_cms_marketplace.fact_figure",
            "gold_cms_marketplace.measure_definition",
            "gold_cms_marketplace.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cms_marketplace.fact_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="cms_marketplace_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_cms_marketplace.fact_figure",
                ("value_status", "value", "missing_reason"),
                kind="check",
                constraint_name="cms_marketplace_fact_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-MARKET-003",
        "QUARANTINE",
        "reconciliation",
        "Each published file stores every figure of every placed county, state "
        "and the nation, agrees with the record count CMS states in it, and no newest "
        "read of a file is left unreplayed or refused.",
        (
            "control.cms_marketplace_file",
            "silver_cms_marketplace.fact_figure",
            "silver_cms_marketplace.quarantine",
            "gold_cms_marketplace.file_latest",
        ),
    ),
    _rule(
        "DQ-MARKET-004",
        "WARN",
        "completeness",
        "Counties and states of a newest published file that could not be "
        "placed on one area of the shared geography are counted. Their "
        "figures are in the captured file and are not served.",
        (
            "silver_cms_marketplace.county_listing",
            "silver_cms_marketplace.enrollment_place",
            "control.cms_marketplace_file",
        ),
    ),
    # -- American Time Use Survey (american-time-use) -----------------------
    _rule(
        "DQ-ATUS-001",
        "BLOCK",
        "uniqueness",
        "A time-use estimate has one row per series, year and captured answer; a "
        "revised estimate is a second row beside the first.",
        (
            "silver_bls_atus.fact_figure",
            "silver_bls_atus.series_catalog",
            "gold_bls_atus.observation_revision",
            "gold_bls_atus.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bls_atus.fact_figure",
                ("series_id", "year", "capture_id"),
            ),
            EnforcedGrain(
                "silver_bls_atus.series_catalog",
                ("capture_id", "series_id"),
            ),
        ),
    ),
    _rule(
        "DQ-ATUS-002",
        "BLOCK",
        "conformance",
        "An estimate BLS does not publish is missing with its reason and BLS's "
        "footnote and has no number, never a zero.",
        ("silver_bls_atus.fact_figure",),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bls_atus.fact_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="bls_atus_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_bls_atus.fact_figure",
                ("value_status", "value", "missing_reason"),
                kind="check",
                constraint_name="bls_atus_fact_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-ATUS-003",
        "QUARANTINE",
        "reconciliation",
        "Each published answer stores every estimate read from it, and no newest "
        "read of a request is left unreplayed or refused.",
        (
            "control.bls_atus_request",
            "silver_bls_atus.fact_figure",
            "silver_bls_atus.quarantine",
        ),
    ),
    _rule(
        "DQ-ATUS-004",
        "WARN",
        "conformance",
        "Every registered series is published, under the title BLS gave it when "
        "it was chosen; another title means BLS redefined the series.",
        ("gold_bls_atus.series_definition", "gold_bls_atus.measure_export"),
    ),
    # -- Employer health premiums (health-insurance-premiums) ---------------
    _rule(
        "DQ-MEPS-001",
        "BLOCK",
        "uniqueness",
        "An employer premium figure has one row per measure, place, survey year "
        "and captured file; a replaced file is a second row beside the first.",
        (
            "silver_ahrq_meps_ic.fact_figure",
            "silver_ahrq_meps_ic.figure_place",
            "gold_ahrq_meps_ic.observation_revision",
            "gold_ahrq_meps_ic.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_ahrq_meps_ic.fact_figure",
                ("metric_key", "geo_id", "survey_year", "capture_id"),
            ),
            EnforcedGrain(
                "silver_ahrq_meps_ic.figure_place",
                ("capture_id", "geo_id"),
            ),
        ),
    ),
    _rule(
        "DQ-MEPS-002",
        "BLOCK",
        "conformance",
        "A figure AHRQ withholds, or of a state it does not show separately, is "
        "missing with its reason and has no number, never a zero.",
        (
            "silver_ahrq_meps_ic.fact_figure",
            "gold_ahrq_meps_ic.measure_definition",
            "gold_ahrq_meps_ic.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_ahrq_meps_ic.fact_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="ahrq_meps_ic_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_ahrq_meps_ic.fact_figure",
                ("value_status", "value", "missing_reason"),
                kind="check",
                constraint_name="ahrq_meps_ic_fact_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-MEPS-003",
        "QUARANTINE",
        "reconciliation",
        "Each published file stores every figure read from it, and no newest "
        "read of a file is left unreplayed or refused.",
        (
            "control.ahrq_meps_ic_file",
            "silver_ahrq_meps_ic.fact_figure",
            "silver_ahrq_meps_ic.quarantine",
        ),
    ),
    _rule(
        "DQ-MEPS-004",
        "WARN",
        "reconciliation",
        "The share of premiums AHRQ says employees pay agrees with the employee "
        "contribution and the premium it states, to the rounding of the three.",
        ("gold_ahrq_meps_ic.observation_latest",),
    ),
    # -- Household debt (household-debt) -------------------------------------
    _rule(
        "DQ-HHDC-001",
        "BLOCK",
        "uniqueness",
        "A household debt figure has one row per measure, place, quarter and "
        "captured file; a newer report or a replaced state workbook is a second "
        "row beside the first.",
        (
            "silver_nyfed_hhdc.fact_figure",
            "silver_nyfed_hhdc.figure_place",
            "gold_nyfed_hhdc.observation_revision",
            "gold_nyfed_hhdc.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nyfed_hhdc.fact_figure",
                ("metric_key", "geo_id", "period_year", "period_quarter", "capture_id"),
            ),
            EnforcedGrain(
                "silver_nyfed_hhdc.figure_place",
                ("capture_id", "geo_id"),
            ),
        ),
    ),
    _rule(
        "DQ-HHDC-002",
        "BLOCK",
        "conformance",
        "A figure the New York Fed leaves blank is missing with its reason and "
        "has no number, never a zero.",
        (
            "silver_nyfed_hhdc.fact_figure",
            "gold_nyfed_hhdc.measure_definition",
            "gold_nyfed_hhdc.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nyfed_hhdc.fact_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="nyfed_hhdc_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_nyfed_hhdc.fact_figure",
                ("value_status", "value", "missing_reason"),
                kind="check",
                constraint_name="nyfed_hhdc_fact_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-HHDC-003",
        "QUARANTINE",
        "reconciliation",
        "Each published workbook stores every figure read from it, and no newest "
        "read of a workbook is left unreplayed or refused.",
        (
            "control.nyfed_hhdc_file",
            "silver_nyfed_hhdc.fact_figure",
            "silver_nyfed_hhdc.quarantine",
        ),
    ),
    _rule(
        "DQ-HHDC-004",
        "WARN",
        "reconciliation",
        "In the quarterly report, the total debt balance the New York Fed states "
        "equals its six loan types to the rounding of the parts, and the shares "
        "of debt in each delinquency stage add up to 100 percent.",
        ("gold_nyfed_hhdc.observation_latest",),
    ),
    # -- Suicide, homicide and firearm injury deaths (CDC) -------------------
    _rule(
        "DQ-INJURY-001",
        "BLOCK",
        "uniqueness",
        "An injury death figure has one row per measure, place, period and read "
        "that stored it; a figure CDC changed is a second row beside the first.",
        (
            "silver_cdc_injury_deaths.fact_figure",
            "silver_cdc_injury_deaths.figure_place",
            "gold_cdc_injury_deaths.observation_revision",
            "gold_cdc_injury_deaths.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc_injury_deaths.fact_figure",
                (
                    "metric_key",
                    "geo_id",
                    "period_type",
                    "period_start",
                    "period_end",
                    "run_id",
                ),
            ),
            EnforcedGrain(
                "silver_cdc_injury_deaths.figure_place",
                ("run_id", "geo_id"),
            ),
        ),
    ),
    _rule(
        "DQ-INJURY-002",
        "BLOCK",
        "conformance",
        "A count CDC withholds (1-9) or states only as a range, and a rate CDC "
        "modeled or calls unstable, is missing with its reason and has no "
        "number, never a zero or the model's figure.",
        (
            "silver_cdc_injury_deaths.fact_figure",
            "gold_cdc_injury_deaths.measure_definition",
            "gold_cdc_injury_deaths.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc_injury_deaths.fact_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="cdc_injury_deaths_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_cdc_injury_deaths.fact_figure",
                ("value_status", "value", "missing_reason"),
                kind="check",
                constraint_name="cdc_injury_deaths_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_cdc_injury_deaths.fact_figure",
                ("missing_reason", "value", "value_source"),
                kind="check",
                constraint_name="cdc_injury_deaths_fact_modeled_not_carried",
            ),
        ),
    ),
    _rule(
        "DQ-INJURY-003",
        "QUARANTINE",
        "reconciliation",
        "The newest read of each dataset is published or unchanged, and a "
        "published read stored exactly the figures it says it stored.",
        (
            "control.cdc_injury_deaths_snapshot",
            "control.cdc_injury_deaths_page",
            "silver_cdc_injury_deaths.fact_figure",
            "silver_cdc_injury_deaths.quarantine",
        ),
    ),
    _rule(
        "DQ-INJURY-004",
        "WARN",
        "completeness",
        "Every county, state and the nation the newest published read names is "
        "in the shared geography; an unplaced one is counted and not served.",
        (
            "silver_cdc_injury_deaths.figure_place",
            "control.cdc_injury_deaths_snapshot",
        ),
    ),
    _rule(
        "DQ-INJURY-005",
        "WARN",
        "plausibility",
        "Where CDC states all of them, firearm suicides are no more than "
        "suicides, firearm homicides no more than homicides, and the two together "
        "no more than firearm deaths, for the same place and period.",
        ("gold_cdc_injury_deaths.observation_latest",),
    ),
    # -- DOL Women's Bureau childcare prices (county-childcare-prices) -------
    _rule(
        "DQ-NDCP-001",
        "BLOCK",
        "uniqueness",
        "NDCP prices are unique per (measure, county, study year, capture): a "
        "price a later workbook restates is a second row beside the first.",
        (
            "silver_dol_childcare.fact_price",
            "gold_dol_childcare.observation_revision",
            "gold_dol_childcare.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_dol_childcare.fact_price",
                ("metric_key", "geo_id", "study_year", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-NDCP-002",
        "BLOCK",
        "conformance",
        "A childcare price is a positive weekly dollar amount or a blank cell "
        "kept as missing with no number; a missing price is never zero.",
        (
            "silver_dol_childcare.fact_price",
            "silver_dol_childcare.price_revision",
            "gold_dol_childcare.measure_definition",
            "gold_dol_childcare.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid row "
            "without a value, a missing row with one, and any value that is not "
            "positive."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_dol_childcare.fact_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="dol_childcare_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_dol_childcare.fact_price",
                ("value_status", "value"),
                kind="check",
                constraint_name="dol_childcare_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_dol_childcare.price_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="dol_childcare_revision_valid_value_present",
            ),
            EnforcedGrain(
                "silver_dol_childcare.price_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="dol_childcare_revision_missing_value_absent",
            ),
        ),
    ),
    # -- BEA regional economic accounts --------------------------------------
    _rule(
        "DQ-BEA-001",
        "BLOCK",
        "uniqueness",
        "BEA observations are unique per (table, line, geography, year, "
        "capture): a new release is a second row beside the one it revised.",
        (
            "silver_bea.fact_observation",
            "gold_bea.observation_revision",
            "gold_bea.observation_latest",
            "gold_bea.disposable_income_real",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it, and "
            "`disposable_income_real` keeps one row per geography and year by "
            "its DISTINCT ON over the newest release."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bea.fact_observation",
                ("table_code", "line_code", "geo_id", "year", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-BEA-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed table accounts for every in-scope captured row, and no "
        "captured table is left unreplayed; a capture a stopped run left "
        "unreplayed passes only once a later published or unchanged run of "
        "its table has superseded it.",
        (
            "control.bea_table_capture",
            "silver_bea.observation_revision",
            "silver_bea.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-BEA-003",
        "BLOCK",
        "conformance",
        "A withheld (D), unavailable (NA), not meaningful (NM) or below "
        "threshold (L) cell keeps that status and carries no number; only a "
        "valid figure is a number.",
        (
            "silver_bea.fact_observation",
            "silver_bea.observation_revision",
            "gold_bea.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid row "
            "without a value and any other status with one."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bea.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="bea_fact_code_value_absent",
            ),
            EnforcedGrain(
                "silver_bea.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="bea_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_bea.observation_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="bea_revision_code_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-BEA-004",
        "WARN",
        "temporal_integrity",
        "Each published line's years are continuous for every geography: no "
        "year between its first and newest published year is missing.",
        ("silver_bea.fact_observation",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: year continuity is declared; the parser loads every "
            "year column the file carries, but no executor checks the published "
            "years for gaps."
        ),
    ),
    # -- BLS QCEW --------------------------------------------------------------
    _rule(
        "DQ-QCEW-001",
        "BLOCK",
        "uniqueness",
        "QCEW observations are unique per (measure, industry, ownership, "
        "geography, period start, capture): a revised file is a second row "
        "beside the one it revised, never an overwrite.",
        (
            "silver_bls_qcew.fact_observation",
            "gold_bls_qcew.observation_revision",
            "gold_bls_qcew.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary "
            "key. The gold relations are views over that fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bls_qcew.fact_observation",
                (
                    "measure_id",
                    "industry_code",
                    "own_code",
                    "geo_id",
                    "period_start",
                    "capture_id",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-QCEW-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed slice accounts for every in-scope captured row: its "
        "revisions equal the in-scope rows less the quarantined ones, times "
        "the values a row carries, and no captured slice is left unreplayed.",
        (
            "control.bls_qcew_slice",
            "silver_bls_qcew.observation_revision",
            "silver_bls_qcew.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-QCEW-003",
        "BLOCK",
        "conformance",
        "A cell the provider did not disclose is withheld and carries no "
        "number, with the provider's text kept; only a valid value is a "
        "number.",
        (
            "silver_bls_qcew.fact_observation",
            "silver_bls_qcew.observation_revision",
            "gold_bls_qcew.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints on the revision "
            "and the fact refuse a valid row without a value and any other "
            "status with one."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_bls_qcew.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="qcew_fact_withheld_value_absent",
            ),
            EnforcedGrain(
                "silver_bls_qcew.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="qcew_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_bls_qcew.observation_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="qcew_revision_withheld_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-QCEW-004",
        "WARN",
        "temporal_integrity",
        "Each registered industry's published quarters are continuous: no "
        "quarter between a slice's first and newest published quarter is "
        "missing.",
        ("control.bls_qcew_slice",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: period continuity is declared; an ordinary run "
            "asks for a window of recent quarters and records each as "
            "published or empty, but no executor checks the published set "
            "for gaps."
        ),
    ),
    # -- Census Building Permits Survey -------------------------------------
    _rule(
        "DQ-BPS-001",
        "BLOCK",
        "uniqueness",
        "Building Permits observations are unique per (measure, structure "
        "type, frequency, geography, period start, capture): a revised file is "
        "a second row beside the one it revised.",
        (
            "silver_census_bps.fact_observation",
            "gold_census_bps.observation_revision",
            "gold_census_bps.observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_bps.fact_observation",
                (
                    "measure_id",
                    "structure_type",
                    "frequency",
                    "geo_id",
                    "period_start",
                    "capture_id",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-BPS-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed file accounts for every in-scope captured row, and no "
        "captured file is left unreplayed.",
        (
            "control.census_bps_slice",
            "silver_census_bps.observation_revision",
            "silver_census_bps.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-BPS-003",
        "BLOCK",
        "conformance",
        "A place that reported no month is not_reported and carries no "
        "number; only a valid figure is a number, and the reported figure is "
        "kept beside the Bureau's estimate.",
        (
            "silver_census_bps.fact_observation",
            "silver_census_bps.observation_revision",
            "gold_census_bps.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid row "
            "without a value and any other status with one."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_bps.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="bps_fact_unreported_value_absent",
            ),
            EnforcedGrain(
                "silver_census_bps.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="bps_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_census_bps.observation_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="bps_revision_unreported_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-BPS-004",
        "WARN",
        "temporal_integrity",
        "Each registered file family's published months are continuous: no "
        "month between the first and newest published month is missing.",
        ("control.census_bps_slice",),
        automation="unimplemented",
        automation_note=(
            "Unimplemented: period continuity is declared; an ordinary run asks "
            "for a window of recent months and records each as published or "
            "empty, but no executor checks the published set for gaps."
        ),
    ),
    # -- Census SAIPE and SAHIE ---------------------------------------------
    _rule(
        "DQ-SAE-001",
        "BLOCK",
        "uniqueness",
        "SAIPE/SAHIE estimates are unique per (dataset, measure, estimate "
        "year, geography, capture): a revised publication is a second row "
        "beside the one it revised, never an overwrite.",
        (
            "silver_census_sae.fact_estimate",
            "gold_census_sae.estimate_revision",
            "gold_census_sae.estimate_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary "
            "key, so a duplicate is refused at write time. The two gold "
            "relations are views over that fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("dataset_id", "measure_id", "estimate_year", "geo_id", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-SAE-002",
        "BLOCK",
        "conformance",
        "A valid estimate carries a number and a missing one carries none, "
        "and a published 90 percent interval is ordered; a non-numeric "
        "estimate is never coerced to zero.",
        ("silver_census_sae.fact_estimate", "silver_census_sae.observation_revision"),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints on both the "
            "revision and the fact refuse a status that disagrees with its "
            "value and a lower bound above its upper bound."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("value_status", "value"),
                kind="check",
                constraint_name="fact_estimate_valid_value_present",
            ),
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("value_status", "value"),
                kind="check",
                constraint_name="fact_estimate_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("confidence_lower", "confidence_upper"),
                kind="check",
                constraint_name="fact_estimate_bounds_ordered",
            ),
            EnforcedGrain(
                "silver_census_sae.observation_revision",
                ("confidence_lower", "confidence_upper"),
                kind="check",
                constraint_name="observation_revision_bounds_ordered",
            ),
        ),
    ),
    _rule(
        "DQ-SAE-003",
        "BLOCK",
        "referential_integrity",
        "Every estimate names a registered measure and the capture it was "
        "parsed from, so the measure export describes every published estimate.",
        (
            "silver_census_sae.fact_estimate",
            "silver_census_sae.dim_measure",
            "gold_census_sae.measure_export",
            "raw_capture.response_capture",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: foreign keys from the fact to the measure "
            "dimension and to the raw capture."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("dataset_id", "measure_id"),
                kind="foreign_key",
                constraint_name="fact_estimate_dataset_id_measure_id_fkey",
                references="silver_census_sae.dim_measure",
                referenced_columns=("dataset_id", "measure_id"),
            ),
            EnforcedGrain(
                "silver_census_sae.fact_estimate",
                ("capture_id",),
                kind="foreign_key",
                constraint_name="fact_estimate_capture_id_fkey",
                references="raw_capture.response_capture",
                referenced_columns=("capture_id",),
            ),
        ),
    ),
    _rule(
        "DQ-SAE-004",
        "QUARANTINE",
        "reconciliation",
        "Each replayed slice accounts for every captured row: estimates plus "
        "quarantined rows equal the captured rows times the registered "
        "measures, and a slice whose payload is refused is held back from "
        "publication.",
        (
            "control.census_sae_slice",
            "silver_census_sae.observation_revision",
            "silver_census_sae.observation_quarantine",
            "silver_census_sae.fact_estimate",
        ),
        automation="unimplemented",
        automation_note=(
            "Unimplemented as a sweep: `replay_run` raises "
            "`SaeReconciliationError` and commits nothing when a run does not "
            "reconcile, so a mismatch cannot reach gold, but no executor "
            "re-measures retained runs afterwards."
        ),
    ),
    # -- CMS long-term care facilities ----------------------------------------
    _rule(
        "DQ-CMSLTC-001",
        "BLOCK",
        "uniqueness",
        "A CMS file holds one row per report: a CMS-671 facility once per "
        "quarter, a cost report once per year's file; a second read is a "
        "second run beside the first, never an overwrite. Each facility has "
        "one current county placement.",
        (
            "silver_cms_ltc.facility_report",
            "silver_cms_ltc.facility_count",
            "silver_cms_ltc.area_total",
            "gold_cms_ltc.area_revision",
            "gold_cms_ltc.area_latest",
            "gold_cms_ltc.facility_latest",
            "gold_cms_ltc.facility_history",
            "silver_cms_ltc.facility_place",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parser sets a repeated report key aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain("silver_cms_ltc.facility_report", ("run_id", "report_key")),
            EnforcedGrain(
                "silver_cms_ltc.facility_count", ("run_id", "report_key", "measure_id")
            ),
            EnforcedGrain(
                "silver_cms_ltc.area_total", ("run_id", "measure_id", "geo_id")
            ),
            EnforcedGrain("silver_cms_ltc.facility_place", ("ccn",)),
        ),
    ),
    _rule(
        "DQ-CMSLTC-002",
        "BLOCK",
        "conformance",
        "A valid CMS figure carries a whole number and a blank one carries "
        "none: a blank is never stored as zero.",
        (
            "silver_cms_ltc.facility_count",
            "gold_cms_ltc.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cms_ltc.facility_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="cms_ltc_count_valid_value_present",
            ),
            EnforcedGrain(
                "silver_cms_ltc.facility_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="cms_ltc_count_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-CMSLTC-003",
        "WARN",
        "completeness",
        "Facilities in the newest published CMS-671 quarter that no cost "
        "report places on a county (no cost report, or a county name that "
        "matches no county or two) are counted; each offender says which. "
        "CMS-671 lists Medicaid-only nursing facilities, which file no Medicare "
        "cost report, so a steady count is expected. They are in their "
        "state's and the nation's sums and in no county's.",
        (
            "silver_cms_ltc.facility_report",
            "control.cms_ltc_file",
        ),
    ),
    # -- NCES IPEDS colleges ---------------------------------------------------
    _rule(
        "DQ-IPEDS-001",
        "BLOCK",
        "uniqueness",
        "An IPEDS file holds one row per institution (EF A: per institution "
        "and level); a second read is a second run beside the first, never an "
        "overwrite.",
        (
            "silver_nces_ipeds.institution",
            "silver_nces_ipeds.institution_value",
            "silver_nces_ipeds.area_total",
            "gold_nces_ipeds.area_revision",
            "gold_nces_ipeds.area_latest",
            "gold_nces_ipeds.institution_year",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parser sets a repeated institution aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain("silver_nces_ipeds.institution", ("run_id", "unitid")),
            EnforcedGrain(
                "silver_nces_ipeds.institution_value",
                ("run_id", "unitid", "measure_id"),
            ),
            EnforcedGrain(
                "silver_nces_ipeds.area_total", ("run_id", "measure_id", "geo_id")
            ),
        ),
    ),
    _rule(
        "DQ-IPEDS-002",
        "BLOCK",
        "conformance",
        "A valid IPEDS figure carries a whole number; a not-applicable or "
        "not-reported one carries none: neither is stored as zero.",
        (
            "silver_nces_ipeds.institution_value",
            "gold_nces_ipeds.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nces_ipeds.institution_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="nces_ipeds_value_valid_value_present",
            ),
            EnforcedGrain(
                "silver_nces_ipeds.institution_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="nces_ipeds_value_other_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-IPEDS-003",
        "WARN",
        "referential_integrity",
        "Institutions in the newest published directory whose published point "
        "lies outside the county their published county code names are "
        "counted. They stay on the county IPEDS names; the point is reported, "
        "never used to move them.",
        (
            "silver_nces_ipeds.institution",
            "silver_ref.dim_geo_geometry_version",
        ),
    ),
    # -- HHS hospital capacity ------------------------------------------------
    _rule(
        "DQ-HHS-001",
        "BLOCK",
        "uniqueness",
        "An HHS snapshot holds one row per hospital, week and figure, and one "
        "area sum per figure, area and week; a second read is a second "
        "snapshot beside the first, never an overwrite.",
        (
            "silver_hhs_hospital_capacity.facility",
            "silver_hhs_hospital_capacity.facility_week_value",
            "silver_hhs_hospital_capacity.area_week",
            "gold_hhs_hospital_capacity.area_revision",
            "gold_hhs_hospital_capacity.area_latest",
            "gold_hhs_hospital_capacity.facility_latest",
            "gold_hhs_hospital_capacity.facility_week",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parser sets a repeated hospital week aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_hhs_hospital_capacity.facility", ("snapshot_id", "hospital_pk")
            ),
            EnforcedGrain(
                "silver_hhs_hospital_capacity.facility_week_value",
                ("snapshot_id", "hospital_pk", "collection_week", "measure_id"),
            ),
            EnforcedGrain(
                "silver_hhs_hospital_capacity.area_week",
                ("snapshot_id", "measure_id", "geo_id", "collection_week"),
            ),
        ),
    ),
    _rule(
        "DQ-HHS-002",
        "BLOCK",
        "conformance",
        "A valid HHS figure carries a value; a suppressed (-999999) or omitted "
        "one carries none: neither is stored as zero.",
        (
            "silver_hhs_hospital_capacity.facility_week_value",
            "gold_hhs_hospital_capacity.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_hhs_hospital_capacity.facility_week_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="hhs_value_valid_value_present",
            ),
            EnforcedGrain(
                "silver_hhs_hospital_capacity.facility_week_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="hhs_value_other_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-HHS-003",
        "WARN",
        "completeness",
        "Hospitals of the newest published snapshot that HHS's published "
        "county FIPS code places on no county (no code, or a code the shared "
        "geography does not hold for the hospital's state) are counted. They "
        "are in their state's and the nation's sums and in no county's.",
        (
            "silver_hhs_hospital_capacity.facility",
            "control.hhs_hospital_capacity_snapshot",
        ),
    ),
    # -- CDC COVID-19 case surveillance counts --------------------------------
    _rule(
        "DQ-COVID-001",
        "BLOCK",
        "uniqueness",
        "A CDC case surveillance snapshot holds one row per returned group and "
        "one count per measure, age group, area and month; a second read is a "
        "second snapshot beside the first, never an overwrite.",
        (
            "control.cdc_covid_cases_slice",
            "silver_cdc_covid_cases.slice_group",
            "silver_cdc_covid_cases.area_month",
            "gold_cdc_covid_cases.area_revision",
            "gold_cdc_covid_cases.area_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key."
        ),
        enforced_grains=(
            EnforcedGrain(
                "control.cdc_covid_cases_slice", ("snapshot_id", "slice_index")
            ),
            EnforcedGrain(
                "silver_cdc_covid_cases.slice_group",
                ("snapshot_id", "slice_index", "source_row_index"),
            ),
            EnforcedGrain(
                "silver_cdc_covid_cases.area_month",
                ("snapshot_id", "measure_id", "age_key", "geo_id", "case_month"),
            ),
        ),
    ),
    _rule(
        "DQ-COVID-002",
        "BLOCK",
        "conformance",
        "A hospitalised, died or not-known count never exceeds the case "
        "records of its area, month and age group.",
        (
            "silver_cdc_covid_cases.area_month",
            "silver_cdc_covid_cases.dim_measure",
            "gold_cdc_covid_cases.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: a named CHECK constraint refuses a count "
            "above the case records."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc_covid_cases.area_month",
                ("value", "case_record_count"),
                kind="check",
                constraint_name="cdc_covid_area_within_records",
            ),
        ),
    ),
    _rule(
        "DQ-COVID-003",
        "WARN",
        "completeness",
        "Records of the newest published CDC case surveillance snapshot that "
        "were set aside (a group whose county code, age group or count could "
        "not be read) are counted. They are in no served count.",
        (
            "silver_cdc_covid_cases.quarantine",
            "control.cdc_covid_cases_snapshot",
        ),
    ),
    # -- CDC FluView ILINet --------------------------------------------------
    _rule(
        "DQ-ILINET-001",
        "BLOCK",
        "uniqueness",
        "An ILINet figure has one row per region, MMWR week, measure and the "
        "release that first carried or changed it; an unchanged figure is "
        "never written again.",
        (
            "control.cdc_ilinet_download",
            "silver_cdc_ilinet.region",
            "silver_cdc_ilinet.week_value",
            "gold_cdc_ilinet.area_revision",
            "gold_cdc_ilinet.area_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parser sets a repeated region week aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc_ilinet.week_value",
                (
                    "region_type",
                    "region",
                    "mmwr_year",
                    "mmwr_week",
                    "measure_id",
                    "release_id",
                ),
            ),
            EnforcedGrain("silver_cdc_ilinet.region", ("region_type", "region")),
        ),
    ),
    _rule(
        "DQ-ILINET-002",
        "BLOCK",
        "conformance",
        "A valid ILINet figure carries a value; one CDC marks X (not "
        "published) or leaves empty carries none: neither is stored as zero.",
        (
            "silver_cdc_ilinet.week_value",
            "silver_cdc_ilinet.dim_measure",
            "gold_cdc_ilinet.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_cdc_ilinet.week_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="cdc_ilinet_value_valid_value_present",
            ),
            EnforcedGrain(
                "silver_cdc_ilinet.week_value",
                ("value_status", "value"),
                kind="check",
                constraint_name="cdc_ilinet_value_other_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-ILINET-003",
        "WARN",
        "completeness",
        "Rows of the newest published ILINet release that were set aside (a "
        "row whose week, region type or a figure could not be read) are "
        "counted. They are in no served figure.",
        (
            "silver_cdc_ilinet.quarantine",
            "control.cdc_ilinet_release",
        ),
    ),
    # -- Vehicle registrations (WisDOT Report 28, FHWA MV-1) ----------------
    _rule(
        "DQ-VEH-001",
        "BLOCK",
        "uniqueness",
        "A Report 28 figure has one row per year, table part, county, printed "
        "line, vehicle type and the release that first carried or changed it, "
        "and an MV-1 figure one per year, area, vehicle class, ownership and "
        "release; an unchanged figure is never written again.",
        (
            "control.vehicle_registrations_document",
            "silver_vehicle_registrations.wisdot_count",
            "silver_vehicle_registrations.fhwa_mv1_figure",
            "gold_vehicle_registrations.wisdot_registration_latest",
            "gold_vehicle_registrations.fhwa_mv1_latest",
            "gold_vehicle_registrations.registration_revision",
            "gold_vehicle_registrations.registration_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parsers set a repeated line aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_vehicle_registrations.wisdot_count",
                (
                    "data_year",
                    "table_part",
                    "county_code",
                    "line_key",
                    "vehicle_type",
                    "release_id",
                ),
            ),
            EnforcedGrain(
                "silver_vehicle_registrations.fhwa_mv1_figure",
                ("data_year", "area_name", "vehicle_class", "ownership", "release_id"),
            ),
        ),
    ),
    _rule(
        "DQ-VEH-002",
        "BLOCK",
        "conformance",
        "A valid registration figure carries a value; a blank Report 28 cell "
        "or an MV-1 cell FHWA left empty or dashed carries none: neither is "
        "stored as zero.",
        (
            "silver_vehicle_registrations.wisdot_count",
            "silver_vehicle_registrations.fhwa_mv1_figure",
            "silver_vehicle_registrations.dim_measure",
            "gold_vehicle_registrations.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_vehicle_registrations.wisdot_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="vehicle_registrations_wisdot_valid_value_present",
            ),
            EnforcedGrain(
                "silver_vehicle_registrations.wisdot_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="vehicle_registrations_wisdot_other_value_absent",
            ),
            EnforcedGrain(
                "silver_vehicle_registrations.fhwa_mv1_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="vehicle_registrations_mv1_valid_value_present",
            ),
            EnforcedGrain(
                "silver_vehicle_registrations.fhwa_mv1_figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="vehicle_registrations_mv1_other_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-VEH-003",
        "WARN",
        "completeness",
        "Lines and files of the newest published vehicle registrations "
        "release that were set aside (a Report 28 line whose counts do not add "
        "to its printed Sum, a file not in the registered layout) are counted. "
        "They are in no published figure.",
        (
            "silver_vehicle_registrations.quarantine",
            "control.vehicle_registrations_release",
        ),
    ),
    # -- Religious congregations and membership (ARDA, ASARB) ---------------
    _rule(
        "DQ-RELIGION-001",
        "BLOCK",
        "uniqueness",
        "A religion census figure has one row per study, area, religious "
        "group, measure and the release that first carried or changed it; an "
        "unchanged figure is never written again.",
        (
            "control.religion_census_file",
            "silver_religion_census.study_group",
            "silver_religion_census.area",
            "silver_religion_census.figure",
            "gold_religion_census.observation_revision",
            "gold_religion_census.observation_latest",
            "gold_religion_census.study_coverage",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is each table's primary key; "
            "the parser sets a file with a repeated figure aside before insert."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_religion_census.figure",
                (
                    "study_key",
                    "geo_level",
                    "source_area",
                    "group_key",
                    "measure_id",
                    "release_id",
                ),
            ),
            EnforcedGrain(
                "silver_religion_census.study_group",
                ("study_key", "group_key"),
            ),
            EnforcedGrain(
                "silver_religion_census.area",
                ("study_key", "geo_level", "source_area"),
            ),
        ),
    ),
    _rule(
        "DQ-RELIGION-002",
        "BLOCK",
        "conformance",
        "A valid religion census figure carries a value; a cell the study "
        "left empty carries none and is never stored as zero.",
        (
            "silver_religion_census.figure",
            "silver_religion_census.dim_measure",
            "gold_religion_census.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_religion_census.figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="religion_census_figure_valid_value_present",
            ),
            EnforcedGrain(
                "silver_religion_census.figure",
                ("value_status", "value"),
                kind="check",
                constraint_name="religion_census_figure_other_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-RELIGION-003",
        "WARN",
        "completeness",
        "Rows and files of the newest published religion census release that "
        "were set aside (a variable not in the registry, a repeated figure, a "
        "codebook that disagrees with its data file) are counted. They are in "
        "no published figure.",
        (
            "silver_religion_census.quarantine",
            "control.religion_census_release",
        ),
    ),
    # -- 2020 Census redistricting data (group quarters) ---------------------
    _rule(
        "DQ-DECENNIAL-001",
        "BLOCK",
        "uniqueness",
        "2020 Census counts are unique per (dataset, variable, geography, "
        "capture): a second read is a second row beside the first, never an "
        "overwrite.",
        (
            "silver_census_decennial.fact_count",
            "gold_census_decennial.count_revision",
            "gold_census_decennial.count_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary "
            "key; the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_decennial.fact_count",
                ("dataset_id", "variable_id", "geo_id", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-DECENNIAL-002",
        "BLOCK",
        "conformance",
        "A valid count carries a number and a missing one carries none: a "
        "null or non-numeric count is never coerced to zero.",
        (
            "silver_census_decennial.fact_count",
            "silver_census_decennial.observation_revision",
            "gold_census_decennial.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints on the revision "
            "and the fact refuse a status that disagrees with its value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_decennial.fact_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="decennial_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_census_decennial.fact_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="decennial_fact_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-DECENNIAL-003",
        "WARN",
        "reconciliation",
        "For every area, a count's published parts add to it: the group "
        "quarters types to the institutional and noninstitutional totals, "
        "those to all group quarters, and occupied plus vacant to housing "
        "units. A mismatch is reported and the counts stay as published.",
        (
            "silver_census_decennial.fact_count",
            "silver_census_decennial.dim_variable",
            "control.census_decennial_slice",
        ),
    ),
    _rule(
        "DQ-DECENNIAL-004",
        "WARN",
        "reconciliation",
        "A county's tracts add to the county's own published count, for "
        "every variable. A mismatch is reported and the counts stay as "
        "published.",
        (
            "silver_census_decennial.fact_count",
            "control.census_decennial_slice",
        ),
    ),
    # -- IRS SOI county migration -------------------------------------------
    _rule(
        "DQ-IRS-001",
        "BLOCK",
        "uniqueness",
        "SOI migration rows are unique per (direction, pair of filing years, "
        "subject county, counterpart, capture): a revised file is a second "
        "row beside the one it revised.",
        (
            "silver_irs_migration.fact_flow",
            "gold_irs_migration.flow_revision",
            "gold_irs_migration.flow_latest",
            "gold_irs_migration.total_observation_revision",
            "gold_irs_migration.total_observation_latest",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_irs_migration.fact_flow",
                (
                    "direction",
                    "year_pair",
                    "subject_geo_id",
                    "counterpart_code",
                    "capture_id",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-IRS-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed file accounts for every captured row as a flow, a "
        "refusal or a quarantined row, and no captured file is left "
        "unreplayed.",
        (
            "control.irs_migration_file",
            "silver_irs_migration.flow_revision",
            "silver_irs_migration.flow_quarantine",
            "silver_irs_migration.fact_flow",
        ),
    ),
    _rule(
        "DQ-IRS-003",
        "BLOCK",
        "conformance",
        "A county-to-county flow resolves at both ends; an SOI category names "
        "no county; a deleted category is withheld with no value and only a "
        "valid row carries numbers.",
        (
            "silver_irs_migration.fact_flow",
            "silver_irs_migration.flow_revision",
            "gold_irs_migration.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a county "
            "flow without both resolved keys, a category with one, and a value "
            "that disagrees with its status."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_irs_migration.fact_flow",
                ("category", "origin_geo_sk", "destination_geo_sk"),
                kind="check",
                constraint_name="irs_flow_endpoints_resolved",
            ),
            EnforcedGrain(
                "silver_irs_migration.fact_flow",
                ("category", "origin_geo_id", "destination_geo_id"),
                kind="check",
                constraint_name="irs_flow_category_names_no_county",
            ),
            EnforcedGrain(
                "silver_irs_migration.fact_flow",
                ("value_status", "returns"),
                kind="check",
                constraint_name="irs_flow_withheld_value_absent",
            ),
            EnforcedGrain(
                "silver_irs_migration.fact_flow",
                ("value_status", "returns"),
                kind="check",
                constraint_name="irs_flow_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-IRS-004",
        "WARN",
        "reconciliation",
        "In the newest published file, a county's flows, Other flows and "
        "foreign categories sum to the file's own total migration exactly "
        "when none is withheld, and never exceed it when one is.",
        ("silver_irs_migration.flow_revision", "control.irs_migration_file"),
    ),
    # -- IRS SOI county and state income ------------------------------------
    _rule(
        "DQ-SOI-001",
        "BLOCK",
        "uniqueness",
        "SOI income values are unique per (file, metric, tax year, place, "
        "capture): a revised file is a second row beside the one it revised.",
        (
            "silver_irs_soi.fact_observation",
            "gold_irs_soi.observation_revision",
            "gold_irs_soi.observation_latest",
            "gold_irs_soi.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_irs_soi.fact_observation",
                ("file_kind", "metric_key", "tax_year", "geo_id", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-SOI-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed SOI file accounts for every captured row as values or "
        "a quarantined row, and no captured file is left unreplayed.",
        (
            "control.irs_soi_file",
            "silver_irs_soi.observation_revision",
            "silver_irs_soi.observation_quarantine",
            "silver_irs_soi.fact_observation",
        ),
    ),
    _rule(
        "DQ-SOI-003",
        "WARN",
        "reconciliation",
        "In the newest published county totals file, a state's counties sum "
        "to the file's own state total within 1 percent, in returns and in "
        "adjusted gross income.",
        ("silver_irs_soi.fact_observation", "control.irs_soi_file"),
    ),
    _rule(
        "DQ-SOI-004",
        "WARN",
        "reconciliation",
        "A place's returns in the AGI bands of the newest published band file "
        "sum to its all-returns count within 1 percent, so the band shares sum "
        "to 100.",
        ("silver_irs_soi.fact_observation", "control.irs_soi_file"),
    ),
    _rule(
        "DQ-BEA-005",
        "BLOCK",
        "conformance",
        "A regional price parity is relative to the nation: the United States "
        "all-items parity is 100 in every published year of every parity table.",
        ("silver_bea.fact_observation",),
        automation="automated",
        automation_note=(
            "`quality.sources.bea_price_parity_reference` reads the newest published release of line 1 (all items) for `us:1` in SARPP, MARPP and PARPP and fails any year whose value is not exactly 100 -- a parity table whose national row is not 100 is not relative to the nation, and every area's level in it would be misread (grocery-and-gasoline-prices)."
        ),
    ),
    _rule(
        "DQ-BEA-006",
        "WARN",
        "reconciliation",
        "Transfer receipts and personal current taxes add up within one "
        "release: government, nonprofit and business receipts make the total "
        "(line 1000), the seven program groups make government receipts (line "
        "2000), and federal, state, local and property taxes make personal "
        "current taxes (SAINC50 line 60), each within 0.5 percent.",
        ("silver_bea.fact_observation",),
        automation="automated",
        automation_note=(
            "`quality.sources.bea_component_sums` reads the newest published "
            "release of each CAINC35, SAINC35 and SAINC50 geography-year and "
            "warns where every part is a valid figure and the parts differ from "
            "their total by more than 0.5 percent (or three thousand dollars, "
            "BEA's rounding). Refundable tax credits (line 5000) overlap the "
            "programs and are never added to them (taxes-and-public-money, T-1)."
        ),
    ),
    _rule(
        "DQ-BEA-007",
        "WARN",
        "reconciliation",
        "A county's transfer receipts by program (CAINC35 line 1000) agree with "
        "the transfer line of its personal income (CAINC4 line 47) in the same "
        "release, within 0.5 percent.",
        ("silver_bea.fact_observation",),
        automation="automated",
        automation_note=(
            "`quality.sources.bea_transfer_total_agreement` pairs each CAINC35 "
            "line 1000 figure with the CAINC4 line 47 figure for the same "
            "geography, year and release date, and warns past 0.5 percent. BEA "
            "publishes the program detail later than the totals, so a release of "
            "one with no release of the other is not compared, and the result is "
            "`not_applicable` when no release date is shared."
        ),
    ),
    # -- Census County Business Patterns ------------------------------------
    _rule(
        "DQ-CBP-001",
        "BLOCK",
        "uniqueness",
        "County Business Patterns observations are unique per (measure, "
        "sector, geography, year, capture): a corrected file is a second row "
        "beside the one it corrected.",
        (
            "silver_census_cbp.fact_observation",
            "gold_census_cbp.observation_revision",
            "gold_census_cbp.observation_latest",
            "gold_census_cbp.measure_definition",
            "gold_census_cbp.sector_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact table's primary key; "
            "the gold relations are views over it and over the registered "
            "measure and sector lists."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_cbp.fact_observation",
                ("measure", "naics_key", "geo_id", "year", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-CBP-002",
        "QUARANTINE",
        "reconciliation",
        "Each replayed file accounts for every in-scope captured row, and no "
        "captured file is left unreplayed.",
        (
            "control.census_cbp_file",
            "silver_census_cbp.observation_revision",
            "silver_census_cbp.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-CBP-003",
        "BLOCK",
        "conformance",
        "A withheld (D) or suppressed (S) cell keeps that status and carries "
        "no number although the file writes 0; only a valid cell is a number, "
        "and a noise flag is G, H or J.",
        (
            "silver_census_cbp.fact_observation",
            "silver_census_cbp.observation_revision",
            "gold_census_cbp.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid row "
            "without a value and a withheld or suppressed one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_cbp.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="cbp_fact_suppressed_value_absent",
            ),
            EnforcedGrain(
                "silver_census_cbp.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="cbp_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_census_cbp.observation_revision",
                ("value_status", "value"),
                kind="check",
                constraint_name="cbp_revision_suppressed_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-CBP-004",
        "WARN",
        "reconciliation",
        "In the newest published file, a geography's sector establishment "
        "counts never sum past its own total: establishments carry no noise, "
        "and an unpublished sector can only make the sum smaller.",
        ("gold_census_cbp.observation_latest",),
    ),
    # -- Census LEHD LODES ---------------------------------------------------
    _rule(
        "DQ-LODES-001",
        "BLOCK",
        "uniqueness",
        "LODES county sums are unique per (run, file family, column, county) "
        "and flows per (run, part, home county, work county): a new vintage "
        "is a second run beside the one it revised.",
        (
            "silver_census_lodes.fact_area",
            "silver_census_lodes.fact_flow",
            "gold_census_lodes.observation_revision",
            "gold_census_lodes.observation_latest",
            "gold_census_lodes.measure_definition",
            "gold_census_lodes.coverage_gap",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the two fact tables' primary "
            "keys and the coverage gaps' (one row per run and measure); the "
            "gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_lodes.fact_area",
                ("run_id", "family", "column_code", "geo_id"),
            ),
            EnforcedGrain(
                "silver_census_lodes.fact_flow",
                ("run_id", "part", "home_geo_id", "work_geo_id"),
            ),
            EnforcedGrain(
                "gold_census_lodes.coverage_gap",
                ("run_id", "metric_key"),
            ),
        ),
    ),
    _rule(
        "DQ-LODES-002",
        "QUARANTINE",
        "reconciliation",
        "No captured state-year is left unreplayed, and every captured file "
        "with readable rows reached its county sums.",
        (
            "control.census_lodes_slice",
            "control.census_lodes_file",
            "silver_census_lodes.quarantine",
        ),
    ),
    _rule(
        "DQ-LODES-003",
        "BLOCK",
        "conformance",
        "A column the Bureau publishes as zero because it publishes none for "
        "the year or job type is not_available with no number; only an "
        "available column is a number.",
        (
            "silver_census_lodes.fact_area",
            "gold_census_lodes.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid sum "
            "without a value and an unavailable one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_lodes.fact_area",
                ("value_status", "value"),
                kind="check",
                constraint_name="lodes_area_unavailable_value_absent",
            ),
            EnforcedGrain(
                "silver_census_lodes.fact_area",
                ("value_status", "value"),
                kind="check",
                constraint_name="lodes_area_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-LODES-004",
        "WARN",
        "reconciliation",
        "For every published state-year, the origin-destination jobs worked "
        "in each county (main and aux) equal the workplace file's total for "
        "that county.",
        ("silver_census_lodes.fact_flow", "silver_census_lodes.fact_area"),
    ),
    _rule(
        "DQ-LODES-005",
        "QUARANTINE",
        "reconciliation",
        "Every published state-year whose residence or workplace file had "
        "readable rows serves its county and state sums: a publish that "
        "computed no served row fails rather than leaving the year blank.",
        (
            "control.census_lodes_slice",
            "gold_census_lodes.observation_fact",
        ),
    ),
    _rule(
        "DQ-LODES-006",
        "WARN",
        "completeness",
        "A year the site serves has every registered state published: a "
        "history load that stopped part way shows as the states it is missing.",
        ("control.census_lodes_slice",),
    ),
    _rule(
        "DQ-LODES-007",
        "WARN",
        "plausibility",
        "A state's served LODES jobs do not move by more than a quarter "
        "between consecutive published years; a larger step is a coverage "
        "break in the files to explain, not an economy. State-years whose jobs "
        "LEHD had not yet covered (a jobs row in gold_census_lodes.coverage_gap) "
        "are not served and not compared.",
        ("gold_census_lodes.observation_fact", "gold_census_lodes.coverage_gap"),
    ),
    # -- EPA air quality (AirData annual monitor files) ------------------------
    _rule(
        "DQ-AQS-001",
        "BLOCK",
        "uniqueness",
        "A monitor-year row is unique per (read, monitor, sample duration, "
        "standard, event type): a repeat is quarantined, and a regenerated "
        "file is a second read beside the first.",
        (
            "silver_epa_aqs.monitor_fact",
            "gold_epa_aqs.monitor_observation",
            "gold_epa_aqs.observation_revision",
            "gold_epa_aqs.observation_latest",
            "gold_epa_aqs.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the monitor fact's primary "
            "key; the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_epa_aqs.monitor_fact",
                (
                    "run_id",
                    "monitor_id",
                    "sample_duration",
                    "pollutant_standard",
                    "event_type",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-AQS-002",
        "QUARANTINE",
        "reconciliation",
        "No captured file is left unreplayed, and every replayed file with "
        "in-scope rows reached its monitor facts.",
        (
            "control.epa_aqs_file",
            "silver_epa_aqs.quarantine",
        ),
    ),
    _rule(
        "DQ-AQS-003",
        "BLOCK",
        "conformance",
        "An empty monitor statistic carries no number, and a valid one always "
        "does: no gap becomes a zero.",
        (
            "silver_epa_aqs.monitor_fact",
            "gold_epa_aqs.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "statistic without a value and a missing one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_epa_aqs.monitor_fact",
                ("value_status", "value"),
                kind="check",
                constraint_name="epa_aqs_monitor_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_epa_aqs.monitor_fact",
                ("value_status", "value"),
                kind="check",
                constraint_name="epa_aqs_monitor_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-AQS-004",
        "WARN",
        "referential_integrity",
        "In every published file, no statistic is negative and every monitor's "
        "county resolved to the shared geography.",
        ("silver_epa_aqs.monitor_fact", "control.epa_aqs_file"),
    ),
    # -- NOAA U.S. Climate Normals 1991-2020 -----------------------------------
    _rule(
        "DQ-NOAA-001",
        "BLOCK",
        "uniqueness",
        "A station is unique per read, and a normal is unique per (read, "
        "station, variable): a repeated station file is quarantined.",
        (
            "silver_noaa_normals.station",
            "silver_noaa_normals.station_normal",
            "silver_noaa_normals.station_monthly_normal",
            "gold_noaa_normals.station_observation",
            "gold_noaa_normals.station_monthly_observation",
            "gold_noaa_normals.observation_revision",
            "gold_noaa_normals.observation_latest",
            "gold_noaa_normals.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the station and normal "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain("silver_noaa_normals.station", ("run_id", "station_id")),
            EnforcedGrain(
                "silver_noaa_normals.station_normal",
                ("run_id", "station_id", "variable"),
            ),
            EnforcedGrain(
                "silver_noaa_normals.station_monthly_normal",
                ("run_id", "station_id", "variable", "month"),
            ),
        ),
    ),
    _rule(
        "DQ-NOAA-002",
        "QUARANTINE",
        "reconciliation",
        "No captured archive is left unreplayed, and every replayed archive "
        "reached its stations.",
        (
            "control.noaa_normals_file",
            "silver_noaa_normals.quarantine",
        ),
    ),
    _rule(
        "DQ-NOAA-003",
        "BLOCK",
        "conformance",
        "A withheld normal (M, V, Y) carries no number, and a valid one always "
        "does: no withheld value becomes a zero.",
        (
            "silver_noaa_normals.station_normal",
            "silver_noaa_normals.station_monthly_normal",
            "gold_noaa_normals.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "normal without a value and a withheld one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_noaa_normals.station_normal",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_normals_valid_value_present",
            ),
            EnforcedGrain(
                "silver_noaa_normals.station_normal",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_normals_withheld_value_absent",
            ),
            EnforcedGrain(
                "silver_noaa_normals.station_monthly_normal",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_normals_monthly_valid_value_present",
            ),
            EnforcedGrain(
                "silver_noaa_normals.station_monthly_normal",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_normals_monthly_withheld_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-NOAA-004",
        "WARN",
        "referential_integrity",
        "In every published archive, no precipitation, snowfall or degree-day "
        "normal is negative, no station sits on a county boundary, and every station "
        "NCEI codes to the United States (GHCN country US) falls inside a "
        "county of the recorded boundary vintage or is placed on the nearest "
        "county within 1,000 metres of it.",
        (
            "silver_noaa_normals.station",
            "silver_noaa_normals.station_normal",
            "silver_noaa_normals.station_monthly_normal",
            "control.noaa_normals_file",
        ),
    ),
    # -- NOAA nClimDiv county monthly series -----------------------------------
    _rule(
        "DQ-CLIMDIV-001",
        "BLOCK",
        "uniqueness",
        "A county month is unique per (NCEI state code, county, measure, "
        "year, month): a repeated line is quarantined, and a replaced value "
        "is kept once per run in the revision table.",
        (
            "silver_noaa_climdiv.county_month",
            "silver_noaa_climdiv.county_month_revision",
            "gold_noaa_climdiv.observation_revision",
            "gold_noaa_climdiv.observation_latest",
            "gold_noaa_climdiv.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the current and revision "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_noaa_climdiv.county_month",
                ("ncei_state_code", "county_fips", "measure", "year", "month"),
            ),
            EnforcedGrain(
                "silver_noaa_climdiv.county_month_revision",
                (
                    "ncei_state_code",
                    "county_fips",
                    "measure",
                    "year",
                    "month",
                    "run_id",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-CLIMDIV-002",
        "QUARANTINE",
        "reconciliation",
        "No captured file is left unreplayed, and no stored county month "
        "names a run whose file for that element was not published.",
        (
            "control.noaa_climdiv_file",
            "silver_noaa_climdiv.quarantine",
            "silver_noaa_climdiv.county_month",
        ),
    ),
    _rule(
        "DQ-CLIMDIV-003",
        "BLOCK",
        "conformance",
        "A month NCEI has not published (its missing marker) carries no "
        "number, and a valid one always does: no marker becomes a value.",
        (
            "silver_noaa_climdiv.county_month",
            "gold_noaa_climdiv.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "month without a value and a missing one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_noaa_climdiv.county_month",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_climdiv_valid_value_present",
            ),
            EnforcedGrain(
                "silver_noaa_climdiv.county_month",
                ("value_status", "value"),
                kind="check",
                constraint_name="noaa_climdiv_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-CLIMDIV-004",
        "WARN",
        "referential_integrity",
        "No precipitation or degree-day month the newest published file "
        "wrote is negative, and no temperature lies outside -50 to 140 "
        "degrees F.",
        (
            "silver_noaa_climdiv.county_month",
            "control.noaa_climdiv_file",
        ),
    ),
    # -- Monthly Treasury Statement, Table 9 ------------------------------------
    _rule(
        "DQ-TREASURY-001",
        "BLOCK",
        "uniqueness",
        "A statement line is unique per (record date, line code): a repeated "
        "line in a read is quarantined, and a replaced row is kept once per "
        "run in the revision table.",
        (
            "silver_treasury_mts.statement_line",
            "silver_treasury_mts.statement_line_revision",
            "gold_treasury_mts.statement_line_revision",
            "gold_treasury_mts.observation_revision",
            "gold_treasury_mts.observation_latest",
            "gold_treasury_mts.line_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the current and revision "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_treasury_mts.statement_line",
                ("record_date", "line_code"),
            ),
            EnforcedGrain(
                "silver_treasury_mts.statement_line_revision",
                ("record_date", "line_code", "run_id"),
            ),
        ),
    ),
    _rule(
        "DQ-TREASURY-002",
        "QUARANTINE",
        "reconciliation",
        "No captured page is left unreplayed, and no stored statement line "
        "names a page that was not published.",
        (
            "control.treasury_mts_page",
            "silver_treasury_mts.quarantine",
            "silver_treasury_mts.statement_line",
        ),
    ),
    _rule(
        "DQ-TREASURY-003",
        "BLOCK",
        "conformance",
        "A line Treasury prints as null carries no number, and a valid one "
        "always carries its fiscal-year-to-date amount: no null becomes zero.",
        (
            "silver_treasury_mts.statement_line",
            "gold_treasury_mts.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "line without an amount and a missing one with an amount."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_treasury_mts.statement_line",
                ("value_status", "current_fytd_amount"),
                kind="check",
                constraint_name="treasury_mts_valid_value_present",
            ),
            EnforcedGrain(
                "silver_treasury_mts.statement_line",
                ("value_status", "current_fytd_amount"),
                kind="check",
                constraint_name="treasury_mts_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-TREASURY-004",
        "WARN",
        "reconciliation",
        "For every published statement month, the budget-function outlay "
        "lines (140 to 330) add to total outlays (line 340) within one "
        "dollar, in the fiscal-year-to-date column.",
        (
            "silver_treasury_mts.statement_line",
            "gold_treasury_mts.outlays_by_function",
        ),
    ),
    # -- USAspending federal award obligations -----------------------------------
    _rule(
        "DQ-USASPENDING-001",
        "BLOCK",
        "uniqueness",
        "A place's obligations are unique per (fiscal year, layer, cut, key, "
        "shape code): a repeated shape in an answer is quarantined, and a "
        "replaced or withdrawn row is kept once per run in the revision table.",
        (
            "silver_usaspending.geography_amount",
            "silver_usaspending.geography_amount_revision",
            "silver_usaspending.agency_year",
            "gold_usaspending.geography_amount_served",
            "gold_usaspending.observation_revision",
            "gold_usaspending.observation_latest",
            "gold_usaspending.measure_definition",
            "gold_usaspending.awards_by_award_type",
            "gold_usaspending.awards_by_agency",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the current and revision "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_usaspending.geography_amount",
                ("fiscal_year", "geo_layer", "cut_kind", "cut_key", "shape_code"),
            ),
            EnforcedGrain(
                "silver_usaspending.geography_amount_revision",
                (
                    "fiscal_year",
                    "geo_layer",
                    "cut_kind",
                    "cut_key",
                    "shape_code",
                    "run_id",
                ),
            ),
        ),
    ),
    _rule(
        "DQ-USASPENDING-002",
        "QUARANTINE",
        "reconciliation",
        "No captured request is left unreplayed, and no stored row names a "
        "request that was not published.",
        (
            "control.usaspending_request",
            "silver_usaspending.quarantine",
            "silver_usaspending.geography_amount",
        ),
    ),
    _rule(
        "DQ-USASPENDING-003",
        "BLOCK",
        "conformance",
        "An amount USAspending wrote as null carries no number, and a valid "
        "one always does: no null becomes zero.",
        (
            "silver_usaspending.geography_amount",
            "gold_usaspending.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "row without an amount and a missing one with an amount."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_usaspending.geography_amount",
                ("value_status", "amount"),
                kind="check",
                constraint_name="usaspending_valid_value_present",
            ),
            EnforcedGrain(
                "silver_usaspending.geography_amount",
                ("value_status", "amount"),
                kind="check",
                constraint_name="usaspending_missing_value_absent",
            ),
        ),
    ),
    _rule(
        "DQ-USASPENDING-004",
        "WARN",
        "reconciliation",
        "For every published state-layer fiscal year, the award type groups "
        "add to the all-awards total within 0.1% of it (USAspending leaves a "
        "few awards outside every group).",
        (
            "silver_usaspending.geography_amount",
            "gold_usaspending.awards_by_award_type",
        ),
    ),
    # -- NOAA Storm Events Database ---------------------------------------------
    _rule(
        "DQ-STORM-001",
        "BLOCK",
        "uniqueness",
        "An event is unique per NCEI event id, a placement per (event, "
        "county), a count per (measure, place, year) and a zone-county row "
        "per (zone file, state, zone, county): a repeated event id is "
        "quarantined, and a replaced or withdrawn event is kept once per run "
        "in the revision table.",
        (
            "silver_noaa_storm_events.event",
            "silver_noaa_storm_events.event_revision",
            "silver_noaa_storm_events.event_place",
            "silver_noaa_storm_events.place_year",
            "silver_noaa_storm_events.state_year",
            "silver_noaa_storm_events.zone_county",
            "gold_noaa_storm_events.observation_revision",
            "gold_noaa_storm_events.observation_latest",
            "gold_noaa_storm_events.event_detail",
            "gold_noaa_storm_events.measure_definition",
            "gold_noaa_storm_events.year_release",
            "gold_noaa_storm_events.state_coverage",
            "gold_noaa_storm_events.place_kind",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the silver primary keys; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain("silver_noaa_storm_events.event", ("event_id",)),
            EnforcedGrain(
                "silver_noaa_storm_events.event_revision",
                ("event_id", "run_id", "superseded_by_run_id"),
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.event_place", ("event_id", "geo_id")
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.place_year", ("metric_key", "geo_id", "year")
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.state_year", ("state_fips", "year")
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.zone_county",
                ("zone_file", "state", "zone", "county_fips5"),
            ),
        ),
    ),
    _rule(
        "DQ-STORM-002",
        "QUARANTINE",
        "reconciliation",
        "No captured file is left unreplayed, and the current events of "
        "each year plus its quarantined rows equal the rows of the year's "
        "newest published file.",
        (
            "control.noaa_storm_events_file",
            "silver_noaa_storm_events.quarantine",
            "silver_noaa_storm_events.event",
        ),
    ),
    _rule(
        "DQ-STORM-003",
        "BLOCK",
        "conformance",
        "A damage figure has a number exactly when NCEI published one that "
        "reads (a blank is not reported, never zero), and an event is "
        "'zone_matched' exactly when it names the zone-county file it was "
        "placed with.",
        (
            "silver_noaa_storm_events.event",
            "gold_noaa_storm_events.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints tie each damage "
            "status to its number and the zone placement to its file."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_noaa_storm_events.event",
                ("damage_property_status", "damage_property_usd"),
                kind="check",
                constraint_name="noaa_storm_events_damage_property_reported",
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.event",
                ("damage_crops_status", "damage_crops_usd"),
                kind="check",
                constraint_name="noaa_storm_events_damage_crops_reported",
            ),
            EnforcedGrain(
                "silver_noaa_storm_events.event",
                ("placement_status", "zone_file"),
                kind="check",
                constraint_name="noaa_storm_events_zone_file_when_matched",
            ),
        ),
    ),
    _rule(
        "DQ-STORM-004",
        "WARN",
        "referential_integrity",
        "No current event before 1996 has an event type its recording era "
        "does not hold (1950-1954 tornado; 1955-1995 tornado, thunderstorm "
        "wind and hail).",
        (
            "silver_noaa_storm_events.event",
            "gold_noaa_storm_events.recording_era",
        ),
    ),
    # -- FCC Broadband Data Collection (fixed availability) --------------------
    _rule(
        "DQ-FCC-001",
        "BLOCK",
        "uniqueness",
        "A summary row is unique per (read, geography, technology): a repeat "
        "is quarantined, and a new FCC revision is a second read.",
        (
            "silver_fcc_bdc.availability_row",
            "gold_fcc_bdc.availability_observation",
            "gold_fcc_bdc.observation_revision",
            "gold_fcc_bdc.observation_latest",
            "gold_fcc_bdc.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the availability row's "
            "primary key; the gold relations are views over it."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fcc_bdc.availability_row", ("run_id", "geo_id", "technology")
            ),
        ),
    ),
    _rule(
        "DQ-FCC-002",
        "QUARANTINE",
        "reconciliation",
        "No captured vintage is left unreplayed, and every replayed vintage "
        "reached its rows.",
        (
            "control.fcc_bdc_read",
            "control.fcc_bdc_file",
            "silver_fcc_bdc.quarantine",
        ),
    ),
    _rule(
        "DQ-FCC-003",
        "BLOCK",
        "conformance",
        "Every share lies in 0..1, a valid row carries all six shares, and a "
        "geography with no units carries none: no undefined share becomes a "
        "zero.",
        (
            "silver_fcc_bdc.availability_row",
            "gold_fcc_bdc.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a share "
            "outside 0..1, a valid row missing a share, and a share on a "
            "geography with no units."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fcc_bdc.availability_row",
                ("speed_02_02", "speed_1000_100"),
                kind="check",
                constraint_name="fcc_bdc_row_shares_in_range",
            ),
            EnforcedGrain(
                "silver_fcc_bdc.availability_row",
                ("value_status", "speed_02_02"),
                kind="check",
                constraint_name="fcc_bdc_row_valid_shares_present",
            ),
            EnforcedGrain(
                "silver_fcc_bdc.availability_row",
                ("missing_reason", "total_units"),
                kind="check",
                constraint_name="fcc_bdc_row_no_units_no_shares",
            ),
        ),
    ),
    _rule(
        "DQ-FCC-004",
        "WARN",
        "plausibility",
        "In every published vintage, each row's shares do not rise with speed "
        "(0.2/0.2 at least 10/1, down to 1000/100), and every state and county "
        "row resolved to the shared geography.",
        ("silver_fcc_bdc.availability_row", "control.fcc_bdc_read"),
    ),
    # -- FEMA National Risk Index and disaster declarations --------------------
    _rule(
        "DQ-FEMA-001",
        "BLOCK",
        "uniqueness",
        "An NRI fact is unique per (read, county, field) and a declaration "
        "revision per (id, hash): a repeated county is quarantined, and a new "
        "hash for a declaration is a second revision beside the first.",
        (
            "silver_fema_nri.nri_fact",
            "silver_fema_nri.declaration_revision",
            "gold_fema_nri.nri_observation",
            "gold_fema_nri.declaration_count",
            "gold_fema_nri.declaration_count_by_incident",
            "gold_fema_nri.observation_revision",
            "gold_fema_nri.observation_latest",
            "gold_fema_nri.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the two silver tables' "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain("silver_fema_nri.nri_fact", ("run_id", "geo_id", "field")),
            EnforcedGrain(
                "silver_fema_nri.declaration_revision",
                ("declaration_id", "revision_hash"),
            ),
        ),
    ),
    _rule(
        "DQ-FEMA-002",
        "QUARANTINE",
        "reconciliation",
        "No captured read is left unreplayed, and every replayed NRI read with "
        "readable records reached its facts.",
        (
            "control.fema_nri_run",
            "control.fema_nri_page",
            "silver_fema_nri.quarantine",
        ),
    ),
    _rule(
        "DQ-FEMA-003",
        "BLOCK",
        "conformance",
        "An NRI field whose rating says it is not a measurement, or whose cell "
        "is empty, carries no number; a valid field always does.",
        (
            "silver_fema_nri.nri_fact",
            "gold_fema_nri.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "field without a value and a non-measure one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fema_nri.nri_fact",
                ("value_status", "value"),
                kind="check",
                constraint_name="fema_nri_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_fema_nri.nri_fact",
                ("value_status", "value"),
                kind="check",
                constraint_name="fema_nri_fact_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-FEMA-004",
        "WARN",
        "referential_integrity",
        "In every published read, no expected annual loss or frequency is "
        "negative, and every NRI county and every county-designated "
        "declaration resolved to the shared geography.",
        (
            "silver_fema_nri.nri_fact",
            "silver_fema_nri.declaration_revision",
            "control.fema_nri_run",
        ),
    ),
    # -- Elections: seat terms, governors and MEDSL results --------------------
    _rule(
        "DQ-ELEC-001",
        "BLOCK",
        "uniqueness",
        "A seat-term span is unique per (read, term key) and a result row per "
        "(read, result key): a repeated span or a repeated candidate line in one "
        "contest, area and mode is quarantined.",
        (
            "silver_elections.seat_term",
            "silver_elections.candidate_result",
            "gold_elections.seat_term",
            "gold_elections.candidate_tally",
            "gold_elections.candidate_total",
            "gold_elections.contest_tally",
            "gold_elections.contest_result_store",
            "gold_elections.contest_result",
            "silver_elections.district_county_share",
            "gold_elections.district_plan_definition",
            "gold_elections.house_plan_year",
            "gold_elections.district_county_share",
            "gold_elections.county_house_district",
            "gold_elections.precinct_county_check",
            "gold_elections.observation_revision",
            "gold_elections.observation_latest",
            "gold_elections.office_definition",
            "gold_elections.party_definition",
            "gold_elections.current_read",
            "gold_elections.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the two silver tables' "
            "primary keys; the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain("silver_elections.seat_term", ("run_id", "term_key")),
            EnforcedGrain(
                "silver_elections.candidate_result", ("run_id", "result_key")
            ),
        ),
    ),
    _rule(
        "DQ-ELEC-002",
        "QUARANTINE",
        "reconciliation",
        "No captured elections read is left unreplayed, and every replayed read "
        "with readable records reached its terms or results.",
        (
            "control.elections_run",
            "control.elections_file",
            "silver_elections.quarantine",
        ),
    ),
    _rule(
        "DQ-ELEC-003",
        "BLOCK",
        "temporal_integrity",
        "No two current seat-term spans hold one seat (a state's governorship, "
        "Senate class or House district) on the same day.",
        ("gold_elections.seat_term",),
    ),
    _rule(
        "DQ-ELEC-004",
        "WARN",
        "reconciliation",
        "Each state's county presidential and U.S. Senate totals sum to within "
        "0.5 percent of its state total for the same contest, and every county "
        "and state row of the current results reads resolved to the shared "
        "geography.",
        (
            "gold_elections.contest_result",
            "gold_elections.measure_export",
            "gold_elections.metric_publisher",
        ),
    ),
    _rule(
        "DQ-ELEC-005",
        "BLOCK",
        "reconciliation",
        "Every lean-group county row is its change minus the nation's, in the "
        "band its window-start margin names (no tie in any band), and every lean "
        "group of all counties counts exactly the county rows of its window, "
        "measure and band (ADR-0014).",
        (
            "gold_elections.lean_place_change",
            "gold_elections.lean_group_change",
            "gold_elections.lean_refresh",
            "gold_elections.lean_measure_definition",
            "gold_elections.lean_band_definition",
            "gold_elections.lean_peer_definition",
        ),
    ),
    _rule(
        "DQ-ELEC-006",
        "BLOCK",
        "reconciliation",
        "Every governor tenure's fiscal change is the state's change minus the "
        "nation's over the same window, a value only where both ends are "
        "published, no two tenures of one state overlap, and each tenure's tax "
        "mix adds to 100 within half a point (ADR-0014 fiscal section).",
        (
            "gold_elections.governor_term_fiscal",
            "gold_elections.governor_term_tax_mix",
            "gold_elections.governor_tenure",
            "gold_elections.governor_fiscal_measure_definition",
            "gold_elections.governor_fiscal_series",
        ),
    ),
    _rule(
        "DQ-ELEC-007",
        "WARN",
        "reconciliation",
        "Where Algara & Amlani's county presidential returns overlap MEDSL's "
        "(2000 to 2020), each county's two-party margin agrees within half a "
        "point; only MEDSL's years are served, so the overlap vouches for the "
        "1992 and 1996 counties.",
        ("silver_elections.candidate_result", "gold_elections.contest_result"),
    ),
    _rule(
        "DQ-ELEC-008",
        "WARN",
        "completeness",
        "Every House district result from 2006 has county pieces in the Census "
        "plan registered for its year, and every county piece has its "
        "district's result; a gap is reported, never filled in.",
        (
            "silver_elections.district_county_share",
            "gold_elections.district_county_share",
            "gold_elections.county_house_district",
        ),
    ),
    _rule(
        "DQ-ELEC-009",
        "WARN",
        "reconciliation",
        "County Senate rows summed from MEDSL's precinct file are served as "
        "published; each state whose county sums miss the statewide count by "
        "more than 1% is named with both counts, never filled in.",
        (
            "gold_elections.precinct_county_check",
            "gold_elections.contest_result",
        ),
    ),
    # -- Census state and local government finance -------------------------
    _rule(
        "DQ-GOVFIN-001",
        "BLOCK",
        "uniqueness",
        "A government finance figure is unique per (dataset, measure, government "
        "level, fiscal year, quarter, place, capture), and a unit-file record per "
        "(capture, row): a revised publication is a second row, never an overwrite.",
        (
            "silver_census_govfin.fact_observation",
            "silver_census_govfin.unit_amount",
            "silver_census_govfin.unit_government",
            "silver_census_govfin.state_type_total",
            "silver_census_govfin.api_revision",
            "silver_census_govfin.dim_measure",
            "silver_census_govfin.measure_item",
            "gold_census_govfin.observation_revision",
            "gold_census_govfin.observation_latest",
            "gold_census_govfin.county_area_government",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the tables' primary keys; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_govfin.fact_observation",
                (
                    "dataset_id",
                    "measure_id",
                    "government_level",
                    "fiscal_year",
                    "quarter",
                    "geo_id",
                    "capture_id",
                ),
            ),
            EnforcedGrain(
                "silver_census_govfin.unit_amount", ("capture_id", "source_row_index")
            ),
        ),
    ),
    _rule(
        "DQ-GOVFIN-002",
        "BLOCK",
        "conformance",
        "A valid figure carries a number and a missing one carries none; only "
        "Census of Governments figures are warehouse roll-ups, and each roll-up "
        "states which records it sums.",
        (
            "silver_census_govfin.fact_observation",
            "silver_census_govfin.unit_amount",
            "gold_census_govfin.tax_mix",
            "gold_census_govfin.spending_mix",
            "gold_census_govfin.tax_burden",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a status "
            "that disagrees with its value and a roll-up outside the unit files."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_census_govfin.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="govfin_fact_valid_value_present",
            ),
            EnforcedGrain(
                "silver_census_govfin.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="govfin_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_census_govfin.fact_observation",
                ("derivation", "dataset_id"),
                kind="check",
                constraint_name="govfin_fact_rollup_is_unit_file",
            ),
            EnforcedGrain(
                "silver_census_govfin.unit_amount",
                ("value_status", "amount"),
                kind="check",
                constraint_name="unit_amount_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-GOVFIN-003",
        "QUARANTINE",
        "reconciliation",
        "No captured government finance slice is left unreplayed, and every "
        "replayed run with readable records reached the fact.",
        (
            "control.census_govfin_slice",
            "silver_census_govfin.quarantine",
            "silver_census_govfin.fact_observation",
        ),
    ),
    _rule(
        "DQ-GOVFIN-004",
        "WARN",
        "reconciliation",
        "Each published unit file's state government records and local "
        "government records sum, item by item, to within 1 percent of Census's "
        "own state and local totals for that state.",
        (
            "silver_census_govfin.unit_amount",
            "silver_census_govfin.state_type_total",
            "gold_census_govfin.measure_export",
            "gold_census_govfin.metric_publisher",
        ),
    ),
    # -- FHFA annual House Price Index ----------------------------------------
    _rule(
        "DQ-HPI-001",
        "BLOCK",
        "uniqueness",
        "An FHFA observation is unique per (measure, county, year, capture): "
        "a repeated county-year row is quarantined, and a new vintage is a "
        "second capture beside the one it revised.",
        (
            "silver_fhfa_hpi.observation_revision",
            "silver_fhfa_hpi.fact_observation",
            "gold_fhfa_hpi.observation_revision",
            "gold_fhfa_hpi.observation_latest",
            "gold_fhfa_hpi.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact's primary key, the "
            "parser quarantines a repeated county-year, and the gold relations "
            "are views over the fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fhfa_hpi.fact_observation",
                ("measure", "geo_id", "year", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-HPI-002",
        "QUARANTINE",
        "reconciliation",
        "No captured workbook is left unreplayed, and every replayed workbook "
        "with readable rows reached its conformed facts.",
        (
            "control.fhfa_hpi_file",
            "silver_fhfa_hpi.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-HPI-003",
        "BLOCK",
        "conformance",
        "A missing or not-applicable index cell carries no number, and a valid "
        "one always does: an empty workbook cell is never a zero.",
        (
            "silver_fhfa_hpi.fact_observation",
            "gold_fhfa_hpi.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "observation without a value and a missing one with a value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_fhfa_hpi.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="fhfa_hpi_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_fhfa_hpi.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="fhfa_hpi_fact_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-HPI-004",
        "WARN",
        "plausibility",
        "In every published workbook, no index value is zero or negative, the "
        "2000-based index is 100 in 2000 wherever it is published, and every "
        "county code resolved to the shared geography.",
        ("silver_fhfa_hpi.fact_observation", "control.fhfa_hpi_file"),
    ),
    # -- HUD Fair Market Rents and income limits ------------------------------
    _rule(
        "DQ-HUD-001",
        "BLOCK",
        "uniqueness",
        "A HUD observation is unique per (measure, county or town, fiscal year, "
        "capture): a repeated fips is quarantined, and a revised edition is a "
        "second capture beside the original.",
        (
            "silver_hud_fmr_il.observation_revision",
            "silver_hud_fmr_il.fact_observation",
            "gold_hud_fmr_il.observation_revision",
            "gold_hud_fmr_il.observation_latest",
            "gold_hud_fmr_il.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact's primary key, the "
            "parser quarantines a repeated fips, and the gold relations are views "
            "over the fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_hud_fmr_il.fact_observation",
                ("measure", "geo_id", "fiscal_year", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-HUD-002",
        "QUARANTINE",
        "reconciliation",
        "No captured edition is left unreplayed, and every replayed edition "
        "with readable rows reached its conformed facts.",
        (
            "control.hud_fmr_il_file",
            "silver_hud_fmr_il.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-HUD-003",
        "BLOCK",
        "conformance",
        "A missing cell carries no number and a valid one always does, and a "
        "New England town row is never conformed as its county.",
        (
            "silver_hud_fmr_il.fact_observation",
            "gold_hud_fmr_il.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid cell "
            "without a value, a missing one with a value, and a town that is not "
            "held as unsupported."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_hud_fmr_il.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="hud_fmr_il_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_hud_fmr_il.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="hud_fmr_il_fact_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-HUD-004",
        "WARN",
        "plausibility",
        "In every published edition, Fair Market Rents do not fall as bedrooms "
        "are added, the four-person 30% limit does not exceed the 50% limit or "
        "the 50% the 80%, and every whole-county row resolved to the shared "
        "geography.",
        ("silver_hud_fmr_il.fact_observation", "control.hud_fmr_il_file"),
    ),
    # -- NCES Common Core of Data (public schools) -----------------------------
    _rule(
        "DQ-NCES-001",
        "BLOCK",
        "uniqueness",
        "A school is unique per read in a geocode or directory file, and a "
        "school count is unique per (read, school, measure): a repeat is "
        "quarantined.",
        (
            "silver_nces_ccd.school_location",
            "silver_nces_ccd.school_directory",
            "silver_nces_ccd.school_count",
            "gold_nces_ccd.school_placement",
            "gold_nces_ccd.school_observation",
            "gold_nces_ccd.observation_revision",
            "gold_nces_ccd.observation_latest",
            "gold_nces_ccd.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grains are the silver primary keys; "
            "the gold relations are views over them."
        ),
        enforced_grains=(
            EnforcedGrain("silver_nces_ccd.school_location", ("run_id", "ncessch")),
            EnforcedGrain("silver_nces_ccd.school_directory", ("run_id", "ncessch")),
            EnforcedGrain(
                "silver_nces_ccd.school_count", ("run_id", "ncessch", "measure")
            ),
        ),
    ),
    _rule(
        "DQ-NCES-002",
        "QUARANTINE",
        "reconciliation",
        "No captured file is left unreplayed, and every replayed file with "
        "kept rows reached silver.",
        (
            "control.nces_ccd_file",
            "silver_nces_ccd.quarantine",
        ),
    ),
    _rule(
        "DQ-NCES-003",
        "BLOCK",
        "conformance",
        "A school count NCES did not report carries no number, a Reported one "
        "always does, and none is negative: no gap becomes a zero.",
        (
            "silver_nces_ccd.school_count",
            "gold_nces_ccd.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid "
            "count without a value, a withheld one with a value, and a "
            "negative value."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_nces_ccd.school_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="nces_ccd_count_valid_value_present",
            ),
            EnforcedGrain(
                "silver_nces_ccd.school_count",
                ("value_status", "value"),
                kind="check",
                constraint_name="nces_ccd_count_withheld_value_absent",
            ),
            EnforcedGrain(
                "silver_nces_ccd.school_count",
                ("value",),
                kind="check",
                constraint_name="nces_ccd_count_not_negative",
            ),
        ),
    ),
    _rule(
        "DQ-NCES-004",
        "WARN",
        "referential_integrity",
        "In every published school year, every school with a published value "
        "is placed by that year's geocode file in a county the shared "
        "geography holds, and no school's free or reduced-price lunch count "
        "exceeds its membership.",
        (
            "gold_nces_ccd.school_observation",
            "silver_nces_ccd.school_location",
            "control.nces_ccd_file",
        ),
    ),
    # -- USDA ERS county codes and atlases -------------------------------------
    _rule(
        "DQ-ERS-001",
        "BLOCK",
        "uniqueness",
        "A USDA ERS observation is unique per (attribute, county, capture): a "
        "repeated county and attribute is quarantined, and a replaced file is a "
        "second capture beside the one it replaced.",
        (
            "silver_usda_ers.observation_revision",
            "silver_usda_ers.fact_observation",
            "gold_usda_ers.observation_revision",
            "gold_usda_ers.observation_latest",
            "gold_usda_ers.measure_definition",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: the grain is the fact's primary key, the "
            "parser quarantines a repeated county and attribute, and the gold "
            "relations are views over the fact."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_usda_ers.fact_observation",
                ("attribute", "geo_id", "capture_id"),
            ),
        ),
    ),
    _rule(
        "DQ-ERS-002",
        "QUARANTINE",
        "reconciliation",
        "No captured file is left unreplayed, and every replayed file with "
        "in-scope rows reached its conformed facts.",
        (
            "control.usda_ers_file",
            "silver_usda_ers.observation_quarantine",
        ),
    ),
    _rule(
        "DQ-ERS-003",
        "BLOCK",
        "conformance",
        "An Atlas sentinel or an unset Typology flag carries its reason and no "
        "number, and a valid cell always carries one: no sentinel becomes a zero.",
        (
            "silver_usda_ers.fact_observation",
            "gold_usda_ers.measure_export",
        ),
        automation="enforced",
        automation_note=(
            "Enforced, not measured: named CHECK constraints refuse a valid cell "
            "without a value and a missing or unset one with a value; the parser "
            "quarantines a code or flag outside its domain."
        ),
        enforced_grains=(
            EnforcedGrain(
                "silver_usda_ers.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="usda_ers_fact_missing_value_absent",
            ),
            EnforcedGrain(
                "silver_usda_ers.fact_observation",
                ("value_status", "value"),
                kind="check",
                constraint_name="usda_ers_fact_valid_value_present",
            ),
        ),
    ),
    _rule(
        "DQ-ERS-004",
        "WARN",
        "referential_integrity",
        "In every published file, each county row resolved to the shared "
        "geography, and each RUCC code carries ERS's label.",
        ("silver_usda_ers.fact_observation", "control.usda_ers_file"),
    ),
)


def objects_by_name(
    objects: Iterable[WarehouseObject] = ALL_OBJECTS,
) -> dict[str, WarehouseObject]:
    """Index objects by name, rejecting duplicates."""
    catalog: dict[str, WarehouseObject] = {}
    for entry in objects:
        if entry.name in catalog:
            raise QualityInventoryError(f"Duplicate object '{entry.name}'.")
        catalog[entry.name] = entry
    return catalog


def rules_by_object(
    rules: Iterable[QualityRule] = ALL_RULES,
) -> dict[str, tuple[QualityRule, ...]]:
    """Index rules by each object they evaluate."""
    index: dict[str, list[QualityRule]] = {}
    for rule in rules:
        for name in rule.objects:
            index.setdefault(name, []).append(rule)
    return {name: tuple(entries) for name, entries in index.items()}


def validate_inventory(
    objects: Iterable[WarehouseObject] = ALL_OBJECTS,
    rules: Iterable[QualityRule] = ALL_RULES,
) -> Mapping[str, WarehouseObject]:
    """Validate the whole inventory and return the object catalog.

    Enforces the DQ-001 acceptance criterion: every published object has an
    owner, a declared grain, an expected-scope method, and at least one
    deterministic integrity rule.
    """
    catalog = objects_by_name(objects)

    for entry in catalog.values():
        unknown = sorted(set(entry.lineage) - set(catalog))
        if unknown:
            raise QualityInventoryError(
                f"{entry.name}: lineage names unknown object(s): {', '.join(unknown)}."
            )

    seen_rule_ids: set[str] = set()
    coverage = rules_by_object(rules)
    for rule in rules:
        if rule.rule_id in seen_rule_ids:
            raise QualityInventoryError(f"Duplicate rule id '{rule.rule_id}'.")
        seen_rule_ids.add(rule.rule_id)
        unknown = sorted(set(rule.objects) - set(catalog))
        if unknown:
            raise QualityInventoryError(
                f"{rule.rule_id}: evaluates unknown object(s): {', '.join(unknown)}."
            )

    for entry in catalog.values():
        if entry.layer not in PUBLISHED_LAYERS:
            continue
        deterministic = [
            rule for rule in coverage.get(entry.name, ()) if rule.is_deterministic
        ]
        if not deterministic:
            raise QualityInventoryError(
                f"{entry.name}: published object has no deterministic integrity rule."
            )

    return catalog
