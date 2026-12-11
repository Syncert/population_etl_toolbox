"""What is exported, and how. Anything not named here is not exported.

ADR-0016 rule 2: an entry is a decision. It names the gold relation a dataset
reads, the unit that changes together (its partition), the order rows are
written in (what queries filter on), the exact type of each numeric column,
and whether the files may be passed on.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field

PUBLISHED = "published"
DERIVED = "derived"

PUBLIC_DOMAIN = "public_domain"
ATTRIBUTION = "attribution"
LOCAL_ONLY = "local_only"

#: Where a `numeric` column's scale is not declared. Wide enough for every
#: dollar figure the warehouse holds; a value that does not fit fails the
#: export's exact-sum check, it is never rounded quietly.
DEFAULT_DECIMAL = (38, 6)

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class Dataset:
    """One exported dataset: a gold relation and how its files are cut."""

    source: str
    name: str
    relation: str
    #: The schema whose `metric_publisher` says when this source last
    #: published. `None` for shared lookups, which are checked by content.
    publisher_schema: str | None
    kind: str = PUBLISHED
    sharing: str = PUBLIC_DOMAIN
    partition_by: tuple[str, ...] = ()
    sort_by: tuple[str, ...] = ()
    decimals: dict[str, tuple[int, int]] = field(default_factory=dict)
    exclude_columns: tuple[str, ...] = ()
    #: A condition no exported row may meet: the second lock on a study held
    #: for its publisher's permission. Removed in the change that serves it.
    must_be_empty: str | None = None
    #: The column whose maximum is the newest period, for `meta.freshness`.
    period_column: str | None = None
    #: Cheap SQL that lists the partition keys, where `SELECT DISTINCT` over
    #: the relation itself would scan billions of rows.
    partition_query: str | None = None
    #: The ADR that reviewed a derived dataset's method.
    reviewed_by: str | None = None
    note: str | None = None

    def __post_init__(self) -> None:
        schema, _, relation = self.relation.partition(".")
        for identifier in (
            self.source,
            self.name,
            schema,
            relation,
            *self.partition_by,
            *self.sort_by,
            *self.exclude_columns,
            *self.decimals,
        ):
            if not _IDENTIFIER.match(identifier):
                raise ValueError(f"not a plain identifier: {identifier!r}")
        if not schema.startswith("gold"):
            raise ValueError(f"{self.key} reads {self.relation}: gold only")
        if self.kind not in (PUBLISHED, DERIVED):
            raise ValueError(f"{self.key}: unknown kind {self.kind!r}")
        if self.kind == DERIVED and not self.reviewed_by:
            raise ValueError(f"{self.key}: a derived dataset names its ADR")
        if self.sharing not in (PUBLIC_DOMAIN, ATTRIBUTION, LOCAL_ONLY):
            raise ValueError(f"{self.key}: unknown sharing {self.sharing!r}")

    @property
    def key(self) -> str:
        return f"{self.source}.{self.name}"

    @property
    def version(self) -> str:
        """Changes when the entry does, so an edited entry is re-checked."""
        document = json.dumps(asdict(self), sort_keys=True, default=list)
        return hashlib.sha256(document.encode()).hexdigest()[:16]


#: ACS partitions follow the serving refresh, which republishes one state at
#: a time (#306). The keys come from the small dimension and geography
#: relations; a combination with no rows writes no file.
_ACS_PARTITIONS = """
SELECT release.dataset_code, release.vintage_year, level.geo_level, area.state_fips
FROM (SELECT DISTINCT dataset_code, vintage_year FROM gold_census.dim_acs_table) AS release
CROSS JOIN (SELECT DISTINCT geo_level FROM gold_glossary.dim_geo_latest) AS level
CROSS JOIN (
    SELECT DISTINCT state_fips FROM gold_glossary.dim_geo_latest
    UNION SELECT NULL
) AS area
ORDER BY 1, 2, 3, 4
"""

DATASETS: tuple[Dataset, ...] = (
    Dataset(
        source="census_acs",
        name="observations",
        relation="gold_census.rpt_acs_observations",
        publisher_schema="gold_census",
        partition_by=("dataset_code", "vintage_year", "geo_level", "state_fips"),
        sort_by=("metric_code", "geo_id"),
        period_column="observation_date",
        partition_query=_ACS_PARTITIONS,
        note=(
            "Pilot entry: the partition query and decimal scale are confirmed "
            "on the live warehouse before the first full export (plan, live step 2)."
        ),
    ),
    Dataset(
        source="bls",
        name="observations",
        relation="gold_bls.rpt_bls_observations",
        publisher_schema="gold_bls",
        sort_by=("metric_code", "geo_id", "observation_date"),
        period_column="observation_date",
    ),
    Dataset(
        source="religion_census",
        name="observations",
        relation="gold_religion_census.observation_latest",
        publisher_schema="gold_religion_census",
        sharing=ATTRIBUTION,
        sort_by=("measure_id", "geo_id", "study_year", "group_key"),
        period_column="period_end",
        # 2000, 2010 and 2020 are held until ASARB permits reposting.
        must_be_empty="study_year >= 2000",
    ),
    Dataset(
        source="religion_census",
        name="study_coverage",
        relation="gold_religion_census.study_coverage",
        publisher_schema="gold_religion_census",
        sharing=ATTRIBUTION,
        sort_by=("study_year",),
    ),
    Dataset(
        source="glossary",
        name="metric_catalog",
        relation="gold_glossary.dim_metric_catalog",
        publisher_schema=None,
        sort_by=("metric_code",),
        # Rewritten by every harvest whether or not the metric changed.
        exclude_columns=("harvested_at", "missing_harvest_count"),
    ),
    Dataset(
        source="glossary",
        name="source_system",
        relation="gold_glossary.dim_source_system",
        publisher_schema=None,
        sort_by=("source_code",),
        # Set to NOW() each time the DDL is applied.
        exclude_columns=("updated_at",),
    ),
)


def dataset(key: str) -> Dataset:
    for entry in DATASETS:
        if entry.key == key:
            return entry
    raise KeyError(f"no exported dataset is named {key!r}")
