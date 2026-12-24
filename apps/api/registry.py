"""The reviewed registry of source serving contracts.

Every relation the observation endpoints read, and every source-specific
difference in how a row is projected, is declared here once. Nothing else in the
API may name a serving relation: relation names reach SQL only from this module,
never from request text, which is what makes the string interpolation in the
query builders safe.

Before this registry the same four sources were spelled out in five places -- a
latest-table map, a history-table map, a schema map, a column map, and a chain of
``if source in {...}`` branches inside the select builder -- and each of them had
drifted to a slightly different idea of which sources existed. Adding a source
meant finding all five. Adding one now means adding one entry.

The registry is deliberately a reviewed constant rather than something discovered
from the database at request time. A relation name that a request could influence
is an injection surface, and a serving contract that appears without review is
exactly the "silently select whichever relation happens to exist" behaviour the
API development plan forbids.
"""

from __future__ import annotations

import re

from collections.abc import Callable
from dataclasses import dataclass

#: How a source spells the geography label it prefers. PEP publishes places, so
#: its rows carry a ``place_name`` the other sources do not have; selecting it
#: unconditionally would fail on relations where the column does not exist.
_PLACE_AWARE_GEO_NAME = "COALESCE(place_name, county_name, state_name, geo_id)"

#: The one warehouse mapping, applied to a relation that stores the source's
#: own grain under the name ``geo_level``. Defined in
#: ``sql/migrations/018_geo_grain_vocabulary.sql``; written here once, the way
#: the dispatch entries write it once for the columns they read.
_GRAIN_OF_GEO_TYPE_COLUMN = "gold_glossary.geo_grain(geo_level)"
_DEFAULT_GEO_NAME = "COALESCE(county_name, state_name, geo_id)"


@dataclass(frozen=True)
class ServingContract:
    """One source's published observation surface and its projection capabilities.

    The capability flags describe what the source's relations actually carry. A
    source without seasonal adjustment does not get an empty string or a zero in
    that field -- it gets a typed ``NULL``, so a consumer can tell "this source
    does not publish seasonal adjustment" apart from "this observation is not
    seasonally adjusted".
    """

    #: The glossary's ``source_code``, as published in
    #: ``gold_glossary.dim_metric_catalog``.
    source_code: str
    #: The URL segment the source-specific routes are mounted under.
    route_segment: str
    #: Human-readable name, used in generated documentation.
    display_name: str
    #: The OpenAPI tag the source's routes are grouped under. Usually the route
    #: segment, but PEP has always been tagged ``census-pep`` and renaming a tag
    #: reorganises published documentation for no gain.
    openapi_tag: str
    #: The source's gold schema.
    schema: str
    #: Newest values. Refreshed independently of the durable history.
    latest_relation: str
    #: Durable as-published history, and the fallback when ``latest_relation``
    #: is empty.
    history_relation: str
    #: True when the source publishes a seasonal adjustment status.
    publishes_seasonal_adjustment: bool = False
    #: True when the source publishes dataset/vintage identity and a margin of
    #: error -- the Census-family survey fields.
    publishes_vintage_and_error: bool = False
    #: True when the source publishes place-level geography names.
    publishes_place_names: bool = False
    #: How a request's catalog metric code binds to this relation's own code.
    #:
    #: Most serving relations store the code the catalog publishes, so the
    #: condition is equality. Census PEP's reporting view composes a third
    #: segment from the dataset -- ``'CENSUS_PEP:' || dataset_code || ':' ||
    #: metric_code`` -- while the catalog publishes ``CENSUS_PEP:<measure>``,
    #: so the two never met and every PEP metric answered no rows on these
    #: routes while the same metric answered normally on ``/observations``
    #: (API-093).
    #:
    #: The relation's measure segment is matched against the glossary's own
    #: published lineage key, not against a segment cut out of the request:
    #: deriving one identity from another by string surgery on caller text is
    #: the defect ARC-005 exists to prevent.
    #:
    #: A relation that composes its own identity is matched on *both*: the
    #: catalog's code through the lineage key, and the relation's own code as
    #: the whole value the caller sent. These routes project ``metric_code``
    #: from the relation, so a Census PEP page answers rows carrying
    #: ``CENSUS_PEP:<dataset>:<measure>`` -- and matching only the key made the
    #: route refuse the identity it had just published, so a client asking for
    #: more of the metric it was reading got an empty 200 (DB-034).
    metric_match_condition: str = "metric_code = :metric_code"
    #: True when the condition above binds ``:metric_key`` -- the lineage key
    #: the publisher declares in ``physical_lineage`` -- instead of the
    #: request's own ``:metric_code``.
    binds_lineage_key: bool = False
    #: How this source's serving relations spell the geography grain.
    #:
    #: Most of them derive the vocabulary word already, so the column is the
    #: expression. Census PEP's reporting view projects
    #: ``revision.geo_type AS geo_level``, so the relation holds the source's
    #: own ``nation``/``state``/``county``/``place`` under that name, and the
    #: one warehouse mapping turns it into the word the catalog publishes.
    #: Without it ``geo_level=NATIONAL`` -- the word `valid_geo_grains` lists
    #: and ``/observations`` accepts -- matched nothing here and answered an
    #: empty page, while every served row reported a grain the rest of the
    #: API does not use (API-092). The dispatch entries below declare the same
    #: thing for the relations *they* read; the two must agree on which
    #: sources need it.
    geo_level_expression: str = "geo_level"
    #: The total order the latest route pages, and the total order the
    #: history route pages. Each is the relation's own unique-index key with
    #: the columns the query already pins removed, so no two rows of one
    #: response can tie on the full list and two consecutive pages can neither
    #: repeat a row nor skip one. Declared here beside the relations they
    #: order, the way ``ObservationDispatch`` already declares its own.
    latest_order: tuple[str, ...] = ()
    history_order: tuple[str, ...] = ()

    @property
    def geo_name_expression(self) -> str:
        return (
            _PLACE_AWARE_GEO_NAME if self.publishes_place_names else _DEFAULT_GEO_NAME
        )


#: Every source served by the generated per-source routes, keyed by route
#: segment. FBI UCR is deliberately absent: it publishes agency-level facts with
#: a participation basis that this row shape cannot represent honestly. Its
#: observation surface is the registry-dispatched neutral resource
#: (``OBSERVATION_DISPATCH`` below), whose envelope carries the participation
#: and coverage semantics this shape cannot.
SERVING_CONTRACTS: dict[str, ServingContract] = {
    contract.route_segment: contract
    for contract in (
        ServingContract(
            source_code="BLS",
            route_segment="bls",
            openapi_tag="bls",
            display_name="Bureau of Labor Statistics",
            schema="gold_bls",
            latest_relation="gold_bls.mv_bls_latest",
            history_relation="gold_bls.rpt_bls_observations",
            publishes_seasonal_adjustment=True,
            # uq_mv_bls_latest is (geo_id, series_id, metric_code) and
            # uq_rpt_bls_observations_nk adds observation_date; metric_code is
            # pinned by the query.
            latest_order=("geo_id", "series_id"),
            history_order=("observation_date", "series_id"),
        ),
        ServingContract(
            source_code="CENSUS_ACS",
            route_segment="census",
            openapi_tag="census",
            display_name="Census American Community Survey",
            schema="gold_census",
            latest_relation="gold_census.mv_acs_latest",
            history_relation="gold_census.rpt_acs_observations",
            publishes_vintage_and_error=True,
            # uq_mv_acs_latest / uq_rpt_acs_observations_nk are
            # (geo_id, observation_date, dataset_code, vintage_year,
            # variable_code, metric_code). An ACS metric is published under
            # more than one vintage, so the vintage is part of the order.
            latest_order=("geo_id", "dataset_code", "vintage_year", "variable_code"),
            history_order=(
                "observation_date",
                "dataset_code",
                "vintage_year",
                "variable_code",
            ),
        ),
        ServingContract(
            source_code="FRED",
            route_segment="fred",
            openapi_tag="fred",
            display_name="Federal Reserve Economic Data",
            schema="gold_fred",
            latest_relation="gold_fred.mv_fred_latest",
            history_relation="gold_fred.rpt_fred_observations",
            publishes_seasonal_adjustment=True,
            # uq_mv_fred_latest is (series_id, metric_code, realtime_start,
            # realtime_end); uq_rpt_fred_observations_nk adds
            # observation_date. The realtime window is FRED's own vintage
            # identity and belongs in the history order even though the
            # silver layer serves one window per observation today.
            latest_order=("geo_id", "series_id"),
            history_order=(
                "observation_date",
                "series_id",
                "realtime_start",
                "realtime_end",
            ),
        ),
        ServingContract(
            source_code="CENSUS_PEP",
            route_segment="pep",
            openapi_tag="census-pep",
            display_name="Census Population Estimates Program",
            schema="gold_pep",
            latest_relation="gold_pep.mv_pep_latest",
            history_relation="gold_pep.rpt_pep_observations",
            publishes_vintage_and_error=True,
            publishes_place_names=True,
            geo_level_expression=f"{_GRAIN_OF_GEO_TYPE_COLUMN}",
            metric_match_condition=(
                "(metric_code = :metric_code "
                "OR SPLIT_PART(metric_code, ':', 3) = :metric_key)"
            ),
            binds_lineage_key=True,
            # PEP's latest publication is a series, not a value: every
            # estimated year of the current vintage, so one geography carries
            # several rows and geo_id alone leaves ties a page boundary can
            # fall inside. dataset_code is pinned -- a PEP metric code
            # composes it -- so the vintage and the capture close the order.
            latest_order=("geo_id", "observation_date", "vintage_year", "capture_id"),
            history_order=("observation_date", "vintage_year", "capture_id"),
        ),
    )
}


class UnknownObservationDispatch(KeyError):
    """Raised when no reviewed dispatch entry exists for a source code."""


@dataclass(frozen=True)
class ObservationDispatch:
    """How the provider-neutral observation resource reads one source.

    API-004's registry dispatch: a requested metric resolves to its owning
    source through ``gold_glossary.dim_metric``, and this entry declares which
    reviewed relations answer for that source, how the metric's identity binds
    to those relations, and how a row projects onto the neutral envelope
    without erasing the source's own semantics. Every SQL fragment below is a
    reviewed constant over the declared relations; request text never reaches
    an identifier.

    Metric identity uses exactly one of three declared strategies:

    - ``metric_code_column`` -- the serving relation carries the same composed
      metric code the glossary publishes (BLS, FRED, Census ACS), so the
      requested code binds directly.
    - ``lineage_key_column`` (+ ``lineage_key_prefix``) -- the serving relation
      keys rows by the publisher's lineage ``key`` rather than by the composed
      code. Census PEP's serving revision relation carries the bare measure
      code, so its prefix is empty. The lineage key, not string surgery on the
      request, is the published bridge, and a non-empty prefix may only be the
      glossary's own composition ``<source_code>:`` -- a prefix that rewrites
      one metric into a second identity is the defect ARC-005 exists to
      prevent, not a supported strategy.
    - ``identity_columns`` -- the source publishes discrete identity fields in
      ``physical_lineage`` (CDC, FBI UCR, USDA NASS) that match same-named
      relation columns.
    """

    #: The glossary's ``source_code``.
    source_code: str
    #: Newest published values under this source's own latest semantics.
    latest_relation: str
    #: Every published release -- the as-released/revision surface.
    released_relation: str
    #: The ``schema``/``relation`` the source's publisher declares in
    #: ``physical_lineage``; checked against the glossary row whenever lineage
    #: identity is read, so a publication/registry disagreement fails loudly
    #: instead of reading the wrong rows.
    lineage_schema: str = ""
    lineage_relation: str = ""
    # -- metric identity strategy (exactly one) ---------------------------
    metric_code_column: str | None = None
    lineage_key_column: str | None = None
    lineage_key_prefix: str = ""
    #: The relation columns ``lineage_key_column`` is composed from, in order,
    #: joined by ``:`` (BEA's ``metric_key`` is ``table_code || ':' ||
    #: line_code``). Declared, a read binds each part to its own column as
    #: well as the whole key to the composed column: the key alone is an
    #: expression no index can serve, so every read of one place scanned the
    #: source's whole fact table (place-page-reads). A key that does not split
    #: into exactly these parts binds the composed column only.
    lineage_key_columns: tuple[str, ...] = ()
    identity_columns: tuple[str, ...] = ()
    # -- projection onto the neutral envelope ------------------------------
    release_expression: str = ""
    #: An integer column holding the release, when ``release_expression`` is
    #: that column cast to text. A pinned release is then matched on the
    #: column itself (``vintage_year = :release_number``), which an index can
    #: serve, rather than on the cast, which none can (web-place-maps: an
    #: earlier ACS release of one state's cities).
    release_integer_column: str | None = None
    #: Orders releases oldest-to-newest (``release_watermark::BIGINT`` for CDC,
    #: dates elsewhere). Never carries ``DESC``.
    release_order_expression: str = ""
    as_of_expression: str | None = None
    period_start_expression: str = ""
    period_end_expression: str = ""
    geo_id_expression: str = "geo_id"
    geo_level_expression: str = "geo_level"
    value_expression: str = "value::TEXT"
    #: ``None`` when the source publishes no value-status vocabulary; the
    #: envelope then carries ``null``, which is distinguishable from ``valid``.
    value_status_column: str | None = None
    unit_expression: str = "units"
    #: The relation answering ``time_grain=quarterly|annual`` (ADR-0007): one
    #: row per metric, geography, grain and calendar window, each either the
    #: provider's own figure or a value derived by an approved method, in one
    #: neutral shape every source shares. ``None`` when the source has no
    #: calendar figures at all.
    calendar_relation: str | None = None
    #: ``(name, expression)`` pairs served verbatim under ``dimensions``.
    dimension_expressions: tuple[tuple[str, str], ...] = ()
    #: Source-published uncertainty fields; ``None``-like when absent.
    uncertainty_expressions: tuple[tuple[str, str], ...] = ()
    #: Source-published reporting-coverage fields (FBI UCR participation).
    coverage_expressions: tuple[tuple[str, str], ...] = ()
    source_record_id_column: str | None = None
    capture_id_column: str | None = None
    # -- filters and ordering ----------------------------------------------
    #: ``(query parameter, SQL condition)`` pairs. A request using a parameter
    #: absent here is rejected with an explanation, never silently ignored.
    filter_conditions: tuple[tuple[str, str], ...] = ()
    #: ``(query parameter, value)`` pairs a one-value-per-geography reader
    #: should start from. A declaration for clients, never applied by the
    #: resource: ``/observations`` filters on what it is sent and nothing else
    #: (API-157). Every name must be one of ``filter_conditions``.
    filter_defaults: tuple[tuple[str, str], ...] = ()
    latest_order: tuple[str, ...] = ()
    released_order: tuple[str, ...] = ()
    # -- aligned analysis (API-005) -----------------------------------------
    #: True when the comparison and distribution routes can answer for this
    #: source: its latest surface reduces to one newest value per geography
    #: without discarding a published dimension. False for the stratified
    #: sources, whose rows carry strata, domains, or subject grains that an
    #: aligned single-value analysis would silently collapse.
    analysis_ready: bool = False
    #: Why the analysis routes decline, for sources where they do. Served in
    #: the preflight explanation, never invented at request time.
    analysis_restriction: str | None = None
    #: The numeric expression the analysis routes compute over. Only read when
    #: ``analysis_ready``; the underlying column is numeric for every ready
    #: source, and derived arithmetic is explicitly API-derived rather than a
    #: provider fact.
    analysis_value_expression: str = "value::DOUBLE PRECISION"
    #: True when the latest relation carries the four geography attribution
    #: columns (``state_fips``, ``county_fips``, ``state_name``,
    #: ``county_name``); a relation without them serves typed NULLs.
    publishes_geo_attribution: bool = False

    def supported_filters(self) -> tuple[str, ...]:
        return tuple(sorted(param for param, _ in self.filter_conditions))

    def declared_filter_defaults(self) -> dict[str, str]:
        """The filter values a reader starts from, each a declared filter."""
        undeclared = {name for name, _ in self.filter_defaults} - set(
            self.supported_filters()
        )
        if undeclared:
            raise ValueError(
                f"{self.source_code} defaults undeclared filters: {sorted(undeclared)}"
            )
        return dict(self.filter_defaults)

    def analysis_refusal(self) -> str | None:
        """Why an aligned single-value read declines this source, or ``None``.

        One statement, because four served surfaces read it against each
        other: `/distribution/bins`, `/comparison/preflight`, a stored
        analysis document, and a per-geography reduction on `/observations`
        -- which is the same ranking the analysis routes apply (API-118).
        Three of them carried their own copy of the fallback sentence and the
        fourth worded it differently, so a reader comparing two refusals of
        the same source could not tell whether they meant the same thing.
        """
        if self.analysis_ready:
            return None
        return self.analysis_restriction or (
            f"source '{self.source_code}' is not served by the aligned analysis routes"
        )

    def published_dimensions(self) -> tuple[str, ...]:
        """The field names a neutral row's ``dimensions`` object carries.

        Derived from the same declaration the rows are built from, so the
        capability map cannot drift from what a row holds. The set is a
        review -- `gold_nass.latest_release_observation` has 53 columns and
        14 of them ride here, the rest being surrogate keys, slice
        bookkeeping and the relation's own shape the source-scoped routes
        serve -- and publishing it is what makes it a contract a client can
        code against rather than a shape they infer from one row (API-109).
        """
        return tuple(sorted(name for name, _ in self.dimension_expressions))


#: Year-window conditions shared by the union-family relations, which carry a
#: date-typed ``observation_date``.
_DATE_YEAR_FROM = "observation_date >= MAKE_DATE(:year_from, 1, 1)"
_DATE_YEAR_TO = "observation_date <= MAKE_DATE(:year_to, 12, 31)"
_UNION_PERIOD_START = "COALESCE(duration_start, observation_date)::TEXT"
_UNION_PERIOD_END = "COALESCE(duration_end, observation_date)::TEXT"
_GEO_ID_FILTER = ("geo_id", "geo_id = :geo_id")
_GEO_LEVEL_FILTER = ("geo_level", "UPPER(geo_level) = UPPER(:geo_level)")
#: The same filter for a relation whose ``geo_level`` is already the
#: vocabulary word: ACS serving writes it through ``gold_glossary.geo_grain``,
#: which upper-cases and trims, and the bound value is normalised by
#: ``normalize_geo_level`` before it is bound. Plain equality is the same
#: answer, and unlike ``UPPER(geo_level)`` an index can serve it, which is what
#: keeps an all-county read from scanning every tract row of the metric.
_CANONICAL_GEO_LEVEL_FILTER = ("geo_level", "geo_level = :geo_level")

#: The geography-grain vocabulary every served row carries and every catalog
#: ``valid_geo_grains`` entry uses, so a grain read from the catalog can be
#: sent straight back as the ``geo_level`` filter. Ten words, because that
#: is what the warehouse serves: PLACE is Census PEP's and ACS's, AGENCY is
#: FBI UCR's, TRACT is the ACS 5-year estimates' (sub-county-geography), and
#: CENSUS_REGION, CENSUS_DIVISION and PROVIDER_AREA are where BLS publishes
#: its regional and metro prices, and METRO (a CBSA) and PROVIDER_AREA are
#: where BEA publishes its regional price parities (grocery-and-gasoline-prices).
#: The reference also holds ZIP Code Tabulation Areas, but no source publishes
#: at that grain yet, and a grain with no publisher answers every request empty.
GEO_GRAINS: tuple[str, ...] = (
    "NATIONAL",
    "CENSUS_REGION",
    "CENSUS_DIVISION",
    "STATE",
    "METRO",
    "COUNTY",
    "PLACE",
    "TRACT",
    "PROVIDER_AREA",
    "AGENCY",
)

#: Words the catalog published before the vocabulary was unified. A saved
#: configuration or a shared link holding one must keep answering (ADR-0002),
#: so the filter accepts them and binds the vocabulary word instead.
GEO_GRAIN_ALIASES: dict[str, str] = {"NATION": "NATIONAL", "US": "NATIONAL"}


def normalize_geo_level(value: str) -> str:
    """The vocabulary word for a requested ``geo_level``, alias-aware.

    Upper-cased and trimmed; an alias becomes its vocabulary word; anything
    else is passed through unchanged. Passing it through is what makes
    ``grain_refusal`` possible: normalising is not validating, and a request
    carrying a word that is not a grain is refused rather than filtered on
    (API-122).
    """
    word = str(value).strip().upper()
    return GEO_GRAIN_ALIASES.get(word, word)


def grain_refusal(
    field: str, value: str, vocabulary: tuple[str, ...] = GEO_GRAINS
) -> str | None:
    """Why a requested grain is not one, or ``None`` when it is.

    The vocabulary is closed and published: the catalog carries
    ``valid_geo_grains`` per metric, the consumer guide promises "a grain read
    from the catalog can be sent straight back", and two routes already refuse
    a word outside their own subset of it. Everywhere else an unknown word was
    bound into the filter, matched nothing, and answered 200 with ``total: 0``
    -- API-093's defect one level down, in its own words: "a total that reads
    as a complete answer to the question the caller thought they asked".
    ``geo_level=COUNTRY`` is not a grain with no rows; it is not a grain.

    ``vocabulary`` narrows the answer for a source that publishes a subset, so
    CDC and USDA NASS keep naming their own three words rather than all five.
    """
    if normalize_geo_level(value) in vocabulary:
        return None
    return f"{field} must be one of: {', '.join(vocabulary)}"


#: Request values whose space is closed, and how each one is checked.
#:
#: `geo_level` names a grain: the vocabulary is `GEO_GRAINS`, published per
#: metric as `valid_geo_grains`. `state_fips` and `county_fips` have a closed
#: *shape* rather than a closed set -- the reference layer's own CHECK
#: constraints are `^[0-9]{2}$` and `^[0-9]{3}$` -- so a well-formed code that
#: names no geography answers an empty page, which is a fact about the
#: warehouse, while `ZZ` is refused, which is a fact about the request.
#:
#: Read by the request layer (`dependencies.reject_values_outside_a_closed_set`)
#: and by saved-analysis storage, because the two must agree: API-117 made
#: storage refuse a filter *name* the route would refuse, for the stated reason
#: that "storage is not a back door for a request the API would refuse", and a
#: value was never checked -- so a document carrying `geo_level: "NOPE"` stored
#: clean and replayed as the API-122 refusal its reader never saw (API-123).
#:
#: `geo_id` is deliberately absent: its shape is source-dependent (`us:1`,
#: `state:NN`, `state:NN|county:NNN`, `state:NN|place:NNNNN`, and
#: `agency:<ORI>` for FBI UCR, whose tail is a provider string), so a shape
#: rule here would be a second declaration of something the reference layer
#: owns.
_FIPS_SHAPES: dict[str, tuple[str, str]] = {
    "state_fips": (r"\A[0-9]{2}\Z", "two digits"),
    "county_fips": (r"\A[0-9]{3}\Z", "three digits"),
}

#: The parameters `closed_value_refusal` has a rule for.
CLOSED_VALUE_PARAMETERS: frozenset[str] = frozenset({"geo_level"}) | frozenset(
    _FIPS_SHAPES
)


def closed_value_refusal(name: str, value: object) -> str | None:
    """Why ``value`` is not one this parameter accepts, or ``None``.

    An empty value is absent: every service reads `if state_fips:` as "no
    filter", and a saved analysis document records `state_fips: ""` for a
    source that declares no state filter (API-117, WEB-075), so refusing it
    would break replaying a stored document.
    """
    if name not in CLOSED_VALUE_PARAMETERS:
        return None
    word = "" if value is None else str(value).strip()
    if not word:
        return None
    shape = _FIPS_SHAPES.get(name)
    if shape is not None:
        pattern, expected = shape
        if re.match(pattern, word):
            return None
        return (
            f"{name} must be {expected}; a well-formed code that names no "
            f"geography answers an empty page, and this is not a well-formed "
            f"code"
        )
    return grain_refusal(name, word)


#: Sources whose served relation carries the grain as a source-shaped
#: ``geo_type`` (``nation``/``state``/``county``/``place``) project and filter
#: it through the one warehouse mapping, so the row's word and the catalog's
#: word cannot diverge. Defined in ``sql/migrations/018_geo_grain_vocabulary.sql``.
_GRAIN_OF_GEO_TYPE = "gold_glossary.geo_grain(geo_type)"
_GEO_TYPE_GRAIN_FILTER = ("geo_level", f"{_GRAIN_OF_GEO_TYPE} = UPPER(:geo_level)")
_STATE_FIPS_FILTER = ("state_fips", "state_fips = :state_fips")
_COUNTY_FIPS_FILTER = ("county_fips", "county_fips = :county_fips")
#: The state filter for a source whose relation carries no ``state_fips``
#: column but whose ``geo_id`` is the canonical ``state:NN[|county:NNN]`` key:
#: the state is the key's first segment, so a state row and every county or
#: place inside it match, and a row keyed otherwise (a metro, the nation)
#: does not, as it does not on a ``state_fips`` column.
_STATE_OF_GEO_ID_FILTER = (
    "state_fips",
    "split_part(geo_id, '|', 1) = 'state:' || :state_fips",
)

#: One reviewed dispatch entry per completed source, keyed by glossary source
#: code. This is the registry dispatch API-001 recorded: the neutral
#: observation resource reaches every source through its own serving relations
#: instead of widening the three-source ``gold.*`` union into a lossy shape.
OBSERVATION_DISPATCH: dict[str, ObservationDispatch] = {
    entry.source_code: entry
    for entry in (
        ObservationDispatch(
            source_code="BLS",
            latest_relation="gold_bls.mv_bls_latest",
            released_relation="gold_bls.rpt_bls_observations",
            # Declared, so `publishes_value_status` is true for this
            # source and a client is told to expect `value: null` with a
            # reason. Both served relations carry the column since
            # `028_serving_publishes_a_withheld_value.sql`; before it,
            # the gold view dropped every withheld row and a suppressed
            # figure was indistinguishable from one never published.
            value_status_column="value_status",
            lineage_schema="gold_bls",
            lineage_relation="fact_bls_observation",
            metric_code_column="metric_code",
            release_expression="as_of_date::TEXT",
            release_order_expression="as_of_date",
            as_of_expression="as_of_date::TEXT",
            period_start_expression=_UNION_PERIOD_START,
            period_end_expression=_UNION_PERIOD_END,
            dimension_expressions=(
                ("series_id", "series_id"),
                ("seasonal_adjustment_status", "seasonal_adjustment_status"),
            ),
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_LEVEL_FILTER,
                _STATE_FIPS_FILTER,
                _COUNTY_FIPS_FILTER,
                ("year_from", _DATE_YEAR_FROM),
                ("year_to", _DATE_YEAR_TO),
            ),
            latest_order=("geo_id", "observation_date", "series_id"),
            released_order=("observation_date", "geo_id", "as_of_date", "series_id"),
            analysis_ready=True,
            publishes_geo_attribution=True,
            # BLS's own annual averages (`M13`, requested with
            # `annualaverage=true`) and the derived calendar rollups.
            calendar_relation="gold_bls.calendar_window_observation",
        ),
        ObservationDispatch(
            source_code="CENSUS_ACS",
            latest_relation="gold_census.mv_acs_latest",
            released_relation="gold_census.rpt_acs_observations",
            # Declared, so `publishes_value_status` is true for this
            # source and a client is told to expect `value: null` with a
            # reason. Both served relations carry the column since
            # `028_serving_publishes_a_withheld_value.sql`; before it,
            # the gold view dropped every withheld row and a suppressed
            # figure was indistinguishable from one never published.
            value_status_column="value_status",
            lineage_schema="gold_census",
            lineage_relation="fact_acs_observation",
            metric_code_column="metric_code",
            release_expression="vintage_year::TEXT",
            release_integer_column="vintage_year",
            release_order_expression="vintage_year",
            as_of_expression="as_of_date::TEXT",
            period_start_expression=_UNION_PERIOD_START,
            period_end_expression=_UNION_PERIOD_END,
            dimension_expressions=(
                ("dataset_code", "dataset_code"),
                ("variable_code", "variable_code"),
            ),
            uncertainty_expressions=(
                ("margin_of_error", "margin_of_error::TEXT"),
                ("margin_of_error_pct", "margin_of_error_pct::TEXT"),
            ),
            filter_conditions=(
                _GEO_ID_FILTER,
                _CANONICAL_GEO_LEVEL_FILTER,
                _STATE_FIPS_FILTER,
                _COUNTY_FIPS_FILTER,
                ("year_from", _DATE_YEAR_FROM),
                ("year_to", _DATE_YEAR_TO),
            ),
            # `uq_mv_acs_latest` is (geo_id, dataset_code, vintage_year,
            # variable_code, metric_code) and
            # `uq_rpt_acs_observations_nk` adds observation_date.
            # `metric_code` is pinned by every query here and is composed as
            # `CENSUS_ACS:<dataset_code>:<variable_code>`, so pinning it pins
            # those two -- but the order names them anyway, so that it is
            # provably total against the index rather than total by way of a
            # composition rule a reader has to know (DB-040).
            latest_order=(
                "geo_id",
                "observation_date",
                "dataset_code",
                "vintage_year",
                "variable_code",
            ),
            released_order=(
                "observation_date",
                "geo_id",
                "dataset_code",
                "vintage_year",
                "variable_code",
            ),
            analysis_ready=True,
            publishes_geo_attribution=True,
        ),
        ObservationDispatch(
            source_code="CDC",
            latest_relation="gold_cdc.latest_release_observation",
            released_relation="gold_cdc.health_observation",
            lineage_schema="gold_cdc",
            lineage_relation="health_observation",
            identity_columns=("asset_id", "measure_id", "value_type_id"),
            release_expression="release_watermark",
            release_order_expression="release_watermark::BIGINT",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("asset_id", "asset_id"),
                ("dataset_title", "dataset_title"),
                ("measure_label", "measure_label"),
                ("value_type_label", "value_type_label"),
                ("topic", "topic"),
                ("stratum_id", "stratum_id"),
                ("strata", "strata"),
                ("adjustment_status", "adjustment_status"),
                ("estimate_method", "estimate_method"),
                ("population_basis", "population_basis"),
                ("total_population", "total_population::TEXT"),
                ("population_18_plus", "population_18_plus::TEXT"),
                ("footnote_code", "footnote_code"),
                ("footnote_text", "footnote_text"),
            ),
            uncertainty_expressions=(
                ("confidence_lower", "confidence_lower::TEXT"),
                ("confidence_upper", "confidence_upper::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("stratum_id", "stratum_id = :stratum_id"),
                ("adjustment_status", "adjustment_status = :adjustment_status"),
                ("year_from", "period_end >= :year_from"),
                ("year_to", "period_start <= :year_to"),
            ),
            latest_order=(
                "geo_id",
                "period_start",
                "period_end",
                "stratum_id",
                "observation_sk",
            ),
            released_order=(
                "release_watermark::BIGINT DESC",
                "geo_id",
                "period_start",
                "period_end",
                "stratum_id",
                "observation_sk",
            ),
            analysis_restriction=(
                "CDC publishes stratified health observations (stratum, "
                "adjustment status, multi-year periods) that an aligned "
                "one-value-per-geography analysis would silently collapse; "
                "query /observations with stratum_id and adjustment_status "
                "filters instead"
            ),
        ),
        ObservationDispatch(
            source_code="CENSUS_PEP",
            latest_relation="gold_pep.population_estimate_latest",
            released_relation="gold_pep.population_estimate_revision",
            lineage_schema="gold_pep",
            lineage_relation="population_estimate_revision",
            lineage_key_column="metric_code",
            release_expression="pep_vintage::TEXT",
            release_order_expression="pep_vintage",
            period_start_expression="estimate_date::TEXT",
            period_end_expression="estimate_date::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            unit_expression="unit",
            dimension_expressions=(
                ("dataset_code", "dataset_code"),
                ("product_code", "product_code"),
                ("summary_level", "summary_level"),
                ("value_source", "value_source"),
            ),
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "observation_year >= :year_from"),
                ("year_to", "observation_year <= :year_to"),
            ),
            latest_order=("geo_id", "estimate_date", "dataset_code"),
            released_order=(
                "estimate_date",
                "geo_id",
                "pep_vintage",
                "dataset_code",
            ),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="FBI_UCR",
            latest_relation="gold_fbi.latest_release_observation",
            released_relation="gold_fbi.crime_observation",
            lineage_schema="gold_fbi",
            lineage_relation="crime_observation",
            identity_columns=("product_id", "measure_id"),
            release_expression="release_key",
            release_order_expression="release_key",
            as_of_expression="refresh_date::TEXT",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            # The grain is subject_type (agency/state/national), the column
            # the FBI publisher derives its catalog grains from. It used to
            # project source_geo_level -- an identifier like
            # ``fbi_agency:WI0050700`` -- as the row's geo_level.
            geo_level_expression="UPPER(subject_type)",
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("product_id", "product_id"),
                ("offense_code", "offense_code"),
                ("offense_label", "offense_label"),
                ("ucr_program", "ucr_program"),
                ("measure_form", "measure_form"),
                ("counted_entity_basis", "counted_entity_basis"),
                ("subject_type", "subject_type"),
                ("subject_code", "subject_code"),
                ("subject_label", "subject_label"),
                ("period", "period"),
                ("max_data_month", "max_data_month"),
                ("geography_basis", "geography_basis"),
            ),
            coverage_expressions=(
                ("population", "population::TEXT"),
                ("participated_population", "participated_population::TEXT"),
                ("coverage_percent", "coverage_percent::TEXT"),
                ("coverage_basis", "coverage_basis"),
                ("participation_status", "participation_status"),
                ("population_denominator", "population_denominator::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                ("geo_level", "UPPER(subject_type) = UPPER(:geo_level)"),
                ("subject_type", "subject_type = :subject_type"),
                ("subject_code", "subject_code = :subject_code"),
                ("year_from", "period_end >= MAKE_DATE(:year_from, 1, 1)"),
                ("year_to", "period_start <= MAKE_DATE(:year_to, 12, 31)"),
            ),
            latest_order=(
                "period_start",
                "subject_type",
                "subject_code",
                "observation_sk",
            ),
            released_order=(
                "release_key DESC",
                "period_start",
                "subject_type",
                "subject_code",
                "observation_sk",
            ),
            calendar_relation="gold_fbi.calendar_window_observation",
            analysis_restriction=(
                "FBI UCR publishes agency-grain, participation-qualified "
                "monthly counts whose subjects are not canonical geographies; "
                "an aligned per-geography analysis would misstate coverage. "
                "Query /observations with subject_type and subject_code "
                "filters instead"
            ),
        ),
        ObservationDispatch(
            source_code="FRED",
            latest_relation="gold_fred.mv_fred_latest",
            released_relation="gold_fred.rpt_fred_observations",
            lineage_schema="gold_fred",
            lineage_relation="fact_fred_observation",
            metric_code_column="metric_code",
            release_expression="as_of_date::TEXT",
            release_order_expression="as_of_date",
            as_of_expression="as_of_date::TEXT",
            period_start_expression=_UNION_PERIOD_START,
            period_end_expression=_UNION_PERIOD_END,
            dimension_expressions=(
                ("series_id", "series_id"),
                ("seasonal_adjustment_status", "seasonal_adjustment_status"),
            ),
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_LEVEL_FILTER,
                _STATE_FIPS_FILTER,
                _COUNTY_FIPS_FILTER,
                ("year_from", _DATE_YEAR_FROM),
                ("year_to", _DATE_YEAR_TO),
            ),
            # `uq_mv_fred_latest` is (series_id, metric_code, realtime_start,
            # realtime_end): the index admits one row per realtime window, and
            # the window used to be NULL for every row, so the order could not
            # tie. It can now (DB-040).
            latest_order=(
                "geo_id",
                "observation_date",
                "series_id",
                "realtime_start",
                "realtime_end",
            ),
            # `uq_rpt_fred_observations_nk` is (observation_date, series_id,
            # metric_code, realtime_start, realtime_end). `metric_code` is
            # pinned by every released query, and the realtime window is the
            # rest of the key -- FRED's own vintage identity, which the fact
            # view published as NULL until DB-040. Without it two revisions of
            # one observation tie on this order, which is the paging defect
            # API-083 and API-106 closed for the other sources.
            released_order=(
                "observation_date",
                "geo_id",
                "as_of_date",
                "series_id",
                "realtime_start",
                "realtime_end",
            ),
            analysis_ready=True,
            publishes_geo_attribution=True,
        ),
        ObservationDispatch(
            source_code="USDA_NASS",
            latest_relation="gold_nass.latest_release_observation",
            released_relation="gold_nass.crop_observation",
            lineage_schema="gold_nass",
            lineage_relation="crop_observation",
            identity_columns=(
                "product_id",
                "statistic_sk",
                "statisticcat_desc",
                "unit_desc",
            ),
            release_expression="release_watermark",
            release_order_expression="release_watermark",
            period_start_expression="year::TEXT",
            period_end_expression="year::TEXT",
            geo_level_expression="UPPER(agg_level_desc)",
            value_status_column="value_status",
            unit_expression="unit_desc",
            dimension_expressions=(
                ("product_id", "product_id"),
                ("short_desc", "short_desc"),
                ("commodity_desc", "commodity_desc"),
                ("class_desc", "class_desc"),
                ("prodn_practice_desc", "prodn_practice_desc"),
                ("util_practice_desc", "util_practice_desc"),
                ("domain_desc", "domain_desc"),
                ("domaincat_desc", "domaincat_desc"),
                ("freq_desc", "freq_desc"),
                ("reference_period_desc", "reference_period_desc"),
                ("week_ending", "week_ending::TEXT"),
                ("suppression_code", "suppression_code"),
                ("state_fips", "state_fips"),
                ("county_fips", "county_fips"),
            ),
            uncertainty_expressions=(
                ("cv_value", "cv_value::TEXT"),
                ("cv_status", "cv_status"),
                ("cv_symbol", "cv_symbol"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                ("geo_level", "UPPER(agg_level_desc) = UPPER(:geo_level)"),
                _STATE_FIPS_FILTER,
                _COUNTY_FIPS_FILTER,
                ("domain_desc", "domain_desc = :domain_desc"),
                ("domaincat_desc", "domaincat_desc = :domaincat_desc"),
                # A year's final value and its August/October forecasts share
                # a geography and a year; this is the only thing that tells
                # them apart (API-156).
                (
                    "reference_period_desc",
                    "reference_period_desc = :reference_period_desc",
                ),
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            # A year's final value, not one of its forecasts, is what a map
            # starts from; every reference period stays one filter change away.
            filter_defaults=(("reference_period_desc", "YEAR"),),
            latest_order=("geo_id", "year", "domaincat_desc", "observation_sk"),
            released_order=(
                "release_watermark DESC",
                "geo_id",
                "year",
                "domaincat_desc",
                "observation_sk",
            ),
            analysis_restriction=(
                "USDA NASS publishes multi-dimensional crop statistics "
                "(domain, class, practice, reference period) that an aligned "
                "one-value-per-geography analysis would silently collapse; "
                "query /observations with domain and geography filters instead"
            ),
        ),
        ObservationDispatch(
            source_code="BEA",
            latest_relation="gold_bea.observation_latest",
            released_relation="gold_bea.observation_revision",
            lineage_schema="gold_bea",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<table>:<line>`, the same text
            # the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("table_code", "line_code"),
            # BEA's own release date, read from the file's footer.
            release_expression="release_key",
            release_order_expression="release_date",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("table_code", "table_code"),
                ("line_code", "line_code"),
                ("description", "description"),
                # current, chained, per-capita current dollars, or persons:
                # what keeps a chained series from being read as nominal.
                ("dollar_basis", "dollar_basis"),
                ("observation_basis", "observation_basis"),
                ("value_source", "value_source"),
                # NULL on every figure BEA published; on a metro area summed
                # from its member counties, how it was derived
                # (`sum_of_member_counties`, `ratio_of_member_county_sums`),
                # so a reader never takes it for BEA's own (web-metro-pages).
                ("derivation", "derivation"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=(
                "year",
                "geo_id",
                "release_date",
                "retrieved_at",
                "capture_id",
            ),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="BLS_QCEW",
            latest_relation="gold_bls_qcew.observation_latest",
            released_relation="gold_bls_qcew.observation_revision",
            lineage_schema="gold_bls_qcew",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<measure>:<industry>:<ownership>`,
            # the same text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id", "industry_code", "own_code"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("industry_code", "industry_code"),
                ("industry_title", "industry_title"),
                ("own_code", "own_code"),
                ("ownership_title", "ownership_title"),
                # "establishment-based: jobs located in the area": what keeps
                # a QCEW employment row from being read as LAUS's residents.
                ("observation_basis", "observation_basis"),
                ("period_kind", "period_kind"),
                ("disclosure_code", "disclosure_code"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            # One row per (metric, geography, period start) in the latest
            # view, and the metric is pinned by every query.
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_BPS",
            latest_relation="gold_census_bps.observation_latest",
            released_relation="gold_census_bps.observation_revision",
            lineage_schema="gold_census_bps",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<measure>:<structure>:<frequency>`,
            # the same text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id", "structure_type", "frequency"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("structure_type", "structure_type"),
                ("structure_label", "structure_label"),
                ("frequency", "frequency"),
                # "authorized by building permits ... not started or
                # completed": what keeps a permit from being read as a start.
                ("observation_basis", "observation_basis"),
                # What jurisdictions reported themselves, beside the Bureau's
                # estimate that imputes for those that did not.
                ("reported_value", "reported_value::TEXT"),
                ("months_reported", "months_reported::TEXT"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_GOVFIN",
            latest_relation="gold_census_govfin.observation_latest",
            released_relation="gold_census_govfin.observation_revision",
            lineage_schema="gold_census_govfin",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<dataset>:<measure>:<government
            # level>`, the same text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("dataset_id", "measure_id", "government_level"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("dataset_id", "dataset_id"),
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("government_level", "government_level"),
                # A fiscal year is dated by the calendar year it ends in.
                ("period_label", "period_label"),
                # Census's figure, or the warehouse's sum of Census's
                # government records (county areas, Census of Governments).
                ("derivation", "COALESCE(derivation, 'census_published')"),
                ("record_coverage", "record_coverage"),
                ("government_count", "government_count::TEXT"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_SAIPE_SAHIE",
            latest_relation="gold_census_sae.estimate_latest",
            released_relation="gold_census_sae.estimate_revision",
            lineage_schema="gold_census_sae",
            lineage_relation="estimate_revision",
            # The publisher's lineage key is `<dataset>:<measure>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("dataset_id", "measure_id"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("dataset_id", "dataset_id"),
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("universe", "universe"),
                # "model-based annual estimate": what separates these rows
                # from the ACS survey estimates they resemble.
                ("estimate_method", "estimate_method"),
                ("value_source", "value_source"),
            ),
            uncertainty_expressions=(
                ("confidence_lower", "confidence_lower::TEXT"),
                ("confidence_upper", "confidence_upper::TEXT"),
                ("margin_of_error", "margin_of_error::TEXT"),
                # The margin as a percent of the estimate, as the ACS silver
                # transform derives it; no percentage for a zero estimate.
                (
                    "margin_of_error_pct",
                    "(margin_of_error / NULLIF(value, 0) * 100)::TEXT",
                ),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "estimate_year >= :year_from"),
                ("year_to", "estimate_year <= :year_to"),
            ),
            # One row per (metric, geography, year) in the latest view, and
            # the metric is pinned by every query.
            latest_order=("geo_id", "estimate_year"),
            released_order=("estimate_year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_DECENNIAL",
            latest_relation="gold_census_decennial.count_latest",
            released_relation="gold_census_decennial.count_revision",
            lineage_schema="gold_census_decennial",
            lineage_relation="count_revision",
            # The publisher's lineage key is `<dataset>:<variable>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("dataset_id", "variable_id"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("dataset_id", "dataset_id"),
                ("variable_id", "variable_id"),
                ("variable_label", "variable_label"),
                ("universe", "universe"),
                ("parent_variable", "parent_variable"),
                ("census_year", "census_year::TEXT"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "census_year >= :year_from"),
                ("year_to", "census_year <= :year_to"),
            ),
            # One row per (metric, geography) in the latest view: the count
            # describes Census Day alone.
            latest_order=("geo_id",),
            released_order=("geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CMS_LTC",
            latest_relation="gold_cms_ltc.area_latest",
            released_relation="gold_cms_ltc.area_revision",
            lineage_schema="gold_cms_ltc",
            lineage_relation="area_revision",
            # The publisher's lineage key is `<series>:<measure>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("series_id", "measure_id"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("series_id", "series_id"),
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                # What the figure is: residents on the facility's last
                # survey, or beds on its cost report.
                ("basis", "basis"),
                ("release_title", "release_title"),
                # A sum of CMS's facility figures, never an estimate.
                ("derivation", "derivation"),
                ("facility_count", "facility_count::TEXT"),
                ("unplaced_facility_count", "unplaced_facility_count::TEXT"),
                # What a county sum leaves out: facilities CMS places on no
                # county are in the state and national sums only.
                ("coverage_note", "coverage_note"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_year >= :year_from"),
                ("year_to", "period_year <= :year_to"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="NCES_IPEDS",
            latest_relation="gold_nces_ipeds.area_latest",
            released_relation="gold_nces_ipeds.area_revision",
            lineage_schema="gold_nces_ipeds",
            lineage_relation="area_revision",
            # The publisher's lineage key is `ipeds:<measure>`, the same text
            # the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id",),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="make_date(period_year, 1, 1)::TEXT",
            period_end_expression="make_date(period_year, 12, 31)::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                # What the figure is: housing capacity, or fall headcount,
                # as each institution reports it to IPEDS.
                ("basis", "basis"),
                ("file_stem", "file_stem"),
                # A sum of IPEDS's institution figures, never an estimate.
                ("derivation", "derivation"),
                ("institution_count", "institution_count::TEXT"),
                ("unplaced_institution_count", "unplaced_institution_count::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_year >= :year_from"),
                ("year_to", "period_year <= :year_to"),
            ),
            latest_order=("geo_id", "period_year"),
            released_order=("period_year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="HHS_HOSPITAL_CAPACITY",
            latest_relation="gold_hhs_hospital_capacity.area_latest",
            released_relation="gold_hhs_hospital_capacity.area_revision",
            lineage_schema="gold_hhs_hospital_capacity",
            lineage_relation="area_revision",
            # The publisher's lineage key is `hospital:<measure>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id",),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                # What the figure is: HHS's weekly average of the hospital's
                # daily reports.
                ("basis", "basis"),
                # A sum of HHS's facility figures, never an estimate.
                ("derivation", "derivation"),
                ("facility_count", "facility_count::TEXT"),
                ("reporting_facility_count", "reporting_facility_count::TEXT"),
                # Cells HHS suppressed (-999999) and cells the file omits:
                # the sum leaves both out.
                ("suppressed_count", "suppressed_count::TEXT"),
                ("missing_count", "missing_count::TEXT"),
                ("unplaced_facility_count", "unplaced_facility_count::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_start >= make_date(:year_from, 1, 1)"),
                ("year_to", "period_start <= make_date(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CDC_COVID_CASES",
            latest_relation="gold_cdc_covid_cases.area_latest",
            released_relation="gold_cdc_covid_cases.area_revision",
            lineage_schema="gold_cdc_covid_cases",
            lineage_relation="area_revision",
            # The publisher's lineage key is `covid:<measure>:<age>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id", "age_key"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("age_key", "age_key"),
                ("basis", "basis"),
                # A count of CDC's published case records, never an estimate.
                ("derivation", "derivation"),
                ("case_record_count", "case_record_count::TEXT"),
                # Records CDC published without a county of the shared
                # geography: in state and national counts only.
                ("unplaced_record_count", "unplaced_record_count::TEXT"),
                ("coverage_note", "coverage_note"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_start >= make_date(:year_from, 1, 1)"),
                ("year_to", "period_start <= make_date(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CDC_ILINET",
            latest_relation="gold_cdc_ilinet.area_latest",
            released_relation="gold_cdc_ilinet.area_revision",
            lineage_schema="gold_cdc_ilinet",
            lineage_relation="area_revision",
            # The publisher's lineage key is `ilinet:<measure>`, the same text
            # the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id",),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("basis", "basis"),
                ("mmwr_year", "mmwr_year::TEXT"),
                ("mmwr_week", "mmwr_week::TEXT"),
                ("source_region", "source_region"),
                # CDC's own text: X where it does not publish the figure.
                ("value_source", "value_source"),
                ("jurisdiction_note", "jurisdiction_note"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_start >= make_date(:year_from, 1, 1)"),
                ("year_to", "period_start <= make_date(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="VEHICLE_REGISTRATIONS",
            latest_relation="gold_vehicle_registrations.registration_latest",
            released_relation="gold_vehicle_registrations.registration_revision",
            lineage_schema="gold_vehicle_registrations",
            lineage_relation="registration_revision",
            # The publisher's lineage key is `wisdot_rpt28:<type>` or
            # `fhwa_mv1:<class>:<ownership>`, the text the relations carry as
            # `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure_id",),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("basis", "basis"),
                ("publisher", "publisher"),
                ("data_year", "data_year::TEXT"),
                ("source_area", "source_area"),
                # The publisher's own cell text: blank or a dash where none.
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_start >= make_date(:year_from, 1, 1)"),
                ("year_to", "period_start <= make_date(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="RELIGION_CENSUS",
            latest_relation="gold_religion_census.observation_latest",
            released_relation="gold_religion_census.observation_revision",
            lineage_schema="gold_religion_census",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `religion:<measure>:<all|group>`,
            # the same text the relations carry as `metric_key`. Only studies
            # whose publisher allows serving reach these relations.
            lineage_key_column="metric_key",
            lineage_key_columns=("metric_family", "measure_id", "metric_scope"),
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                ("basis", "basis"),
                ("study_year", "study_year::TEXT"),
                ("study_key", "study_key"),
                ("study_title", "study_title"),
                ("publisher", "publisher"),
                # Each study's own group codes and names: a group's series
                # across studies is not joined, only the all-groups total.
                ("group_key", "group_key"),
                ("group_label", "group_label"),
                ("group_kind", "group_kind"),
                ("group_note", "group_note"),
                ("denomination_code", "denomination_code"),
                # Which bodies took part in the study: its coverage limits.
                ("coverage_note", "coverage_note"),
                ("source_area", "source_area"),
                ("area_name", "area_name"),
                ("geography_status", "geography_status"),
                # The study's own cell text and variable or column.
                ("value_source", "value_source"),
                ("source_variable", "source_variable"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "period_start >= make_date(:year_from, 1, 1)"),
                ("year_to", "period_start <= make_date(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "period_start", "group_key"),
            released_order=(
                "period_start",
                "geo_id",
                "group_key",
                "retrieved_at",
                "capture_id",
            ),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="IRS_MIGRATION",
            latest_relation="gold_irs_migration.total_observation_latest",
            released_relation="gold_irs_migration.total_observation_revision",
            lineage_schema="gold_irs_migration",
            lineage_relation="total_observation_revision",
            # The publisher's lineage key is `<direction>:<category>:<measure>`,
            # the same text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # SOI names no release; the identity is the read.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("direction", "direction"),
                ("category", "category"),
                ("measure", "measure"),
                # SOI's own label for the pair of filing years: `2022-2023`.
                ("year_pair", "year_pair"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "period_start"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="IRS_SOI",
            latest_relation="gold_irs_soi.observation_latest",
            released_relation="gold_irs_soi.observation_revision",
            lineage_schema="gold_irs_soi",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<measure>` for all returns and
            # `<measure>:<agi band>` for one band, the text the relations
            # carry (and the fact stores) as `metric_key`.
            lineage_key_column="metric_key",
            # SOI names no release; the identity is the read.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("measure_label", "measure_label"),
                # SOI's item code: `A06500` is income tax after credits.
                ("soi_column", "soi_column"),
                ("agi_band", "agi_band"),
                ("band_label", "band_label"),
                # `county` (the county files, which also hold each state's
                # total) or `state` (Historic Table 2).
                ("product", "product"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "tax_year >= :year_from"),
                ("year_to", "tax_year <= :year_to"),
            ),
            # One row per (metric, geography, tax year) in the latest view,
            # and the metric is pinned by every query.
            latest_order=("geo_id", "tax_year"),
            released_order=("tax_year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="EIA",
            latest_relation="gold_eia.observation_latest",
            released_relation="gold_eia.observation_revision",
            lineage_schema="gold_eia",
            lineage_relation="observation_revision",
            # One metric per grade, keyed by EIA's product code (`EIA:EPMR`
            # regular), across every area EIA publishes it for
            # (grocery-and-gasoline-prices).
            lineage_key_column="metric_key",
            # EIA publishes no release identity: a read is the day it was
            # retrieved, and a revised week is a second reading.
            release_expression="release_key",
            release_order_expression="release_date",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("product", "product"),
                ("grade", "grade"),
                # EIA's own series id and area code and name: a PADD or a
                # city is EIA's area, not a CBSA.
                ("series_id", "series_id"),
                ("duoarea", "duoarea"),
                ("area_name", "area_name"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "week_start >= MAKE_DATE(:year_from, 1, 1)"),
                ("year_to", "week_start <= MAKE_DATE(:year_to, 12, 31)"),
            ),
            latest_order=("geo_id", "week_start"),
            released_order=(
                "week_start",
                "geo_id",
                "release_date",
                "retrieved_at",
                "capture_id",
            ),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="AHRQ_MEPS_IC",
            latest_relation="gold_ahrq_meps_ic.observation_latest",
            released_relation="gold_ahrq_meps_ic.observation_revision",
            lineage_schema="gold_ahrq_meps_ic",
            lineage_relation="observation_revision",
            # What private-sector employers' health plans cost, by state and
            # for the nation (health-insurance-premiums).
            lineage_key_column="metric_key",
            # AHRQ names no release for a replaced file; the read orders them.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                # The standard error AHRQ states for the estimate.
                ("standard_error", "standard_error::TEXT"),
                # Why there is no figure (`suppressed`, `not_shown_separately`),
                # and AHRQ's mark on one below its reliability standard.
                ("missing_reason", "missing_reason"),
                ("footnote", "footnote"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CDC_INJURY_DEATHS",
            latest_relation="gold_cdc_injury_deaths.observation_latest",
            released_relation="gold_cdc_injury_deaths.observation_revision",
            lineage_schema="gold_cdc_injury_deaths",
            lineage_relation="observation_revision",
            # Suicide, homicide and firearm deaths by county, state and nation
            # (CDC Mapping Injury, Overdose, and Violence).
            lineage_key_column="metric_key",
            # CDC names no release; the read orders them.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                # `year`, `month` (nation only) or `trailing_12_months`.
                ("period_type", "period_type"),
                ("period_label", "period_label"),
                # Why there is no figure: `suppressed` (1-9), `range_only`,
                # `modeled` (a model's rate, not shown) or `unstable`.
                ("missing_reason", "missing_reason"),
                ("value_source", "value_source"),
                ("data_as_of", "data_as_of::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "period_start", "period_end"),
            released_order=("period_start", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="BLS_ATUS",
            latest_relation="gold_bls_atus.observation_latest",
            released_relation="gold_bls_atus.observation_revision",
            lineage_schema="gold_bls_atus",
            lineage_relation="observation_revision",
            # How people spend the day and who they spend it with, national
            # annual estimates (american-time-use).
            lineage_key_column="metric_key",
            # BLS names no release for a revised estimate; the read orders them.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                # What the series measures, as BLS's catalog names it.
                ("activity", "activity"),
                ("sex", "sex"),
                ("age", "age"),
                ("labor_force_status", "labor_force_status"),
                ("household_children", "household_children"),
                ("days", "days"),
                # Why there is no figure (`not_published`), with BLS's footnote.
                ("missing_reason", "missing_reason"),
                ("footnote", "footnote"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="NYFED_HHDC",
            latest_relation="gold_nyfed_hhdc.observation_latest",
            released_relation="gold_nyfed_hhdc.observation_revision",
            lineage_schema="gold_nyfed_hhdc",
            lineage_relation="observation_revision",
            # What households owe and how much of it is late: the nation each
            # quarter and every state's fourth quarter (household-debt).
            lineage_key_column="metric_key",
            # A newer report restates history; the read orders the captures.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("quarter", "quarter::TEXT"),
                # `report` (the quarterly report) or `state` (the state tables).
                ("file_scope", "file_scope"),
                ("missing_reason", "missing_reason"),
                ("value_source", "value_source"),
                # The source line and notice the New York Fed's terms require.
                ("attribution", "attribution"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year", "quarter"),
            released_order=("year", "quarter", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CMS_MARKETPLACE",
            latest_relation="gold_cms_marketplace.observation_latest",
            released_relation="gold_cms_marketplace.observation_revision",
            lineage_schema="gold_cms_marketplace",
            lineage_relation="observation_revision",
            # One metric per figure and age (`lowest_silver_premium:age_40`),
            # listed premiums for counties only; what open enrollment buyers
            # paid also for states and the nation (health-insurance-premiums).
            lineage_key_column="metric_key",
            # CMS names no release for a corrected file; the read orders them.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure_id", "measure_id"),
                ("age", "age::TEXT"),
                ("plan_year", "plan_year::TEXT"),
                # The plan the figure is read from; empty for a count.
                ("plan_id", "plan_id"),
                ("plan_name", "plan_name"),
                ("issuer_name", "issuer_name"),
                ("metal_level", "metal_level"),
                # Why there is no figure (`no_plan_listed`, `suppressed`), and a
                # note on it (a separate prescription deductible, a state's own
                # exchange).
                ("missing_reason", "missing_reason"),
                ("footnote", "footnote"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="DOL_CHILDCARE",
            latest_relation="gold_dol_childcare.observation_latest",
            released_relation="gold_dol_childcare.observation_revision",
            lineage_schema="gold_dol_childcare",
            lineage_relation="observation_revision",
            # One metric per type of care and age group (`center_infant`),
            # published for counties only (county-childcare-prices).
            lineage_key_column="metric_key",
            # The release is the workbook's name (`ndcp2022`); a price a later
            # read repeats is not stored again, so retrieval orders the rest.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("care_type", "care_type"),
                ("age_group", "age_group"),
                # Whether the Women's Bureau imputed the price, and which of
                # its five imputations (`00001`: a year between surveys).
                ("imputed", "imputed::TEXT"),
                ("imputation_code", "imputation_code"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                _STATE_OF_GEO_ID_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_CBP",
            latest_relation="gold_census_cbp.observation_latest",
            released_relation="gold_census_cbp.observation_revision",
            lineage_schema="gold_census_cbp",
            lineage_relation="observation_revision",
            # The publisher's lineage key is `<measure>:<sector>`, the same
            # text the relations carry as `metric_key`.
            lineage_key_column="metric_key",
            lineage_key_columns=("measure", "naics_key"),
            # The files name no release; the identity is the read.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "measure"),
                ("naics_key", "naics_key"),
                ("naics_label", "naics_label"),
                # "employer establishments ... excludes the self-employed":
                # what keeps a CBP count from being read as all employment.
                ("observation_basis", "observation_basis"),
                # The employment-size range of a withheld cell, through 2017.
                ("employment_range", "employment_range"),
                ("value_source", "value_source"),
            ),
            # The Bureau's noise flag: G under 2%, H 2 to under 5%, J 5% or more.
            uncertainty_expressions=(("noise_flag", "noise_flag"),),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "retrieved_at", "capture_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="CENSUS_LODES",
            latest_relation="gold_census_lodes.observation_latest",
            released_relation="gold_census_lodes.observation_revision",
            lineage_schema="gold_census_lodes",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # The state's data vintage, `YYYYMMDD_HHMM`, which sorts as text.
            release_expression="release_key",
            release_order_expression="release_key",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "measure"),
                # "summed from census blocks by this warehouse ... a protected
                # estimate": what keeps a LODES count from being read as a
                # published county figure.
                ("observation_basis", "observation_basis"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="EPA_AQS",
            latest_relation="gold_epa_aqs.observation_latest",
            released_relation="gold_epa_aqs.observation_revision",
            lineage_schema="gold_epa_aqs",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `AirData <year> read <time>`: EPA names no release, so the read
            # distinguishes a regenerated file; ordered by publication.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "the highest value among the county's monitors with a
                # complete year ... not an EPA design value".
                ("observation_basis", "observation_basis"),
                # Which monitor it is, how many complete monitors there were,
                # and that monitor's certification.
                ("highest_monitor", "highest_monitor"),
                ("complete_monitors", "complete_monitors::TEXT"),
                ("certification", "certification"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="NOAA_NORMALS",
            latest_relation="gold_noaa_normals.observation_latest",
            released_relation="gold_noaa_normals.observation_revision",
            lineage_schema="gold_noaa_normals",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `Normals 1991-2020 <archive version> read <time>`: one period,
            # and NCEI names a new archive for a new version.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "a 30-year normal, not the value of any one year ... the
                # unweighted mean of the stations it places inside the county".
                ("observation_basis", "observation_basis"),
                # Which stations, how many, and the county boundary vintage
                # they were placed with.
                ("station_ids", "station_ids"),
                ("station_count", "station_count::TEXT"),
                ("boundary_vintage", "boundary_vintage::TEXT"),
                # The calendar month of a monthly normal (1 to 12); absent
                # for an annual one.
                ("month", "month::TEXT"),
                # Stations placed on the county as the nearest county
                # boundary within 1,000 m, with their distances; absent when
                # every station is inside the boundary.
                ("placement_note", "placement_note"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year", "month"),
            released_order=("year", "month", "geo_id", "release_key", "run_id"),
            analysis_restriction=(
                "NOAA climate normals are 30-year averages (1991-2020), not "
                "values of any one year, so a year-aligned analysis would pair "
                "them with other sources' annual values; query /observations "
                "instead"
            ),
        ),
        ObservationDispatch(
            source_code="TREASURY_MTS",
            latest_relation="gold_treasury_mts.observation_latest",
            released_relation="gold_treasury_mts.observation_revision",
            lineage_schema="gold_treasury_mts",
            lineage_relation="observation_revision",
            # One metric per Monthly Treasury Statement Table 9 line
            # (`outlays_national_defense`), for the nation only
            # (WHERE_PUBLIC_MONEY_GOES_PLAN slice 3).
            lineage_key_column="metric_key",
            # `MTS <statement month> read <date>`: a restated statement read
            # again is a second reading of the same fiscal year.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "the September statement's fiscal-year-to-date column ...
                # never a sum of months".
                ("observation_basis", "observation_basis"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_restriction=(
                "Monthly Treasury Statement totals are federal fiscal years "
                "(October to September) for the nation only, so a year-aligned "
                "analysis would pair them with other sources' calendar years; "
                "query /observations instead"
            ),
        ),
        ObservationDispatch(
            source_code="USASPENDING",
            latest_relation="gold_usaspending.observation_latest",
            released_relation="gold_usaspending.observation_revision",
            lineage_schema="gold_usaspending",
            lineage_relation="observation_revision",
            # All federal award obligations and each award type group by
            # place of performance, for states and counties
            # (WHERE_PUBLIC_MONEY_GOES_PLAN slice 4).
            lineage_key_column="metric_key",
            # `USAspending FY<year> read <date>`: agencies keep reporting a
            # year, so a later read of it is a second reading.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "Recorded where the awarded work is performed ... never add
                # the two."
                ("observation_basis", "observation_basis"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_restriction=(
                "USAspending obligations are federal fiscal years (October to "
                "September) recorded by place of performance, so a year-aligned "
                "analysis would pair them with other sources' calendar years and "
                "read them as where the money was felt; query /observations instead"
            ),
        ),
        ObservationDispatch(
            source_code="NOAA_CLIMDIV",
            latest_relation="gold_noaa_climdiv.observation_latest",
            released_relation="gold_noaa_climdiv.observation_revision",
            lineage_schema="gold_noaa_climdiv",
            lineage_relation="observation_revision",
            # One metric per nClimDiv element (`monthly_precipitation_total`),
            # for counties only (WEATHER_AND_DISASTER_HISTORY_PLAN slice 2).
            lineage_key_column="metric_key",
            # `nClimDiv <file name>`: NCEI stamps each monthly release in the
            # file name, and a revised month is a second reading.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "the value NCEI publishes for the county and calendar month,
                # an area-weighted average of its 5 km nClimGrid grid".
                ("observation_basis", "observation_basis"),
                # The calendar month (1 to 12) and the value as NCEI wrote it.
                ("month", "month::TEXT"),
                ("value_source", "value_source"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year", "month"),
            released_order=("year", "month", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="NOAA_STORM_EVENTS",
            latest_relation="gold_noaa_storm_events.observation_latest",
            released_relation="gold_noaa_storm_events.observation_revision",
            lineage_schema="gold_noaa_storm_events",
            lineage_relation="observation_revision",
            # One count metric per NCEI event type (`storm_events_tornado`),
            # all types, and six impact sums, for counties, states and the
            # nation (WEATHER_AND_DISASTER_HISTORY_PLAN slice 1).
            lineage_key_column="metric_key",
            # `Storm Events <file name>`: NCEI stamps each yearly file with
            # the day it created it; a restamped year is a new reading.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # How events were counted and which types each era records.
                ("observation_basis", "observation_basis"),
                ("event_type", "event_type"),
                # Events counted, and how many were reported for the county
                # itself and how many for a forecast zone covering it.
                ("events_counted", "events_counted::TEXT"),
                ("county_reported", "county_reported::TEXT"),
                ("zone_reported", "zone_reported::TEXT"),
                # Set while NCEI is still adding events for the year.
                ("coverage_note", "coverage_note"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="FCC_BDC",
            latest_relation="gold_fcc_bdc.observation_latest",
            released_relation="gold_fcc_bdc.observation_revision",
            lineage_schema="gold_fcc_bdc",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `BDC <as-of> rev <revision> read <time>`: the FCC republishes a
            # vintage under a new revision date; ordered by publication.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "what providers report they could serve, not what households
                # subscribe to and not a measured speed".
                ("observation_basis", "observation_basis"),
                # The vintage, the FCC's revision date, and the shares'
                # denominator.
                ("as_of_date", "as_of_date"),
                ("revision", "revision"),
                ("residential_units", "total_units::TEXT"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="FEMA_NRI",
            latest_relation="gold_fema_nri.observation_latest",
            released_relation="gold_fema_nri.observation_revision",
            lineage_schema="gold_fema_nri",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # The NRI version ("December 2025") or the OpenFEMA refresh read;
            # releases are ordered by when the warehouse published them.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "a modelled estimate for planning, not a measurement", or
                # how a declaration count was counted, with FEMA's notice.
                ("observation_basis", "observation_basis"),
                # FEMA's rating for the hazard, why a value is absent, and the
                # declarations a count is made of.
                ("rating", "rating"),
                ("missing_reason", "missing_reason"),
                ("declarations", "declarations"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="ELECTIONS",
            latest_relation="gold_elections.observation_latest",
            released_relation="gold_elections.observation_revision",
            lineage_schema="gold_elections",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # The MEDSL file read ("MEDSL countypres_2000-2024.csv"); releases
            # are ordered by when the warehouse published them.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # How the share or margin is counted (ADR-0014).
                ("observation_basis", "observation_basis"),
                ("missing_reason", "missing_reason"),
                ("leading_party", "leading_party_code"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="FHFA_HPI",
            latest_relation="gold_fhfa_hpi.observation_latest",
            released_relation="gold_fhfa_hpi.observation_revision",
            lineage_schema="gold_fhfa_hpi",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # The workbook's own "Last updated" date, `YYYY-MM-DD`, which
            # sorts as text; a second file of the same date gains `.2`.
            release_expression="release_key",
            release_order_expression="release_key",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "measure"),
                # "a repeat-sales index ... not a price level", with FHFA's
                # required notice.
                ("observation_basis", "observation_basis"),
                # Why a value is absent: provider_missing,
                # first_recorded_year or prior_year_missing.
                ("missing_reason", "missing_reason"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="HUD_FMR_IL",
            latest_relation="gold_hud_fmr_il.observation_latest",
            released_relation="gold_hud_fmr_il.observation_revision",
            lineage_schema="gold_hud_fmr_il",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `FY2026` or `FY2026-revised`; the revised edition sorts after
            # the original it reissued.
            release_expression="release_key",
            release_order_expression="release_key",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "measure"),
                # "an area value repeated for each county, not a county
                # estimate": what keeps an FMR from being read as this
                # county's rent.
                ("observation_basis", "observation_basis"),
                # The HUD FMR or income-limit area whose value this is.
                ("hud_area_code", "hud_area_code"),
                ("hud_area_name", "hud_area_name"),
                # When the edition took effect, and which edition it is.
                ("effective_date", "effective_date::TEXT"),
                ("edition", "edition"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="NCES_CCD",
            latest_relation="gold_nces_ccd.observation_latest",
            released_relation="gold_nces_ccd.observation_revision",
            lineage_schema="gold_nces_ccd",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `CCD <school year> v<release> read <time>`: NCES names the
            # release in the file name; ordered by release, then publication.
            release_expression="release_key",
            release_order_expression="published_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "metric_key"),
                # "the sum over the public schools that NCES's EDGE geocode
                # file places in the county ... counting only values NCES
                # flags Reported".
                ("observation_basis", "observation_basis"),
                ("school_year", "school_year"),
                # How many placed schools had a value and how many had none,
                # so a partial sum is never silent.
                ("schools_with_value", "schools_with_value::TEXT"),
                ("schools_without_value", "schools_without_value::TEXT"),
                ("completeness", "completeness"),
                ("ccd_file", "ccd_file"),
                ("geocode_file", "geocode_file"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_ready=True,
        ),
        ObservationDispatch(
            source_code="USDA_ERS",
            latest_relation="gold_usda_ers.observation_latest",
            released_relation="gold_usda_ers.observation_revision",
            lineage_schema="gold_usda_ers",
            lineage_relation="observation_revision",
            # The publisher's lineage key is the measure, the same text the
            # relations carry as `metric_key`.
            lineage_key_column="metric_key",
            # `<product>:<edition>:<read time>`: ERS replaces files in place
            # and names no release, so the read distinguishes a replacement.
            release_expression="release_key",
            release_order_expression="retrieved_at",
            period_start_expression="period_start::TEXT",
            period_end_expression="period_end::TEXT",
            geo_level_expression=_GRAIN_OF_GEO_TYPE,
            value_status_column="value_status",
            unit_expression="unit",
            dimension_expressions=(
                ("measure", "measure"),
                # "a code, not a quantity ... not comparable to earlier
                # editions", with ERS's credit.
                ("observation_basis", "observation_basis"),
                # ERS's label for a code (RUCC), and why a value is absent.
                ("code_label", "code_label"),
                ("missing_reason", "missing_reason"),
                ("edition", "edition"),
            ),
            source_record_id_column="source_record_id",
            capture_id_column="capture_id",
            filter_conditions=(
                _GEO_ID_FILTER,
                _GEO_TYPE_GRAIN_FILTER,
                ("year_from", "year >= :year_from"),
                ("year_to", "year <= :year_to"),
            ),
            latest_order=("geo_id", "year"),
            released_order=("year", "geo_id", "release_key", "run_id"),
            analysis_restriction=(
                "USDA ERS publishes county classifications -- rural-urban codes "
                "and typology flags -- that an aligned analysis would average or "
                "correlate as if they were quantities; query /observations instead"
            ),
        ),
    )
}


def ranking_tie_break(order: tuple[str, ...]) -> str:
    """A declared total order, as the tail of a reduction's ``ORDER BY``.

    ``ROW_NUMBER()`` assigns 1 to *some* row of each tie group and SQL does
    not say which, so a reduction that ranks only on the period (or only on
    the release) answers a published row that can change between two
    identical requests -- a different plan, a re-clustered relation -- with
    no publication in between. Appending the order the entry already
    declares closes the group: it is the relation's own unique-index key, so
    no two rows can tie on the whole list.

    The order is appended verbatim rather than pruned against what the
    ranking expression already decided. A column that is constant inside a
    tie group contributes nothing to the result, and deriving the tail from
    the declaration keeps the registry the one place a source's order is
    written down -- pruning would need this module to parse the expressions
    it hands to SQL.

    Empty for an entry that declares no order, which leaves the ranking
    exactly as it was rather than inventing one (API-083).
    """
    return "".join(f", {column}" for column in order)


def observation_dispatch(source_code: str) -> ObservationDispatch:
    """Return the reviewed dispatch entry for ``source_code``.

    Raises rather than guessing: a metric whose source has no reviewed entry
    is not servable through the neutral observation resource, and the caller
    owns saying so explicitly.
    """
    try:
        return OBSERVATION_DISPATCH[source_code]
    except KeyError as error:
        raise UnknownObservationDispatch(
            f"no reviewed observation dispatch for source '{source_code}'"
        ) from error


#: Every relation the observation endpoints may read, for the privilege and
#: allowlist assertions. A relation absent from this set must never appear in a
#: generated query.
ALLOWED_OBSERVATION_RELATIONS: frozenset[str] = (
    frozenset(
        relation
        for contract in SERVING_CONTRACTS.values()
        for relation in (contract.latest_relation, contract.history_relation)
    )
    | frozenset(
        relation
        for dispatch in OBSERVATION_DISPATCH.values()
        for relation in (dispatch.latest_relation, dispatch.released_relation)
    )
    | frozenset(
        dispatch.calendar_relation
        for dispatch in OBSERVATION_DISPATCH.values()
        if dispatch.calendar_relation is not None
    )
)


class UnknownServingContract(KeyError):
    """Raised when code asks for a source that the registry does not publish."""


def serving_contract(route_segment: str) -> ServingContract:
    """Return the reviewed contract for ``route_segment``.

    Raises rather than falling back. A missing contract means the registry and
    the routes disagree, and answering from whichever relation happens to look
    similar is how a response ends up describing a source it did not come from.
    """
    try:
        return SERVING_CONTRACTS[route_segment.lower()]
    except KeyError as error:
        raise UnknownServingContract(
            f"no reviewed serving contract for source route '{route_segment}'"
        ) from error


def registered_route_segments() -> tuple[str, ...]:
    """Route segments with a serving contract, in registration order."""
    return tuple(SERVING_CONTRACTS)


# ---------------------------------------------------------------------------
# Discovery capabilities (API-003, extended by API-004)
# ---------------------------------------------------------------------------

#: Version-relative paths of the neutral routes that answer for every source
#: with a dispatch entry: the registry-dispatched observation resource and its
#: release and period listings (API-004, API-160).
DISPATCH_NEUTRAL_PATHS: tuple[str, ...] = (
    "/observations",
    "/observations/periods",
    "/observations/releases",
)

#: Version-relative paths of the aligned analysis routes (API-005). They
#: answer only for ``analysis_ready`` dispatch entries; a stratified source
#: gets a preflight explanation instead of a silently collapsed number.
#:
#: ``/comparison/correlation`` and ``/comparison/matrix`` belong here for the
#: same reason the two routes beside them do: both refuse an incomparable
#: pair with the rules ``/comparison`` refuses it by, and both reduce each
#: side to one value per geography, which is the reduction ``analysis_ready``
#: governs. They were served and declared for nobody, so a client discovering
#: the API could not learn they exist -- and the workbench, which calls both,
#: inferred them from ``/comparison/preflight`` being declared instead. An
#: inference is not a contract: restricting either route for one source would
#: have left the workbench offering it, and the empty answer would have
#: reached the reader as a blank panel (API-138).
ANALYSIS_NEUTRAL_PATHS: tuple[str, ...] = (
    "/comparison",
    "/comparison/correlation",
    "/comparison/matrix",
    "/comparison/preflight",
    "/distribution/bins",
)

#: Paths answered for an analysis-ready source that is not published into the
#: legacy cross-source union views (Census PEP).
DISPATCH_ANALYSIS_PATHS: tuple[str, ...] = (
    DISPATCH_NEUTRAL_PATHS + ANALYSIS_NEUTRAL_PATHS
)

#: Paths answered for the three sources also published into the cross-source
#: ``gold.*`` union views, which back the MVP-shaped latest/timeseries pair.
#: That pair is a permanent ``v1`` resource (ADR-0002, 2026-09-16 amendment):
#: API-008 retired the unversioned prefix aliases, not these routes, and
#: nothing here is waiting to be retired.
UNION_NEUTRAL_PATHS: tuple[str, ...] = DISPATCH_ANALYSIS_PATHS + (
    "/observations/latest",
    "/observations/timeseries",
)


@dataclass(frozen=True)
class SourceDiscovery:
    """What one completed source's API surface looks like to a discovering client.

    This is the reviewed answer to the API-001 coverage matrix: the catalog
    advertised seven sources while the neutral routes served three, and a
    client had no way to learn which was which. Each entry names the route
    segment the source's own observation routes live under (``None`` when the
    source has none -- FBI UCR, whose observation surface is the neutral
    resource), lists the exact neutral paths that can answer for it, and lists
    the provider dataset/product identities its routes accept.

    API-004 closed the gap with registry dispatch: every source's metrics are
    servable through ``/observations`` and its period/release listings, so
    ``served_by_neutral_routes`` is true for all seven. API-005 added the
    aligned analysis paths for every ``analysis_ready`` dispatch entry. The
    paths are declared exactly -- not by prefix -- because the legacy
    ``/observations/latest``/``timeseries`` pair still reads the three-source
    union views, and the analysis routes decline the stratified sources by
    declared policy; advertising either for a source it cannot answer would
    recreate the silent empty page this registry exists to prevent.
    """

    #: The glossary's ``source_code``.
    source_code: str
    #: Human-readable name, aligned with what the source publishes.
    display_name: str
    #: URL segment of the source-specific routes, ``None`` when none exist.
    route_segment: str | None
    #: Version-relative neutral route paths that can answer for this source.
    neutral_paths: tuple[str, ...]
    #: Registered provider dataset/product identities the source-specific
    #: routes accept as filters. Empty when dataset identity is embedded in the
    #: metric itself rather than accepted as a separate filter.
    dataset_provider: Callable[[], tuple[str, ...]] = tuple

    @property
    def served_by_neutral_routes(self) -> bool:
        """True when at least one neutral route answers for this source."""
        return bool(self.neutral_paths)

    def registered_datasets(self) -> tuple[str, ...]:
        """Read the registered dataset identities at call time.

        Reading through the source registries rather than copying their values
        keeps this declaration from drifting when a product is enabled or
        retired; it is the same pattern the CDC router already uses for its
        dataset filter validation.
        """
        return tuple(self.dataset_provider())


def _cdc_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.cdc.registry import enabled_assets

    return tuple(asset.asset_id for asset in enabled_assets())


def _nass_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.usda_nass.registry import enabled_products

    return tuple(product.product_id for product in enabled_products())


def _qcew_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.bls_qcew.registry import INDUSTRIES

    return tuple(industry.code for industry in INDUSTRIES)


def _sae_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.census_saipe_sahie.registry import DATASETS

    return tuple(dataset.dataset_id for dataset in DATASETS)


def _decennial_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.census_decennial.registry import DATASETS

    return tuple(dataset.dataset_id for dataset in DATASETS)


def _nces_ipeds_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.nces_ipeds.registry import COMPONENTS

    return tuple(component.component_id for component in COMPONENTS)


def _hhs_hospital_capacity_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.hhs_hospital_capacity.config import DATASET_ID

    return (DATASET_ID,)


def _cdc_ilinet_datasets() -> tuple[str, ...]:
    return ("fluview_ilinet",)


def _vehicle_registrations_datasets() -> tuple[str, ...]:
    return ("wisdot_rpt28", "fhwa_mv1")


def _religion_census_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.religion_census.registry import STUDIES

    return tuple(study.study_key for study in STUDIES)


def _cdc_covid_cases_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.cdc_covid_cases.config import DATASET_ID

    return (DATASET_ID,)


def _cms_ltc_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.cms_ltc.registry import SERIES

    return tuple(series.series_id for series in SERIES)


def _govfin_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.census_govfin.registry import DATASET_IDS

    return DATASET_IDS


def _fbi_datasets() -> tuple[str, ...]:
    from data_ingestion_toolbox.fbi_ucr.registry import enabled_products

    return tuple(product.product_id for product in enabled_products())


#: Every completed source, keyed by glossary source code, in the order the
#: capability resource serves them. The four sources with a ServingContract
#: derive their identity from it so the two declarations cannot disagree.
SOURCE_DISCOVERY: dict[str, SourceDiscovery] = {
    entry.source_code: entry
    for entry in (
        SourceDiscovery(
            source_code=SERVING_CONTRACTS["bls"].source_code,
            display_name=SERVING_CONTRACTS["bls"].display_name,
            route_segment="bls",
            neutral_paths=UNION_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code=SERVING_CONTRACTS["census"].source_code,
            display_name=SERVING_CONTRACTS["census"].display_name,
            route_segment="census",
            neutral_paths=UNION_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="CDC",
            display_name="Centers for Disease Control and Prevention",
            route_segment="cdc",
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
            dataset_provider=_cdc_datasets,
        ),
        SourceDiscovery(
            source_code="IRS_MIGRATION",
            display_name="IRS Statistics of Income county-to-county migration",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="IRS_SOI",
            display_name="IRS Statistics of Income county and state income",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code=SERVING_CONTRACTS["pep"].source_code,
            display_name=SERVING_CONTRACTS["pep"].display_name,
            route_segment="pep",
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="CENSUS_BPS",
            display_name="Census Bureau Building Permits Survey",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="FBI_UCR",
            display_name=(
                "Federal Bureau of Investigation Uniform Crime Reporting Program"
            ),
            route_segment=None,
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
            dataset_provider=_fbi_datasets,
        ),
        SourceDiscovery(
            source_code="CENSUS_GOVFIN",
            display_name="Census Bureau State and Local Government Finances",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_govfin_datasets,
        ),
        SourceDiscovery(
            source_code="CENSUS_SAIPE_SAHIE",
            display_name=(
                "Census Bureau Small Area Income and Poverty Estimates and "
                "Small Area Health Insurance Estimates"
            ),
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_sae_datasets,
        ),
        SourceDiscovery(
            source_code="CENSUS_DECENNIAL",
            display_name="Census Bureau 2020 Decennial Census",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_decennial_datasets,
        ),
        SourceDiscovery(
            source_code="CMS_LTC",
            display_name=(
                "Centers for Medicare & Medicaid Services long-term care facility "
                "characteristics and skilled nursing facility cost reports"
            ),
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_cms_ltc_datasets,
        ),
        SourceDiscovery(
            source_code="NCES_IPEDS",
            display_name=(
                "National Center for Education Statistics IPEDS college housing "
                "capacity and fall enrolment"
            ),
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_nces_ipeds_datasets,
        ),
        SourceDiscovery(
            source_code="HHS_HOSPITAL_CAPACITY",
            display_name=(
                "HHS COVID-19 reported patient impact and hospital capacity by facility"
            ),
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_hhs_hospital_capacity_datasets,
        ),
        SourceDiscovery(
            source_code="CDC_COVID_CASES",
            display_name="CDC COVID-19 case surveillance record counts by county",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_cdc_covid_cases_datasets,
        ),
        SourceDiscovery(
            source_code="CDC_ILINET",
            display_name="CDC FluView ILINet weekly influenza-like illness",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_cdc_ilinet_datasets,
        ),
        SourceDiscovery(
            source_code="VEHICLE_REGISTRATIONS",
            display_name="Registered vehicles by type (WisDOT Report 28, FHWA MV-1)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_vehicle_registrations_datasets,
        ),
        SourceDiscovery(
            source_code="RELIGION_CENSUS",
            display_name="Religious congregations and membership studies (1952-2020)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_religion_census_datasets,
        ),
        SourceDiscovery(
            source_code=SERVING_CONTRACTS["fred"].source_code,
            display_name=SERVING_CONTRACTS["fred"].display_name,
            route_segment="fred",
            neutral_paths=UNION_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="USDA_ERS",
            display_name="USDA Economic Research Service county classifications and Food Environment Atlas",
            route_segment=None,
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="NCES_CCD",
            display_name="NCES Common Core of Data (public schools)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="AHRQ_MEPS_IC",
            display_name="Employer health premiums (AHRQ, MEPS Insurance Component)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="BLS_ATUS",
            display_name="How people spend the day (BLS, American Time Use Survey)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="NYFED_HHDC",
            display_name="Household debt and delinquency (New York Fed Consumer Credit Panel / Equifax)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="CDC_INJURY_DEATHS",
            display_name="Suicide, homicide and firearm injury deaths (CDC)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="CMS_MARKETPLACE",
            display_name="Marketplace health plan premiums and enrollment (CMS)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="DOL_CHILDCARE",
            display_name="DOL Women's Bureau National Database of Childcare Prices",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="HUD_FMR_IL",
            display_name="HUD Fair Market Rents and Section 8 Income Limits",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="FHFA_HPI",
            display_name="Federal Housing Finance Agency House Price Index",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="ELECTIONS",
            display_name="Election Results and Seat Holders",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="FEMA_NRI",
            display_name="FEMA National Risk Index and Disaster Declarations",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="FCC_BDC",
            display_name="FCC National Broadband Map (fixed broadband availability)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="EPA_AQS",
            display_name="EPA Air Quality System (AirData annual monitor files)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="CENSUS_LODES",
            display_name="Census Bureau LEHD Origin-Destination Employment Statistics",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="CENSUS_CBP",
            display_name="Census Bureau County Business Patterns",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="BLS_QCEW",
            display_name="Bureau of Labor Statistics Quarterly Census of Employment and Wages",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
            dataset_provider=_qcew_datasets,
        ),
        SourceDiscovery(
            source_code="BEA",
            display_name="Bureau of Economic Analysis regional economic accounts",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="EIA",
            display_name="U.S. Energy Information Administration retail gasoline prices",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="NOAA_NORMALS",
            display_name="NOAA U.S. Climate Normals 1991-2020",
            route_segment=None,
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="TREASURY_MTS",
            display_name="Monthly Treasury Statement: federal receipts and outlays by function",
            route_segment=None,
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="USASPENDING",
            display_name="USAspending: federal award obligations by place of performance",
            route_segment=None,
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
        ),
        SourceDiscovery(
            source_code="NOAA_CLIMDIV",
            display_name="NOAA nClimDiv county monthly temperature and precipitation",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="NOAA_STORM_EVENTS",
            display_name="NOAA Storm Events Database (hazardous weather events since 1950)",
            route_segment=None,
            neutral_paths=DISPATCH_ANALYSIS_PATHS,
        ),
        SourceDiscovery(
            source_code="USDA_NASS",
            display_name="USDA National Agricultural Statistics Service",
            route_segment="usda-nass",
            neutral_paths=DISPATCH_NEUTRAL_PATHS,
            dataset_provider=_nass_datasets,
        ),
    )
}


def platform_description() -> str:
    """What this API serves, named from the registry rather than typed.

    The served ``info.description`` said "Census ACS, BLS, and FRED" long
    after four more sources were registered, and no test could catch it: the
    reviewed OpenAPI digest drops descriptions on purpose, so the one string
    every consumer reads first was the one string nothing checked. Deriving it
    from ``SOURCE_DISCOVERY`` means a source cannot be added to the API
    without being added to its front door.
    """
    names = [entry.display_name for entry in SOURCE_DISCOVERY.values()]
    if not names:
        return "REST API for federal statistical data."
    listed = (
        names[0] if len(names) == 1 else f"{', '.join(names[:-1])}, and {names[-1]}"
    )
    return (
        f"REST API serving {len(names)} federal statistical "
        f"{'source' if len(names) == 1 else 'sources'}: {listed}."
    )


# ---------------------------------------------------------------------------
# What a saved analysis document's own route can send
# ---------------------------------------------------------------------------

#: The route each saved-analysis kind replays through. Named here so the
#: document's meaning and the route's parameters are checked against one
#: another rather than each being maintained alone.
CONFIGURATION_ROUTES: dict[str, str] = {
    "observations": "/api/v1/observations",
    "distribution": "/api/v1/distribution/bins",
    "comparison": "/api/v1/comparison",
    # A workbench replays through several routes -- one observations read per
    # series, and the analysis routes for a cross-sectional presentation -- so
    # the route named here is the one its series replay through, which is the
    # one its stored fields are checked against.
    "workbench": "/api/v1/observations",
}

#: The ``AnalysisDocument`` fields each kind's route accepts, beyond the
#: per-source `filters` the capability contract governs and the opaque
#: `visualization` the API never reads.
#:
#: One model carries three kinds, so a field belonging to another kind is a
#: field its route has nowhere to send. `/distribution/bins` and
#: `/comparison` take neither a scope, a release, nor a reduction: a stored
#: distribution pinned to a release would reopen as the latest publication
#: with nothing saying the pin was dropped (API-112). The sets are asserted
#: against the served contract, so a parameter added to one of the three
#: routes without a line here fails.
#: The filter names each kind's route takes as query parameters, or ``None``
#: where it takes every filter its source declares.
#:
#: `/observations` declares one query parameter per filter in the union of
#: every source's declared set, so its accepted filters *are* the source's.
#: The analysis routes take two: `geo_level` and `state_fips`. What a
#: document may carry is therefore the intersection, never the union -- a
#: stored Census PEP distribution filtered by `state_fips` validated clean
#: and replayed as a 422, because PEP declares no such filter, and an ACS
#: distribution filtered by `year_from` validated clean and replayed as the
#: strict-parameter refusal, because the route has no such parameter
#: (API-117).
CONFIGURATION_FILTER_PARAMETERS: dict[str, frozenset[str] | None] = {
    "observations": None,
    "distribution": frozenset({"geo_level", "state_fips"}),
    "comparison": frozenset({"geo_level", "state_fips"}),
    # Each series is an observations read, so a series' filters are its
    # source's, exactly as an observations document's are.
    "workbench": None,
}

CONFIGURATION_DOCUMENT_FIELDS: dict[str, frozenset[str]] = {
    "observations": frozenset(
        {
            "metric_code",
            "scope",
            "release",
            "newest_per_geography",
            "newest_release_per_period",
            # The calendar grain and the serving window (ADR-0007).
            "time_grain",
            "window",
        }
    ),
    "distribution": frozenset({"metric_code", "bin_count"}),
    "comparison": frozenset({"metric_code_a", "metric_code_b"}),
    # A workbench carries no top-level measure, scope, release or reduction:
    # every one of those belongs to a series, and a value at the top would
    # have nowhere to be replayed -- the API-112 defect, one level up.
    "workbench": frozenset({"series", "presentation", "alignment"}),
}
