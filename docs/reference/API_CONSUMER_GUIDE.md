# API consumer guide

The stable contract for building against this API. Everything here is served
by the checked-in application and pinned by the reviewed OpenAPI snapshot
(`tests/fixtures/api/openapi_contract.json`), so a change to anything below
appears in review as a snapshot diff.

Companion contracts: [ADR-0002](../decisions/0002-api-versioning-and-deprecation.md)
(versioning and deprecation), [ADR-0003](../decisions/0003-saved-analysis-authentication-and-persistence.md)
(authentication and user-owned storage), and
[ADR-0001](../decisions/0001-data-layer-boundaries.md) (what the API may and
may not read).

## Versioning

**Every resource is served under `/api/v1`, and only there.** The unversioned
`/api` aliases that carried the original MVP paths were retired in API-008,
while the API had no downstream dependants; an unversioned data path now
answers `404`. There is exactly one public surface, so nothing can drift
between two of them.

`GET /health` and `GET /health/ready` (no `/api` prefix) are deployment
probes. They sit outside the version policy: they carry no data contract, and
versioning them would put a data-contract promise on infrastructure.
`GET /api/v1/health` answers the same liveness shape inside the versioned
surface, for a client that reads everything through one prefix; it reads
nothing and is exempt from the rate limiter.

`GET /health/ready` reports three things and gates on one. `database` decides
readiness -- an unready answer is a `503` so orchestration stops routing here.
`cache` and `storage` are reported and never gate: Redis is an optimization
the API is proven to survive without, and application storage is optional, so
a deployment that configures none serves every public route. `storage` is
`ok`, `unavailable` or `unconfigured`, from an actual connection rather than
from the presence of a setting -- with storage configured but unreachable,
the private routes answer `503` and this is the field that says why.

## Is this deployment serving anything?

`GET /api/v1/health/content` answers the question the probes cannot. They
report on the process: `/health/ready` runs `SELECT 1`, so an API whose
warehouse holds no published measure reports itself ready, answers `total: 0`
for every metric you ask for, and gives a client no way to tell that apart
from a geography that publishes nothing.

This resource reports on content, per source:

```json
{
  "status": "degraded",
  "sources": [
    {
      "source_code": "CENSUS_ACS",
      "status": "serving",
      "registered": true,
      "metrics_total": 4447,
      "metrics_current": 4447,
      "metrics_ended": 0,
      "metrics_stale": 0,
      "metrics_retired": 0,
      "counts_are_complete": true,
      "last_publication_time": "2026-09-01T04:11:22+00:00"
    }
  ],
  "silent_sources": ["FBI_UCR"],
  "stale_sources": ["BLS"]
}
```

- A source's `status` is `serving` only when `metrics_current` is above zero.
  A catalog of retired measures answers no observation request, so a large
  `metrics_total` is not health. `metrics_current` counts exactly what
  `/api/v1/catalog/metrics?active_only=true` returns for that source.
- `registered` is true for a source this API declares observation routes for.
  A registered source appears whether or not the catalog holds any row for
  it — a source the warehouse has never published is the state most worth
  seeing, and it is the one a per-source tally would otherwise omit.
- The deployment's own `status` is `serving` when every registered source
  serves, `degraded` when some do, and `empty` when none do. The two failures
  differ in what an operator does about them.
- `counts_are_complete` is false when the three counted freshness states do
  not account for `metrics_total` — a warehouse state this API has not been
  taught, and a signal that the counts are a partial tally.
- `last_publication_time` is offset-aware ISO-8601, as the example above
  shows, or `null` for a source the catalog holds no publication row for. It
  is the publisher's own harvest time, not this request's clock.
- `silent_sources` lists the registered sources publishing nothing. It is the
  field to page on: every chart over those sources draws nothing.
- `metrics_ended` counts measures the provider still lists but stopped
  publishing values for: the newest value served is older than the measure's
  time grain allows (18 months for a monthly series, 4 months weekly, 3
  months daily, 2 years quarterly; annual and longer series are never ended
  by age). BLS's Midwest whole-milk price, last priced April 2020, is one.
  Their history is still served and every observation route still answers
  them, but they are not `current`, so `active_only=true` leaves them out and
  `/catalog/freshness` reports them as `ended_count`. A discontinued series is
  expected, so they are not drift and never appear in `stale_sources`.
- `stale_sources` lists the registered sources carrying at least one measure
  the warehouse has marked `stale` — the publisher stopped emitting it and it
  has not been retired. Those measures still serve their last values, so
  nothing about the answer looks wrong; this is the early warning, and a
  source can be in both lists once the drift finishes. Watch it, but a
  provider discontinuing one series lands here legitimately, so it is a lower
  grade of alarm than `silent_sources`.

It answers `200` in every content state, `empty` included: a report you
cannot read in the state you need it is not a report. A `503` here means the
warehouse is unreachable, which is the one thing it cannot describe. It reads
the glossary catalog rather than the fact tables, so it is cheap enough to
poll; it is rate limited like any other warehouse read, and never cached.

Readiness deliberately does **not** consider content. An empty warehouse is
not an unservable process, and failing readiness on it would take the API out
of the load balancer for a condition no restart can fix.

A `v1` change that would break a client belongs in `v2`; additive changes —
a new optional parameter, a new response field, a new operation, a relaxed
bound — land in `v1`. Deterministic ordering is part of the contract, because
a paging client depends on it whether or not anyone promised it.

## Discovering what to ask for

Start at the catalog; do not hard-code a source list or a per-source filter
list.

| Route | Answers |
| --- | --- |
| `GET /api/v1/catalog/sources` | Every published source system |
| `GET /api/v1/catalog/metrics` | Metric search and paging (`q`, `source_code`, `active_only`; `metric_codes` for up to 200 named rows in one read) |
| `GET /api/v1/catalog/metrics/{metric_code}` | One metric's full published semantics plus the routes that serve it; stable `404 {"detail": "metric_code not found"}` |
| `GET /api/v1/catalog/geographies` | Geography identities and attribution, from a projection refreshed on its own schedule (`geo_level`, `state_fips`, `county_fips`, `q`, `active_only`) — see below |
| `GET /api/v1/catalog/geographies/{geo_id}/related` | The geographies one served geography `contains`, is `part_of` (its state and nation), `intersects` (a county and the places its boundary overlaps, with `overlap_weight`, the overlap's share of the place, and `overlap_area_m2`) and is `adjacent` to (counties sharing a boundary). A city or town also `intersects` the `METRO` of each county it lies in: OMB builds metros from whole counties, so a place has no metro by code, and that row's `overlap_weight` is the share of the place inside the metro's counties, with the delineation's vintage and evidence, and a `METRO` row carries its page's `page_path` (`/metro/<segment>`; `null` for every other level). Every row names its `geography_vintage` and `evidence_source`; nothing is matched by name. A state lists its counties, not its places, because a place can cross a county line; stable `404 {"detail": "geo_id not found"}`. URL-encode the `geo_id` (`state%3A55%7Ccounty%3A025`) |
| `GET /api/v1/catalog/geographies/search` | Places a typed name may mean, for "find your place": states, counties, metros, cities and towns, and ZCTAs, best match first and ranked by population, with the containing state and county and the web page path — see [Finding a place](#finding-a-place-by-name-or-by-location) |
| `GET /api/v1/catalog/geographies/locate` | The city or town, county, tract, ZCTA, state and metro a latitude and longitude lie in, with `landing` (the city, else the county) for "use my location"; `404 {"detail": "no geography contains this point"}` where no state does |
| `GET /api/v1/catalog/geographies/metros` | Metro and micro areas (CBSAs) by name, each with its page path and principal state; `state_fips` lists the metros with a member county in that state, so a two-state metro is listed in both — see [Metro pages](#metro-pages) |
| `GET /api/v1/catalog/geographies/metros/{segment}` | Everything a metro page needs before it reads a figure: the metro, its member counties under the newest delineation held, every state they lie in, and the areas its principal state lies in; `404 {"detail": "metro not found"}` — see [Metro pages](#metro-pages) |
| `GET /api/v1/catalog/tile-layers` | Every vector tile layer a map can draw (`counties`, `tracts`, `places`, `metros`), its grains, zooms and join key, and for the versioned place and metro layers each boundary vintage held with its own tile template — see [Map tiles](#map-tiles-places-and-metros-by-boundary-vintage) |
| `GET /api/v1/catalog/capabilities` | **The route map.** Per source: route segment, whether the neutral routes answer, registered dataset identities, the exact routes that serve it with their query-parameter names, `observation_filters` — the neutral filters that source supports — `observation_dimensions`, `publishes_value_status`, and `publishes_aligned_reduction` |
| `GET /api/v1/catalog/freshness` | Per-source publication and freshness state from the warehouse's own signal, with `geo_grains`: the sorted union of grains the source's non-retired metrics publish |

`valid_geo_grains` on a metric distinguishes an explicit empty list from an
absent or null field. `[]` means the metric is discoverable but has no
provider-published numeric value at any geography grain; all of its current
rows may be withheld or otherwise non-numeric. A client must not offer a map
or an aligned cross-sectional analysis for it. A missing or null field means
the grain declaration is unknown and is not evidence of no values. This keeps
the metric discoverable, including its publication and withholding context,
without drawing a map that cannot colour a value.

**A value outside a closed set is refused, not answered empty.** `geo_level`
names a grain, and the vocabulary is closed: `NATIONAL`, `STATE`, `COUNTY`,
`PLACE`, `TRACT`, `AGENCY`. A word outside it is a `422` naming the six, on every
route — `geo_level=COUNTRY` is not a grain with no rows, it is not a grain,
and an empty page would read as an answer about the warehouse. Case does not
matter and `NATION`/`US` are still accepted for `NATIONAL`, so a grain read
from the catalog can be sent straight back. `/cdc/observations` spells the
same filter `geo_type` and names the three grains CDC publishes.
`state_fips` and `county_fips` are refused the same way when they are not two
and three digits; a well-formed code that names no geography answers an empty
page, because that is a fact about the warehouse rather than the request.

A provider's own closed vocabulary is held to the same rule. On
`/usda-nass/observations` and `/usda-nass/series`, `source_desc` is `SURVEY`
or `CENSUS` — the two programs Quick Stats publishes under — and
`value_status` is one of `valid`, `missing`, `withheld`,
`insufficient_reports`, `not_applicable`, `not_available`,
`below_rounding_unit`, `quality_flagged`. On `/cdc/observations`, `dataset`
is one of the registered dataset identities `/catalog/capabilities` lists and
`adjustment` is `crude`, `age_adjusted` or `source_specific`. A word outside
any of these is a `422` naming the words, on every route that takes the
parameter; within one, case does not matter and the value is filtered as the
relation stores it. The status vocabulary is **per source** — CDC says
`suppressed` where NASS says `withheld` — so read the source's own words
rather than carrying one source's over.

**An empty filter value is no filter.** `?geo_level=`, `?commodity_desc=`
and `?release=` are the same requests as omitting them, on every route. A
client that serialises its whole parameter set therefore needs no special
case for the filters it is not using, and a saved configuration that records
`""` for a filter its source does not declare replays unchanged. The
exceptions are the two dates: `start_date` and `end_date` are typed, so an
empty value is malformed there rather than absent and is refused with the
field named.

`q` on `/catalog/metrics` and `/catalog/geographies` is a case-insensitive
**literal** substring search, not a pattern: `%` and `_` match themselves, so
`q=CENSUS_ACS` and `q=B01003_001` find those exact strings rather than
anything shaped like them. There is no wildcard syntax to reach for.

`observation_filters` is the contract for per-source filtering: a filter a
source does not declare is **rejected with a 422 naming the supported set**,
never silently ignored. `observation_dimensions` is the same kind of
contract for reading: the field names a neutral row's `dimensions` object
carries for that source. Both are published on `/catalog/capabilities` per
source and on `GET /catalog/metrics/{metric_code}` for the metric you
landed on, from one declaration, so discovering a metric never means
enumerating sources to learn the shape of its own rows. Read capabilities
once at startup rather than guessing.

`/catalog/geographies` answers a **projection refreshed on its own
schedule**, by the glossary reconciliation run rather than by the source
publishers. So a geography absent from it means "not projected yet", not "no
such geography": the observation routes can serve and fully attribute a
geography — `geo_id`, `geo_level`, the state and county names — before it
appears here. This is the same caveat this guide gives
[`/observations/latest`](#paging-a-history-and-what-orders-it), for the same
reason, and it matters more than it looks: the projection is also what
carries the geometry the vector tile layer publishes, so a geography it does
not hold yet has values and no shape. Build a picker from this resource, but
treat "not listed" as a statement about the projection, not about the
warehouse.

**A retired geography stays listed.** When a new boundary vintage stops
listing a geography -- a county consolidated, a place dissolved -- the
projection does not drop it. It publishes `geography_state: "retired"`,
`is_active: false`, and `retired_at`, and keeps the attributes the geography
was last published with. That is deliberate, and it is the contract
`freshness_state` already gives a metric: the served relations still hold
that geography's observations, so a catalog that hid it would leave rows a
client resolving geographies here could neither reach nor name. Decide in
your own client whether to show a retired geography; pass `active_only=true`
to have the API narrow the page for you, exactly as on `/catalog/metrics`.

`geo_name` is the geography's most specific published name -- its own area
name (a tract, ZCTA, Census region or division, metropolitan area or provider
area, as in "Madison, WI" or "Midwest Region"), else its place name, else its
county name, else its state name, else its `geo_id` -- and it is the
same name here and on every observation route. It was not always: a place
answered under its own name here and under its state's name on
`/observations`, which is one geography with two names to anyone joining the
two responses.

### Plain labels and definitions

Every response that names a metric -- catalog entries, observation rows,
distinctive ranks (ranked and not ranked), `/distribution/bins` and each
measure of `/comparison/matrix` -- carries `metric_label` and
`metric_label_status` beside the provider's own `metric_display_name`, which
is never changed. The two-sided responses (`/comparison`,
`/comparison/preflight`, `/comparison/correlation`) carry the same pair per
side as `metric_label_a`/`metric_label_status_a` and
`metric_label_b`/`metric_label_status_b`:

- `metric_label_status: "approved"` (or `"draft"` until the owner has
  reviewed it): the label comes from the metric's entry in
  `docs/semantics/metric_definitions.json`, the plain-language registry of
  every measure a place page shows. `/catalog/metrics` and
  `/catalog/metrics/{metric_code}` also carry the entry itself as
  `definition` -- `label`, a one-sentence `definition`, `unit`, `universe`,
  `caveat`, `status`, `version` and `citations`.
- `metric_label_status: "provider"`: no entry defines the metric yet, and
  `metric_label` is the provider's own label. For the American Community
  Survey the Bureau's label path is set as words (`Estimate!!Total:!!Male:`
  becomes `Total: Male`); nothing is reworded or guessed.

Show `metric_label`; keep `metric_display_name` for a citation that must
reproduce the provider's wording. Additive in v1.

A deployment that must show only reviewed wording sets
`METRIC_LABELS_REVIEWED_ONLY=1`: a `draft` entry's label then gives way to the
provider's (`metric_label_status: "provider"`), while the catalog still serves
the draft `definition` with its status. Off by default, so the drafts can be
reviewed on the running site.

### Finding a place by name or by location

Two catalog reads answer "find your place". Both read projections the
glossary reconciliation run rebuilds daily, directly after the geography
projection (`gold_glossary.geo_search` and `gold_glossary.geo_boundary`), so
a geography published since that run is not offered yet — the same caveat as
`/catalog/geographies` above.

**Search.** `GET /api/v1/catalog/geographies/search?q=Austin` answers up to
`limit` (1–25, default 10) geographies a typed name may mean:

| Parameter | Meaning |
| --- | --- |
| `q` | Required. Matched case-insensitively with accents removed, `&` read as "and", and punctuation as spaces ("Española", "espanola" and "ESPANOLA" are one query). At least two letters or digits after that, at most 100 characters; otherwise a `422` naming the rule |
| `grain` | Optional, repeatable or comma-separated: `STATE`, `COUNTY`, `METRO`, `PLACE`, `ZCTA`. Any other word is a `422` naming the five. Tracts are not searched by name; reach one from its county or by location |
| `state_fips` | Optional two digits. A metro's state is its **principal state**, the state of its most populous member county |

Each item says why it was offered in `match`:

| `match` | Offered because |
| --- | --- |
| `exact` | Its name without the Census description is the query: "Austin" for "Austin city", "Travis" for "Travis County", a metro's title before the comma, a ZCTA's five digits |
| `prefix` | Its name starts with the query |
| `word_prefix` | A later word of its name starts with the query ("Round" finds the Austin–Round Rock metro) |
| `fuzzy` | A close spelling by trigram similarity ("Austn") |
| `contains_match` | It contains one of the three best city matches, named in `matched_via` |

The order is: `exact`, then `prefix`, then `word_prefix`, then `fuzzy` (closest
first); within each, **larger population first**, a geography with no served
population last, then grain (city, county, metro, state, ZCTA), then `geo_id`,
so the order is total. Each of the three best `exact` or `prefix` city matches
is followed by its county and its metro, unless they are already listed or
`grain`/`state_fips` exclude them. So "Austin" answers Austin city, then Travis
County (`contains_match`, `matched_via` Austin city) and the Austin–Round
Rock–San Marcos metro, then Austin County and the other Austins by
population.

`population`, `population_year` and `population_metric_code` are the newest
valid ACS 5-year total population (`CENSUS_ACS:acs5:B01003_001`) for that
geography. They rank the answer and are labelled so a client can show them;
read the observation routes for the series. `null` means none is served (a
ZCTA, until ACS publishes at that grain here), never zero.

`county_geo_id` and `county_name` are a city's containing county: the county
holding the largest share of it by the published overlap weight. A city that
crosses a county line has others; `/related` lists every one.

`page_path` is the web page for the geography (`/us/texas/austin-city`,
`/us/texas/travis-county`), made by the web's own address rule, including
its FIPS fallback when two names in a state slug the same way. A metro's is
`/metro/<segment>` (see [Metro pages](#metro-pages)). It is `null` for a
grain with no page yet: tract, ZCTA.

**Locate.** `GET /api/v1/catalog/geographies/locate?lat=30.2650&lon=-97.7470`
answers the current geographies whose boundary covers the point: `state`,
`county`, `place`, `tract` and `zcta`, each with its `boundary_vintage` and
`page_path`, and `metro`, the county's metro by its delineated membership
(OMB builds metros from whole counties, so the metro follows from the
county rather than from the metro's own polygon; its `boundary_vintage` is the
delineation's). `landing` is the city
or town the point is in, or its county when it is in none (unincorporated
land), so "use my location" opens the page a resident calls home. Where two
current boundaries of one grain cover the point (a tract the newer decade
split), the newer boundary wins. Boundaries are the Census cartographic
files (1:500,000), so a point within a few metres of a line can land on
either side of it.

- `lat` is a finite number from −90 to 90 and `lon` from −180 to 180, both
  required; anything else is a `422`.
- A point no state boundary covers (abroad, offshore) is
  `404 {"detail": "no geography contains this point"}`.
- The response never echoes the coordinates, the shared cache stores it
  under a SHA-256 of the request, and query strings are never logged, so a
  stored answer names a tract, not a point.

Both are catalog reads: they spend the catalog rate-limit budget and are
publicly cacheable like the rest of `/catalog/`.

### Metro pages

A metro or micro area (a CBSA) is built by OMB from whole counties and can
span states, so its page is not under `/us/<state>`: it is
`/metro/<segment>`, where the segment is the slug of its published name
(`/metro/austin-round-rock-san-marcos-tx`), or its five-digit
CBSA code when another metro's name slugs the same way. Search, locate,
`/related` and the routes below answer that path; the web redirects a
`/metro/<code>` request to the named page.

**One metro.** `GET /api/v1/catalog/geographies/metros/{segment}` accepts the
canonical segment or the CBSA code (`/metros/12420`) and answers:

| Field | Meaning |
| --- | --- |
| `requested_segment` | The segment asked for. When it is not `metro.segment` (a CBSA code), a page settles on `metro.page_path` |
| `metro` | `geo_id`, `geo_name`, `short_name`, `cbsa_code`, `segment`, `page_path`, the principal state (`principal_state_fips`, `principal_state_name`) and the newest ACS population with its year and metric code |
| `member_counties` | The counties the newest delineation the reference holds puts in the metro (`delineation_vintage`, `evidence_source`), most populous first, each with its page path |
| `states` | Every state a member county lies in, with how many; the **principal state** first: the state of its most populous member county, the rule the search uses |
| `principal_state_areas` | The Census division, region and nation the principal state lies in, for figures no source publishes for a metro (gas, food prices) |

A segment outside the slug vocabulary is a `422`; one no metro answers to is
`404 {"detail": "metro not found"}`.

**A state's metros.** `GET /api/v1/catalog/geographies/metros?state_fips=48`
lists by name the metros with a member county in the state (`limit` 1–1000,
default 100, `offset`), so Texarkana, TX-AR is listed for Texas and for
Arkansas. Without `state_fips` it lists every metro. A malformed state code
is a `422`.

Both are catalog reads of the search projection and the relationship view,
publicly cacheable and on the catalog rate-limit budget. The figures are the
observation routes' as for any place: ACS publishes metro estimates, BLS
LAUS metro unemployment, BEA metro price parities; BEA's metro income is
summed from the counties (see [Reading a BEA row](#reading-a-bea-row-current-chained-or-per-capita)).

### Map tiles: places and metros by boundary vintage

`GET /api/v1/catalog/tile-layers` lists the vector tile layers the same
origin serves under `/tiles/`, so a map is built from this list rather than
from guesses about the tile server:

| Layer | Grains | Zooms | Boundaries |
| --- | --- | --- | --- |
| `counties` | `STATE`, `COUNTY` | 0–12 | current |
| `tracts` | `TRACT` | 6–14 | current |
| `places` | `PLACE` (cities and towns) | 6–14 | by vintage |
| `metros` | `METRO` (metropolitan and micropolitan areas) | 0–12 | by OMB delineation vintage |

A place annexes, incorporates or disincorporates, and OMB redelineates
metros, so a figure for an earlier year belongs on that year's boundary. The
`places` and `metros` layers are **versioned**: `vintages` lists each
boundary vintage held, with its `feature_count` and its own `tile_template`
(`/tiles/places/{z}/{x}/{y}?vintage=2010`). `default_vintage` is the newest,
and the layer's `tile_template` draws it. A vintage that is not listed draws
**nothing**: the tile server never substitutes another vintage, because a
value drawn on another vintage's boundary is drawn on the wrong shape. A
versioned layer with nothing loaded has `available: false`. Metro polygons
are the Census cartographic boundary of each delineation, never a union of
member counties.

Every feature carries `geo_id` (the `join_key`), `geo_level`, its name
(`name_field`), its state where it has one and `boundary_vintage`. **Tiles
carry no values.** A map colours a geography by joining a published value
on `geo_id`, and `uncoloured_rule` is the rule it follows: a geography with
no published value is left uncoloured, never drawn as zero, and the map says
how many it left uncoloured. A catalog read like the rest of `/catalog/`.

## Observations

### Derived within-parent percentile ranks

`GET /api/v1/place/distinctive?geo_id=…` is an API-derived reading of where
one county stands among the other counties of its state, or one state among
the states, **one measure at a time**. It publishes no warehouse fact and no
score. For each measure in a reviewed list (medians, rates, shares, indices
and per-person values; a count would rank a county by its size), the API reads
the newest published value per geography through the source's own aligned
reduction and returns, per measure: `value`, `period_start`, `units`,
`siblings_with_value`, `siblings_withheld` (a row with no number),
`siblings_missing` (no row at all), `siblings_below`, `siblings_tied`, and
`percentile_rank` = `siblings_below / siblings_with_value`, with the
`request` it read and the source's uncertainty caveat. Withheld and missing
siblings are counted, never ranked as zero.

A measure is listed in `not_ranked` with its reason, never dropped, when it is
not published in the catalog or at the grain, when its source is declined for
aligned analysis, when this geography has no value, when its siblings' newest
values come from different periods (a rank across periods is not published),
or when fewer than `minimum_siblings` (10) siblings have a value. The
response carries `derived: true` and `method`, has no field that combines two
measures, and orders `ranked` by `percentile_rank`, highest first. A nation
has no siblings, so every measure is `not_ranked`. An unknown geography
answers `404 {"detail": "geo_id not found"}`.

### Derived population planning scenario

`GET /api/v1/population/scenario` is an API-derived planning calculation over
the stable published observation contract. It does not publish a new warehouse
fact or an official population forecast. Required parameters are `metric_code`,
`geo_id`, and `annual_change_percent` (finite, -10 through 10); `horizon_years`
defaults to 10 and accepts 1 through 30. Only `CENSUS_PEP:POPESTIMATE` and the
ACS one/five-year `B01003_001` total-population identities are accepted.

The API reads the exact place's newest published population, using the source's
own aligned reduction, then applies
`base_population * (1 + annual_change_percent / 100) ** years_after_base`.
The baseline year is the published period's ending year. Every later year is
modeled, including elapsed years after an older baseline; none is an observed
value. The rate is the reader's assumption, not a fitted demographic model.

The response carries `derived: true`, model `compound-growth-v1`, the complete
neutral `base` observation (source, metric, place, period, release, uncertainty,
coverage, and lineage), assumptions, formula, caveats, and year/value points.
There is no prediction interval: baseline uncertainty is retained on the input
and is not presented as forecast confidence. Unknown metrics answer 404; an
empty, mismatched, suppressed, nonnumeric, negative, or undated baseline and
invalid assumptions answer 422. An unavailable warehouse answers 503. The route
uses the public read's rate limits and publication-aware cache policy.

The community and growth pages keep this scenario separate from their published
history and require an explicit run. Export and the reproducible API request
retain the model and assumptions. Official projection datasets, cohort models,
and service-capacity forecasts require separate reviewed upstream contracts.

### Derived county crime roll-up

`GET /api/v1/crime/county-rollup` serves `gold_fbi.county_rollup`: a
warehouse-published, **declared-derived** sum of FBI agency-reported
absolute offense and clearance totals per county, offense measure, and
month. The FBI publishes no county figures for these products; this
resource is a derivation over its agency reports, and every row says so
(`derived: true`, `derivation_method`, a result label, and a methodology
note). It never appears beside provider-published values without that
distinction, and it is not in the metric catalog.

Semantics a client must not paper over:

- **Not additive to state totals.** An agency the provider associates with
  more than one county contributes its **whole** published count to each of
  its counties, because the provider publishes no allocation between them
  and any split would be an invented number. Rows carrying such a
  contribution set `includes_multi_county_agency: true`, and every row
  enumerates its `contributing_oris`.
- **Coverage, never zero.** Only months an agency actually reported are
  summed. `reporting_agency_count` and `mapped_agency_count` state the
  coverage; a county period where no mapped agency reported publishes no
  row rather than a zero.
- **Counts only.** No population-normalized rate is served or derivable
  here; the state program rate remains the only published crime rate.

Parameters: `product_id` (a registered FBI product; anything else is 422),
`measure_id`, `geo_id` (a county, `state:SS|county:CCC`; any other
geography shape is 422), `state_fips`, `year_from`/`year_to`
(`year_from > year_to` is 422), `release` to pin one published release
(the default reads each product's latest), `limit`, `offset`. The response
carries `release_selection`, the plan-mandated `caveats`, an exact `total`,
and `value` rendered as text so summed provider precision survives JSON.

A county no resolved agency mapping covers answers **404 with an explicit
refusal**, including how many distinct (ORI, provider county label) pairs in that state remain
unresolved or ambiguous — those are recorded facts, never guessed into a
county — so an unmapped county is distinguishable from a mapped county
whose agencies did not report (an empty 200 page). An unavailable
warehouse answers 503. The route uses the public read's rate limits and
publication-aware cache policy.

The county safety panel pages this resource explicitly. After loading the
latest release, it pins that release for subsequent pages and includes the
release and page offset in its reproduction link, so a new publication
cannot mix two releases into the displayed series.

### County migration flows

`GET /api/v1/migration-flows` serves the IRS Statistics of Income
county-to-county migration files: for one county, one direction and one
pair of filing years, where its movers came from (`direction=inflow`) or
went (`direction=outflow`). It is provider-published data, not a
derivation (`derived: false`), and every row has two geographies, so it is
its own resource rather than an observation ([ADR-0008](../decisions/0008-origin-destination-flow-facts.md)).

Parameters: `geo_id` (a county, `state:SS|county:CCC`; anything else is
422), `direction` (`inflow` or `outflow`), `year_pair` (SOI's label, such
as `2022-2023`; the default is the newest published), `measure` (`returns`,
`individuals` or `agi`, the ranking; default `returns`), `limit` (1 to 500,
default 25). A county no published file covers answers 404.

The response carries three lists, never mixed:

- `items`: the county-to-county flows, largest first by `measure`, each with
  `origin_geo_id` and `destination_geo_id`; `total` is how many the file
  publishes for this county.
- `totals`: the file's own totals for the county (US and foreign, US, same
  state, different state, foreign) and its non-migrants.
- `categories`: SOI's "Other flows" (same state, different state, by
  region) and foreign rows. Every flow of fewer than 20 returns is in one
  of these; nothing redistributes them into counties.

Reading a flow row:

- **Returns are tax filers whose address changed** between the two filing
  years; `individuals` approximates people (filers and dependents);
  `agi` is the movers' adjusted gross income on the year-2 return, in
  thousands of dollars, as text.
- **A deleted category is withheld.** SOI deletes a category of fewer than
  20 returns to protect taxpayers; it is `value_status: withheld` with
  every measure `null`, and `value_source` keeps SOI's `-1,-1,-1`.
- **This is not PEP net migration.** Tax filers are a different population
  from the Census Bureau's estimates, and no net figure is computed here.
- The file totals are also ordinary observations: a metric code is
  `IRS_MIGRATION:<direction>:<category>:<measure>`, for example
  `IRS_MIGRATION:inflow:total_us:returns`, with the pair of years in
  `dimensions.year_pair`.

`GET /api/v1/observations` answers for **every** completed source (Census ACS,
BLS, FRED, Census PEP, CDC, FBI UCR, USDA NASS, IRS SOI migration). The metric resolves to its
owning source through the published glossary and is read from that source's
own serving relations, so its semantics survive. Every row also carries
`geo_name`, the geography catalog's name for its `geo_id`, read by id (never
matched by text) for the page's geographies; it is `null` where the catalog
holds none. A source's `state_name`/`county_name` attribution stops at
county, and many sources carry none, so `geo_name` is the only name a city,
town or tract row has.

- `metric_code` (required), `limit`, `offset`.
- `scope=latest` (default) — the source's own latest publication.
- `scope=as_released` — every published release, each row carrying its release
  identity; add `release=<identity>` to pin one. A `release` without
  `scope=as_released` is a 422, because "the latest publication, but an older
  one" is a contradiction rather than a query.
- `newest_per_geography=true` — one row per geography: its newest published
  period. Valid only with `scope=latest`; sending it with
  `scope=as_released` is a 422, because an as-released read is one series
  per release and reducing it per geography would present whichever release
  sorted last as the value.
- `period_start=<served period>` — an exact period in the source's latest
  publication, optionally with `newest_per_geography=true`. It accepts an
  actual calendar date (`YYYY-MM-DD`) or a bare year (`YYYY`), because CDC and
  USDA NASS can publish year-only periods. Compare it with the row's served
  `period_start` string; do not invent January 1 for a year-only value. An
  absent period leaves the existing newest-per-geography/default behavior
  unchanged, and a well-formed period with no row answers an empty page.
  Malformed periods answer 422. It is refused with `scope=as_released` or a
  pinned release: this selector is over the latest publication.
- `newest_release_per_period=true` — a **settled history**: one row per
  geography and period, from the newest release that published it. Valid
  only with `scope=as_released`, and not with a pinned `release`; both
  contradictions are a 422. The ranking is the source's own declared release
  order — the same order `/observations/releases` lists by — so you do not
  have to decide which release identity is newer, and cannot decide it
  differently from the warehouse.
- Per-source filters as declared by `/catalog/capabilities`: `geo_id`,
  `geo_level`, `state_fips`, `county_fips`, `stratum_id`,
  `adjustment_status`, `domain_desc`, `domaincat_desc`,
  `reference_period_desc`, `subject_type`, `subject_code`, `year_from`,
  `year_to`. USDA NASS declares `reference_period_desc` because it publishes a
  year's final value (`YEAR`) beside that year's forecasts (for example
  `YEAR - AUG FORECAST`) for one geography; filter on it to read one of them.
- `/catalog/capabilities` also publishes `observation_filter_defaults`: the
  value of a declared filter that a one-value-per-geography reader, such as a
  map, should start from. USDA NASS declares
  `{"reference_period_desc": "YEAR"}`, the final value rather than a
  forecast. It is a declaration for clients only: `/observations` filters on
  what it is sent and nothing else, so a request without the parameter still
  answers every reference period.

### A latest publication can be a series

`scope=latest` means the source's own latest publication, which is not
always one row per geography. Census PEP publishes every estimated year of
the current vintage, so `CENSUS_PEP:BIRTHS` at `geo_level=COUNTY` answers
18,864 rows: 3,144 counties times six years. That is the whole publication
and it is the right default.

If you want one value per geography — to colour a map, or to join against
another measure — pass `newest_per_geography=true` rather than paging the
publication and reducing it yourself. The ranking happens inside the
source's own relation, which is the only place that knows how its periods
order, and it is the same ranking `/distribution/bins` and
`/comparison/preflight` already apply. A page taken this way and a set of
bins therefore describe the same rows.

Because it is that ranking, a reduction declines the sources those routes
decline. CDC, USDA NASS and FBI UCR publish more than one row per geography
by design — strata, domains, agency subjects — so `newest_per_geography` and
`newest_release_per_period` answer 422 for them, carrying the same stated
reason `/distribution/bins` gives and naming the per-source filters that ask
the question those sources can answer. Reducing them anyway would present
whichever stratum the tie-break sorted first as the geography's value, with
`total` counting only the survivors: collapsing a grain you did not ask to
collapse.

**Ask before you send: `publishes_aligned_reduction` on
`/catalog/capabilities`.** The route declares both reduction parameters for
every source, because a route declares one parameter set; whether a *source*
reduces to one value per geography is the separate fact this flag publishes,
derived from the same declaration the 422 is read from. A client that checked
only the route's parameter list learned that all seven sources accept a
reduction three of them refuse — which is a request you cannot avoid sending
and a screen that draws nothing when you do. The flag is on the metric
resource too, for the reason `publishes_value_status` is.

`GET /api/v1/observations/releases?metric_code=...` lists a metric's published
releases newest-first with observation counts — this is how you discover what
`release=` accepts. Each release also names the newest period it published,
`newest_period_start` and `newest_period_end` (the 2023 ACS 5-year release is
`2019-01-01` to `2023-12-31`), so a reader can offer a release by what it
covers. A release identity is not a period: it is the source's own name for
the publication.

`GET /api/v1/observations/periods?metric_code=...` lists the distinct
non-null `(period_start, period_end)` pairs in that metric's latest
publication, newest first, with observation counts and bounded `limit` /
`offset` paging. `scope=latest` is accepted explicitly; `as_released` is
refused with 422. Send an item's `period_start` back to `/observations` or
`/distribution/bins` to describe that exact published period. Period pairs
remain distinct when they share a start; counts include withheld rows, while
distribution bins count only numeric values.

**A source whose latest publication is one row per geography has its history
across releases.** Census ACS serves only its newest vintage, so
`scope=latest` over one `geo_id` answers a single point rather than a trend.
That geography's history is every release that published it, which is what
`scope=as_released&newest_release_per_period=true` answers: each period as
its newest release left it.

### Many measures' newest values for a few places

`GET /api/v1/observations/newest/batch?metric_codes=…&geo_ids=…` takes
comma-separated `metric_codes` (at most 40) and `geo_ids` (at most 8) and
answers every pair in `items`, metrics outer, in the order asked. Each item's
`observations` is exactly what
`/observations?metric_code=…&scope=latest&newest_per_geography=true&geo_id=…&limit=1`
answers for that pair, so a page that reads a dozen measures for a place, its
state and the nation makes one request instead of one per measure and place.
The metrics one source relation holds are read in one statement, each its
own single read. A metric that read would refuse carries its `status` and
`detail` and no `observations`: `404` for an unknown code, `422` for a source
that declines the reduction, `503` when its serving relation is absent. An
empty or oversized batch is `422`; split it.

### Many measures' histories for a few places

`GET /api/v1/observations/history/batch?metric_codes=…&geo_ids=…` takes
comma-separated `metric_codes` (at most 12) and `geo_ids` (at most 8) and
answers every pair in `items`, metrics outer, in the order asked. Each item's
`observations` is exactly what
`/observations?metric_code=…&scope=as_released&newest_release_per_period=true&geo_id=…&limit=1000`
answers for that pair: the geography's settled history, each period as its
newest release left it, oldest first, with each row's margin of error where
the source publishes one. A pair with more than 1,000 periods answers its
oldest 1,000 and states the rest in `total`. A place page draws a city's
median household income beside its county, state and the nation from one
request rather than one per line. The metrics one released relation holds are
read in one statement, each its own single read. A metric that read would
refuse carries its `status` and `detail` and no `observations`: `404` for an
unknown code, `422` for a source that declines the reduction, `503` when its
released relation is absent. An empty or oversized batch is `422`; split it.

A period a place has no row for is one its source did not publish for it.
Census ACS publishes more tables for a place as the Bureau widens its
curated set, so a city's line for one measure can start years after its
county's; nothing fills those years in.

### Quarters and years

`time_grain=quarterly` and `time_grain=annual` on `/observations` answer a
metric's calendar windows instead of its native periods: one row per
geography and calendar quarter or year, `period_start` the window's first
day and `period_end` its last. Each row says where its figure came from in
`derivation`:

- `derivation.kind` is `provider_published` when the provider published the
  window's figure itself. BLS annual averages are served this way: the
  figure BLS published, not a mean of the months the warehouse holds, and
  never the December value.
- `derivation.kind` is `derived` when the warehouse computed the figure from
  the provider's monthly figures, with the reviewed method named in
  `derivation.method` (`mean` or `sum`) at `derivation.method_version`.
  Only a method approved in the semantic registry (ADR-0007) derives
  anything: today the CPI indexes and the CES employment levels (mean) and
  the FBI UCR offense and clearance counts (sum).

A derived window is computed only when every month in it is reported.
`derivation.expected_periods` is the number of months the calendar says the
window holds and `derivation.present_periods` the number reported with a
value. A window missing one has `value: null`, `value_status:
incomplete_window`, and the reason in `derivation.refusal_reason`, for
example `incomplete_window: 11 of 12 periods reported`. It is never zero,
and it is not left out, so a gap reads as a gap. `derivation.component_releases`
lists the releases the window's months came from.

Where a provider publishes a year and the warehouse could also derive one,
the provider's figure is served and the derived one is not; a quality rule
compares the two. A geography is never summed into a larger one.

`time_grain=native` is the default and answers exactly what it always has;
the response echoes the grain it answered in `time_grain`. A calendar grain
combines only with `scope=latest`, without a release pin or a reduction,
and filters by `geo_id`, `geo_level`, `subject_code`, `year_from`,
`year_to` and an exact window `period_start`. A metric with no figure at the
grain (no provider window and no approved method) answers 422 naming
ADR-0007 rather than an empty page. `/catalog/capabilities` lists the grains
each source can answer in `time_grains`, and `/catalog/metrics/{code}` lists
the grains that metric has figures at, read from the same relation the route
serves.

### The last three months, the last twelve, the year to date

`window=trailing_3`, `window=trailing_12` and `window=ytd` on `/observations`
answer one value per geography over its months: the three or twelve months
ending at the anchor, or January through the anchor. The anchor is
`period_start`, which must be a month's first day, or, without it, each
geography's newest served month. The value is computed when you ask, with the
metric's approved method, by the same rule as a calendar window: every month
in the window reported, or `value: null` with the reason in
`derivation.refusal_reason`. Every row is `derivation.kind: derived`, and the
response echoes the `window` it answered.

A window combines only with `time_grain=native` and `scope=latest`, without
a release pin or a reduction, and filters by `geo_id`, `geo_level` and
`subject_code`. A metric without an approved method answers 422 naming
ADR-0007; `/catalog/metrics/{code}` lists the windows a metric answers in
`time_windows`, empty where it has none.

### Per person, per household and share of the total

A count is hard to compare between a city of 30,000 and a county of a
million. `GET /api/v1/observations/derived?ratio_id=...` answers a
**declared derived** per-capita or share value ([ADR-0009](../decisions/0009-per-capita-and-share-views.md)),
and `GET /api/v1/catalog/derived-ratios` lists the reviewed pairings it can
answer; `?numerator=<metric_code>` narrows that to the views one count
offers, and `served_only=true` to those the API will answer now.

Each pairing in `docs/semantics/derived_ratios.json` names its numerator,
its denominator (or the provider's own rate), its `kind` (`share`,
`per_capita` or `provider_rate`), the `scale` and `unit` the result is
stated in, and the `universe` the result describes, which is the
denominator's: a poverty share is people below the poverty level over people
whose poverty status is determined (`B17001_002` / `B17001_001`), not over
the total population. An ACS pairing exists once per dataset
(`poverty_share:acs5`, `poverty_share:acs1`), so a 5-year count is only ever
divided by a 5-year total. **Only an `approved` pairing is served**; any
other answers 422 naming its status. A local stack can set
`DERIVED_RATIOS_SERVE_DRAFTS=1` to serve drafts for review, and every row
carries `pairing_status`, so a draft is never mistaken for a reviewed view.

The route takes the parameters `/observations` takes for the numerator --
`scope`, `release`, `period_start`, `geo_id`, `geo_level`, `state_fips`,
`county_fips`, `year_from`, `year_to`, `newest_per_geography`,
`newest_release_per_period`, `limit`, `offset` -- reads the numerator's page
exactly as `/observations` would, and divides each row by the denominator
row with **the same geography, period and release**. Nothing else is ever
matched. Each row carries:

- `value`, rounded to two decimals of `unit` (percent, per 1,000, per
  100,000), or `null` with `unavailable_reason`: `different_period` (the
  denominator is published for this geography, but not for this period and
  release), `denominator_missing`, `denominator_zero`, `suppressed_input`,
  or `partial_input` (a pairing with `numerator_addends` is missing one of
  the lines it adds). A missing or withheld input is never read as zero.
- `margin_of_error` and `margin_of_error_method`. For ACS inputs the margin
  is the Census Bureau's formula for a derived proportion (`proportion`), or
  for a ratio (`ratio`), or the ratio formula where the proportion formula's
  radicand is negative (`ratio_fallback`), at the inputs' 90 percent
  confidence. `unavailable` means an input's margin is not published. The
  served ACS rows do not keep the Bureau's "controlled" annotation, so a
  pairing names the levels at which the Bureau controls its denominator
  (total population and housing units at nation, state, county and metro);
  there a null denominator margin is taken as zero, as the Bureau instructs,
  and the denominator says `margin_of_error_controlled: true`.
- `derived: true`, `ratio_id`, `pairing_version`, and both inputs in
  `numerator` and `denominator`: metric code, plain label, release, period,
  value, value status and margin.

Where the provider publishes the rate itself -- the FBI's rate per 100,000,
the Population Estimates Program's births and deaths per 1,000, SAIPE's and
SAHIE's percentages -- the pairing is a `provider_rate`: the route answers
the provider's own rows, `derived: false`, with the provider's row in
`provider_rate`, and no recomputed value appears beside it. Its paging,
scope and filters are the rate metric's.

A `time_cost` pairing (`minutes_of_work_<item>:<area>`, such as
`minutes_of_work_eggs:0200` for the Midwest's eggs; ADR-0009 amendment of
2026-11-06) answers minutes of work: each BLS average price row over the
hourly wage, QCEW's annual average weekly wage over `hours_per_week`, of the
county, state or nation you name in `wage_geo_id` (required; any other kind
refuses it, and a metro is a `422` because QCEW publishes none). The wage is
the price's calendar year, or the newest published year for a newer price,
said in `wage_year` (`same_year` or `newest_published_year`). Each row
carries the price as `numerator`, the wage as `denominator`, and
`wage_geo_id` and `wage_geo_name`. Your `release` pin applies to the price,
never to the wage.

The FBI publishes its rate only for states and the nation. For a county, an
`agency_rate` pairing (`violent_crime_county_agency_rate`,
`property_crime_county_agency_rate`; ADR-0012) answers a rate the warehouse
computes the FBI's way: the offenses reported by the agencies serving only
that county, over those agencies' FBI-published populations, per 100,000,
for one month. The pairing names the FBI rate it stands beside in
`reads_beside`, and `geo_levels` is `["COUNTY"]`; asking it for a state or
the nation is a `422`. Each row is `derived: true`, carries the offenses as
`numerator`, and carries `coverage`:

- `covered_population`: the reporting agencies' FBI population, the
  denominator;
- `linked_population`: every agency serving only this county with a
  published population, reporting or not; `coverage_share` is one over the
  other, and `coverage_floor` is 0.5;
- `contributing_agencies`, `excluded_multi_county_agencies`,
  `non_reporting_agencies`, `unknown_population_agencies` and
  `not_loaded_agencies`, as FBI ORIs.
- `low_report_agencies` and `low_report_note`: when agencies behind the rate
  reported a tenth or less of their usual month and together make up a tenth
  or more of the county's usual offenses (ADR-0012, amendment of
  2026-12-28), they are listed and the note reads "Some police agencies
  reported far fewer crimes than usual this month, so this rate may be too
  low." The value is unchanged; otherwise the list is empty and the note
  `null`.

A month with an agency serving only this county whose reports are not
loaded, no reporting agency, only agencies that also serve other counties,
or coverage under the floor has no value and says why in
`unavailable_reason` (`agencies_not_loaded`, `no_reporting_agency`,
`only_multi_county_agencies`, `coverage_below_floor`), never a zero. An
`agencies_not_loaded` month also leaves `coverage_share` empty: without those
agencies' populations the coverage cannot be judged. Show the coverage beside the figure:
the rate describes the people its reporting agencies cover, not every
resident, and it is not comparable with a Census per-capita figure. Its rows
are ordered by period, county and release, and `newest_per_geography` keeps
each county's newest month whether it has a rate or a refusal. The agencies
come from the FBI's Return A master files (`FBI_UCR:return_a_violent_crime:*`
and `FBI_UCR:return_a_property_crime:*`), which hold every agency; a pairing's
`numerator` names that product.

`total`, `limit` and `offset` page the numerator's (or the provider rate's)
rows in that metric's own `/observations` order; the response's `ratio`
repeats the pairing so a client can name the denominator beside every value
("percent of households, ACS 2019-2023").

### Census PEP spans six decades, and its measures do not

Census PEP publishes one series per decade, each its own product with its
own file, and the warehouse registers all of them. A county's population
therefore runs from 1971 to the current vintage, but the other measures
begin where the Bureau began publishing them:

| Measure | Published from |
| --- | --- |
| `CENSUS_PEP:POPESTIMATE` | July 1971 (July 1980 is absent; see below) |
| `CENSUS_PEP:CENSUSPOP` | April 1970, then each decennial count |
| `CENSUS_PEP:ESTIMATESBASE` | April 2000 |
| `CENSUS_PEP:BIRTHS`, `DEATHS`, `NATURALCHG` | July 2000 |
| `CENSUS_PEP:NPOPCHG`, `RESIDUAL`, the migration components and every rate | July 2000 |

Ask the catalog rather than this table: each measure publishes its own
first and last period, derived from the rows that actually loaded.

Three things follow from reading six publications as one series.

**A decennial count is not a July estimate.** `CENSUSPOP` is the April
enumeration that opens a decade and is a separate measure dated to 1 April.
Alabama's 2010 rows are 4,779,736 counted in April and 4,785,514 estimated
in July; neither is a revision of the other.

**July 1980 is absent, and left absent.** The 1970s table ends at 1979 and
the 1980s table opens on the April 1980 census rather than an estimate, so
the Bureau published no July 1980 county estimate in these products. The
gap is reported rather than interpolated.

**A year published twice answers once.** Decades overlap at their seams and
the Bureau republishes a decade once its following census can close it.
`scope=latest` answers the settled value: an intercensal series before a
postcensal one, then the newest vintage, then the product that publishes
that geography in its own right rather than as a rollup. Every publication
remains readable under `scope=as_released`, and each row names the
`dataset_code` and `vintage` it came from. Autauga County's 2005
population reads 4,569,805 from the intercensal series where the
postcensal file had projected 4,545,049.

The 1980s components of change are not served. The Bureau publishes them
by estimation period rather than by year, and its first and last periods
run 15 and 9 months, which this API's single observation date cannot state
without misreporting the period they cover.

### Reading a USDA ERS row: a classification is a code, not a quantity

`USDA_ERS` serves three USDA Economic Research Service county products:
the 2023 Rural-Urban Continuum Code (`USDA_ERS:rural_urban_continuum_code`,
1-3 metro by metro-area size, 4-9 nonmetro by urban population and metro
adjacency), the 2025 County Typology Codes (twelve flags such as
`USDA_ERS:farming_dependent` and `USDA_ERS:persistent_poverty`, and the
`USDA_ERS:industry_dependence` code), and four Food Environment Atlas
indicators (`USDA_ERS:snap_authorized_stores`, its rate per 1,000 people,
and SNAP households with low access to a store, as a count and a percent).

- **A code or a flag is not a quantity.** `unit` says `code (1-9)`,
  `code (0-5)` or `flag (0/1)`; `dimensions.code_label` carries ERS's label
  for a RUCC code. Averaging or correlating codes is meaningless, so the
  aligned-analysis routes decline this source.
- **`0` is a real "no".** A Typology flag of `0` means the county is not
  flagged. A flag ERS did not set is `not_applicable` with no value:
  `not_computed_for_geography` where ERS computed the attribute for the other
  of Connecticut's two county sets, `not_determined` where ERS wrote `-1`.
- **Atlas gaps keep their reason.** `-9999` is `not_available`, `-8888`
  `county_did_not_exist` (that year), `N/A` `incomplete_data`, an empty cell
  `blank`; each is `missing` with a `null` value, never zero.
- **Editions are not comparable.** ERS says its RUCC and Typology editions
  differ in method; each row names its edition.

### Reading an NCES schools row: a county or state sum of schools

`NCES_CCD` serves county and state figures from NCES's Common Core of Data,
each summed over the public schools NCES's EDGE geocode file places there:
`operating_schools` and `charter_schools` (schools), `student_membership` (students enrolled on or
about October 1), `teacher_fte`
(full-time-equivalent teachers), and `frpl_eligible`, `free_lunch_eligible`,
`reduced_price_lunch_eligible` and `direct_certification` (students). Rows are
labelled with the school year's fall (`year` 2024 is 2024-25, `period_start`
2024-07-01, `period_end` 2025-06-30).

- **It is summed from schools.** NCES publishes schools, not counties. A
  school is placed by EDGE's five-digit county code and its physical state;
  Bureau of Indian Education (operating code 59) and DoDEA (63) schools are
  placed where they stand, never as a state of their own.
- **A partial sum says so.** `dimensions.schools_with_value` and
  `dimensions.schools_without_value` count the placed schools that did and
  did not report, and `dimensions.completeness` is `complete` or `partial`.
  Where no placed school reported, the row has no value and status
  `missing` -- never a zero.
- **Free or reduced-price lunch and direct certification are different
  measures.** Since 2016-17 a state may report either or both; Delaware, for
  example, reports only direct certification. One is never substituted for
  the other, and Community Eligibility Provision schools may report every
  student as free-eligible.

### Reading an FHFA House Price Index row: an index, not a price

`FHFA_HPI` serves the Federal Housing Finance Agency's annual
all-transactions House Price Index for counties:
`FHFA_HPI:annual_change_pct` (percent change from the previous year) and
`FHFA_HPI:hpi_base_2000` (the index, 2000 = 100).

- **It is an index, not a price level.** It tracks repeat sales and
  refinance appraisals of the same houses, on conventional single-family
  mortgages bought or guaranteed by Fannie Mae and Freddie Mac; jumbo,
  FHA/VA, condominium and multi-unit loans are out of scope, so a high-cost
  or rental-heavy county may be thinly covered. It is nominal and not
  seasonally adjusted, and FHFA calls these annual indexes developmental.
  It is not the ACS median home value.
- **A missing index is `missing`, never zero.** FHFA leaves a cell empty
  where a county's sample is too thin; the row says `value_status:
  missing` with a `null` value and `dimensions.missing_reason`
  (`provider_missing`, or `base_year_unavailable` when the county was not
  indexed in 2000). The annual change in a county's first recorded year, or
  after a missing year, is `not_applicable`.
- **The release is the workbook's own "Last updated" date.** FHFA revises
  every year's index in each new file, so a new file is a new release beside
  the old one, and `observation_latest` serves the newest.
- **Required notice:** This product uses FHFA data but is neither endorsed
  nor certified by FHFA. `dimensions.observation_basis` carries it on every
  row.

### Reading a HUD Fair Market Rent or income-limit row: an area's reference value

`HUD_FMR_IL` serves the Department of Housing and Urban Development's Fair
Market Rents (`HUD_FMR_IL:fmr_0br` to `HUD_FMR_IL:fmr_4br`, dollars per
month, efficiency to four bedrooms) and Section 8 income limits
(`HUD_FMR_IL:median_family_income` and the four-person
`income_limit_30_4p`, `income_limit_50_4p` and `income_limit_80_4p`,
dollars per year) for counties.

- **It is the HUD area's value, not the county's.** HUD sets one figure per
  FMR area (a metro area, a HUD metro subdivision or a nonmetropolitan
  county) and repeats it for each county in the area;
  `dimensions.hud_area_code` and `hud_area_name` say which area. It is a
  program reference value, not the ACS median rent or income.
- **`year` is HUD's fiscal year.** `period_start` is October 1 of the year
  before; `dimensions.effective_date` is when that edition took effect
  (income limits take effect on their own date, after October 1).
- **A reissued year is a second release.** When HUD revises a fiscal year's
  FMRs, the revised edition is the release `FY2026-revised` beside
  `FY2026`; `observation_latest` serves the revision, and
  `dimensions.edition` says which edition a row is.
- **The area code is not always there.** HUD's API names an area code for
  metro areas only, so a nonmetropolitan county's row carries its area's
  name and no `hud_area_code`. Rows read through the HUD User API carry
  HUD's required notice in `observation_basis`: "This product uses the HUD
  User Data API but is not endorsed or certified by HUD User."
- **New England towns are not counties.** HUD publishes Connecticut,
  Maine, Massachusetts, New Hampshire, Rhode Island and Vermont by town, and
  a county's towns can sit in different HUD areas, so those rows are not
  served as county values.

### Reading a FEMA row: a modelled loss, or a count of declarations

`FEMA_NRI` serves two FEMA products for counties. From the National Risk
Index: `FEMA_NRI:expected_annual_loss` (all hazards), eighteen per-hazard
losses such as `FEMA_NRI:expected_annual_loss_inland_flooding`, and the
annualized frequency of inland flooding, tornado, wildfire, hurricane and
heat wave. From OpenFEMA: `FEMA_NRI:major_disaster_declarations`,
`FEMA_NRI:emergency_declarations` and `FEMA_NRI:fire_management_declarations`
per county and calendar year, and one count per FEMA incident type, keyed by
the type's own words: `FEMA_NRI:incident_declarations_flood`,
`FEMA_NRI:incident_declarations_hurricane`,
`FEMA_NRI:incident_declarations_severe_storm` and so on. An incident type
FEMA adds is served under its own key with no code change.

- **Expected annual loss is a model, not a measurement.** FEMA multiplies
  annualized frequency, exposure and a historic loss ratio; the unit is
  dollars per year, there is no margin of error, and methods change between
  versions. The release is the NRI version (`December 2025`).
- **A hazard that cannot happen has no number.** Where FEMA rates a hazard
  `Not Applicable`, `Insufficient Data` or `Data Unavailable`, the row is
  `not_applicable` or `missing` with `dimensions.rating` and no value.
- **The NRI's scores and ratings are not served.** Risk scores, social
  vulnerability and resilience are relative ranks, not measures.
- **A declaration count is this warehouse's count.** It counts distinct
  declarations of the type that designated the county in the calendar year
  of the declaration date; `dimensions.declarations` lists them. An
  incident-type count covers all three declaration types (major disaster,
  emergency, fire management), so one declaration counts once. Statewide
  and tribal-area designations are not counted toward a county, and a year
  with no declaration has no row. OpenFEMA still designates Connecticut's
  legacy counties, which the shared geography may not hold.
- **Required notice:** This product uses the Federal Emergency Management
  Agency's OpenFEMA API, but is not endorsed by FEMA.

### Reading an elections row: a two-party share, dated on election day

`ELECTIONS` serves the MIT Election Data and Science Lab's presidential
general-election returns for states and counties as three measures:
`ELECTIONS:president_two_party_republican_share` (percent),
`ELECTIONS:president_two_party_margin` (percentage points) and
`ELECTIONS:president_total_votes` (votes).

- **Two-party, by construction.** The share is the Republican candidate's
  votes over the Republican and Democratic candidates' combined votes; the
  margin is the Republican share minus the Democratic share, so positive
  leans Republican. Third-party votes count only toward the total.
  `dimensions.observation_basis` says so on every row.
- **A candidate is counted once.** Where a candidate stands on several
  ballot lines (New York's fusion lines) the lines are added; where a county
  publishes its vote only by mode (election day, absentee, early) the modes
  are added.
- **Dated on election day.** `period_start` and `period_end` are the
  Tuesday after the first Monday of November; `year` is the election year.
- **`dimensions.leading_party`** is the party of the candidate with the
  most votes in the area (`REP`, `DEM`, `IND` or `OTH`).
- **A missing count is not zero.** A county row MEDSL publishes without a
  vote count is held back, so an area with no row was not published, not
  won by nobody.
- **Not an economic measure.** Nothing here is scored, ranked or combined
  with another source's measure (ADR-0014). Seat holders (who held each
  House, Senate and governor seat, and when) are not observations; they get
  their own routes in a later release.

### Reading an FCC broadband row: reported availability, not subscription

`FCC_BDC` serves the FCC National Broadband Map's own fixed-broadband
availability summaries for the nation, states, counties and places, for
residential units: `share_any_25_3`, `share_any_100_20`,
`share_any_1000_100` (any technology), `share_terrestrial_100_20`,
`share_wired_100_20` (shares of units, 0 to 1) and `residential_units`.

- **It is what providers report they could serve.** Not what households
  subscribe to (that is the ACS broadband subscription measure, a different
  metric) and not a measured speed.
- **`period_start` and `period_end` are the as-of date.** Only December 31
  vintages are served, so `year` has one value per year;
  `dimensions.as_of_date` names it and `dimensions.revision` names the FCC's
  revision of that vintage (`29sep2026`). The FCC republishes a vintage as
  challenges land; each revision is a new release.
- **No units, no share.** Where a geography has no residential units the
  shares are `missing` with no value; a `0` is a reported zero.

### Reading an EPA air quality row: a county figure derived from monitors

`EPA_AQS` serves two county air-quality figures from EPA's AirData annual
monitor files: `EPA_AQS:pm25_annual_mean` (micrograms per cubic meter, under
the 2024 annual PM2.5 standard) and `EPA_AQS:ozone_8hour_4th_max` (parts per
million, the year's fourth-highest daily maximum 8-hour average under the
2015 ozone standard).

- **It is derived, and it is not a design value.** EPA publishes monitors,
  not counties. Each county row is this warehouse's highest value among the
  county's monitors with a complete year, from every measured value with
  exceptional events included. It is not an EPA design value or an
  attainment determination. `dimensions.highest_monitor`,
  `dimensions.complete_monitors` and `dimensions.certification` say which
  monitor and how many.
- **No complete monitor, no row.** A county without a monitor, or whose
  monitors all had an incomplete year, has no row -- never a zero.
- **EPA revises old years.** Each read of a regenerated file is a new
  release (`AirData <year> read <time>`) beside the earlier one.

### Reading a NOAA climate normals row: a 30-year normal, placed by coordinates

`NOAA_NORMALS` serves six county figures from NCEI's U.S. Climate Normals
1991-2020 (annual/seasonal, by station): `annual_mean_temperature`,
`annual_mean_maximum_temperature` and `annual_mean_minimum_temperature`
(degrees Fahrenheit), `annual_precipitation` (inches), and
`annual_heating_degree_days` and `annual_cooling_degree_days` (degree days,
base 65 F).

It also serves seven monthly figures from the monthly by-station archive:
`monthly_mean_temperature`, `monthly_mean_maximum_temperature`,
`monthly_mean_minimum_temperature`, `monthly_precipitation`,
`monthly_snowfall` (inches; only stations that measure snowfall),
`monthly_heating_degree_days` and `monthly_cooling_degree_days`, one row per
county and calendar month, with `dimensions.month` (1 to 12). A monthly row's
period is that month from 1991 to 2020 (January: 1991-01-01 to 2020-01-31),
labelled year 2020 like the annual rows.

- **It is a normal, not a year.** Each row covers 1991-01-01 to 2020-12-31
  and is labelled year 2020; it is not the value of 2020 or of any year, and
  the analysis routes decline it so it is never aligned with annual values.
- **It is derived from stations.** NCEI publishes stations with coordinates,
  not counties. This warehouse places each station in the county boundary
  that contains it, from the boundary vintage named in
  `dimensions.boundary_vintage`, and serves the unweighted mean of the
  county's stations that NCEI flags standard (S) or representative (R) for
  that element. `dimensions.station_ids` and `dimensions.station_count` say
  which.
- **No eligible station, no row.** A county with no S or R station for an
  element has no row, never a zero. A withheld station normal (NCEI flags
  `M`, `V`, `Y`) carries no number; an `X` normal is NCEI's rounded zero and
  keeps its flag.

### Reading a NOAA Storm Events row: events reported in a place and year

`NOAA_STORM_EVENTS` serves counts of hazardous weather events from NCEI's
Storm Events Database, 1950 onward, for counties, states and the nation:
one measure per event type as NCEI names it (`storm_events_tornado`,
`storm_events_thunderstorm_wind`, `storm_events_flash_flood` ...), all types
(`storm_events_all_types`), and six impact sums
(`storm_event_deaths_direct`, `storm_event_deaths_indirect`,
`storm_event_injuries_direct`, `storm_event_injuries_indirect`,
`storm_event_property_damage`, `storm_event_crop_damage`). One row per place,
year and measure; the period is the calendar year of the event's begin date.

- **Which types a year can hold.** 1950-1954 tornado only; 1955-1995
  tornado, thunderstorm wind and hail; 1996 onward all 48 types of NWS
  Directive 10-1605. In a year that records a type, a place with no row had
  no such event reported; outside it the type was not recorded.
- **Where an event counts.** A county counts the events reported for it and
  the events reported for an NWS forecast zone that includes part of it
  (`dimensions.county_reported` and `dimensions.zone_reported`). A zone event
  counts in every county of the zone, and only when its zone code and name
  match a published NWS zone-county file; other zone events count at state
  and nation level only.
- **Deaths, injuries and damage are not split.** A county's figures sum the
  events reported for that county only. A blank figure is not reported and
  is not counted; `dimensions.events_counted` is how many events had it.
  Dollars are as reported in the event's year.
- **The current year is partial.** `dimensions.coverage_note` names the NCEI
  file the figure is counted from while NCEI is still adding events.

### Reading a NOAA nClimDiv row: a county month as NCEI publishes it

`NOAA_CLIMDIV` serves six monthly county series from NCEI's nClimDiv county
files, from January 1895: `monthly_precipitation_total` (inches),
`monthly_average_temperature`, `monthly_maximum_temperature` and
`monthly_minimum_temperature` (degrees Fahrenheit; the maximum and minimum
are averages of daily maxima and minima), and `monthly_heating_degree_days`
and `monthly_cooling_degree_days` (degree days, base 65 F; NCEI publishes
these for the 48 contiguous states only). One row per county and calendar
month, with `dimensions.month` (1 to 12); the period runs from the first to
the last day of that month.

- **It is NCEI's county value.** NCEI derives it from its 5 km nClimGrid
  grid, interpolated from GHCN-Daily stations; this warehouse does not
  average stations for it. `dimensions.value_source` is the text NCEI
  wrote.
- **Recent months change.** NCEI revises the latest two calendar years
  every month. `/api/v1/observations/releases` returns each value a later
  release replaced, with the file name (`nClimDiv climdiv-pcpncy-v1.0.0-20261105`)
  as the release.
- **A month NCEI has not published has no row.** The files write a missing
  marker for months not yet published; it is never served as a value.
- **Monthly only.** Months are not added or averaged into a year here.

### Reading a Monthly Treasury Statement row: a federal fiscal year as Treasury publishes it

`TREASURY_MTS` serves the lines of the Monthly Treasury Statement's Table 9
for the nation (`us:1`): federal receipts by source (`receipts_individual_income_taxes`
to `receipts_total`) and outlays by budget function (`outlays_national_defense`
to `outlays_total`), in US dollars and cents. One row per line and federal
fiscal year; `period_start` is October 1 of the prior calendar year and
`period_end` is September 30.

- **It is the September statement's fiscal-year-to-date column.** The
  fiscal-year value is read as Treasury published it, never added up from
  months. A fiscal year with no September statement yet has no row.
- **Federal government only.** These are the federal government's own
  receipts and outlays, not state or local spending, and not where the money
  was spent. Outlays are net of offsetting collections, so a line (such as
  undistributed offsetting receipts) can be negative.
- **Recent months change.** Each read re-reads the three months before the
  newest statement; `/api/v1/observations/releases` returns a restated
  fiscal-year total beside the one it replaced.
- **Shares and months live in the warehouse view.** `gold_treasury_mts.outlays_by_function`
  holds each budget function's share of total outlays for fiscal years, the
  open fiscal year to date, and each month.

### Reading a USAspending row: federal award money by place of performance

`USASPENDING` serves federal award obligations as USAspending.gov publishes
them by place of performance: `federal_award_obligations` (every award) and
one measure per award type group (`federal_award_obligations_contracts`,
`_grants`, `_direct_payments`, `_loans`, `_other_assistance`), in US dollars
and cents, for states (`STATE`, the 50 states, DC and the territories) and
counties (`COUNTY`). One row per measure, place and federal fiscal year;
`period_start` is October 1 of the prior calendar year and `period_end` is
September 30. Fiscal 2008 is the first year USAspending answers.

- **Where the work is performed, not where the money is felt.** Pass-through
  grants sit with the state agency that receives them, and some payments
  (Medicare) where the claims processor is, so a county can show far more
  than its residents receive. Each row's `observation_basis` says so.
- **Award obligations, not all federal spending.** Salaries and most
  interest are not awards. For the federal budget as a whole see
  `TREASURY_MTS`.
- **Separate from local government spending.** `CENSUS_GOVFIN` reports what
  the governments in a place spend; this is federal money awarded there.
  Never add the two.
- **Awards with no recorded place are kept but never served.** USAspending
  answers them under an empty code; they are in the warehouse, not on any
  place.
- **Recent years change.** Agencies keep reporting the current and prior
  fiscal years, so each run re-reads them; `/api/v1/observations/releases`
  returns a restated amount beside the one it replaced.
- **Shares live in the warehouse views.** `gold_usaspending.awards_by_award_type`
  and `gold_usaspending.awards_by_agency` hold each group's and each awarding
  agency's share of a place's all-award total, with the reason when that
  total is not published.

### Reading a LEHD LODES row: jobs where people live and where they work

`CENSUS_LODES` serves the Census Bureau's LEHD Origin-Destination Employment
Statistics (LODES8) for every county and state: `CENSUS_LODES:resident_workers`
(jobs held by people living there), `CENSUS_LODES:jobs` (jobs located there),
`CENSUS_LODES:live_and_work`, `CENSUS_LODES:inbound` (jobs there held by
people living elsewhere) and, for counties, `CENSUS_LODES:outbound_in_state`
(jobs elsewhere in the state held by people living there). The unit is
`jobs`, counting all jobs (`JT00`), not people: one person can hold two.

- **It is this warehouse's sum, not a Bureau county figure.** LODES
  publishes census blocks only; each county and state value is the sum of
  the state's block rows, and `dimensions.observation_basis` says so. The
  Bureau protects those blocks (noise for workplaces, synthesized residence
  locations), so every value is a protected estimate.
- **`live_and_work + inbound = jobs`** for a county. A state's
  `live_and_work` is every in-state commute and its `inbound` the jobs held
  by people living in another state. Out-of-state outflow is not served.
- **A state-year with no workplace file has no workplace row**, never a
  zero: Alaska publishes none from 2017 and Michigan none for 2022-2023, so
  those years serve `resident_workers` only.
- **The release is the state's data vintage** (`YYYYMMDD_HHMM`). A newer
  vintage is a new release beside the old one, and `observation_latest`
  serves the newest.

### Reading a County Business Patterns row: employer establishments, mid-March

`CENSUS_CBP` serves the Census Bureau's County Business Patterns: employer
establishments, employment in the pay period including March 12,
first-quarter payroll and annual payroll, for the nation, every state and
every county, by two-digit NAICS sector and in total. A metric code is
`CENSUS_CBP:<measure>:<sector>`, for example `CENSUS_CBP:emp:72` (employees
in Accommodation and food services) or `CENSUS_CBP:est:total`.

- **It counts employer establishments only.** The self-employed, private
  households, railroads, crop and animal production and most government
  employees are out of scope; `dimensions.observation_basis` says so on
  every row. It is not QCEW's count of covered jobs or the ACS's count of
  employed residents, and the three are separate metrics.
- **Payroll is in thousands of dollars**; `unit` says which measure is
  which.
- **Employment and payroll carry noise.** The Bureau adds noise to protect
  establishments; `uncertainty.noise_flag` is `G` (under 2%), `H` (2 to
  under 5%) or `J` (5% or more). Establishment counts carry none.
- **A withheld cell is not a zero.** Through 2016 a cell that would
  disclose an establishment is `D`; it is `value_status: withheld` with a
  `null` value although the file writes `0`, and
  `dimensions.employment_range` keeps the Bureau's size-range letter. From
  2017 a cell of fewer than three establishments is not published at all,
  so a sector with no row is not published, never zero.
- **There is no place grain.** CBP publishes counties, not places.

### Reading a BEA row: current, chained or per capita

`BEA` serves the Bureau of Economic Analysis's regional economic accounts for
the nation, every state and every county: personal income in total and per
capita, its major components, earnings by industry, and county GDP. A
metric code is `BEA:<table>:<line>`. For example, `BEA:CAINC1:3` is per
capita personal income and `BEA:CAGDP1:1` is real GDP.

- **Read `dimensions.dollar_basis` before comparing two rows.** It is
  `current_dollars`, `chained_dollars` (real, in chained 2017 dollars),
  `per_capita_current_dollars` or `persons`. Real and current-dollar GDP are
  separate metrics and nothing here mixes them. Most dollar lines are in
  thousands of dollars; `unit` says which.
- **Per capita income uses BEA's own population** (`BEA:CAINC1:2`), not the
  ACS or PEP figure, so dividing personal income by another source's
  population will not reproduce it.
- **This is not ACS income.** ACS median household income is a survey of
  residents; BEA personal income is an account that includes transfer
  receipts and employer contributions. The two are separate metrics and are
  never combined.
- **BEA revises earlier years with every release.** Each row's release is
  BEA's release date, read from the file. `scope=as_released` lists each
  release beside the one it revised.
- **A withheld cell is not a zero.** `(D)` (withheld to avoid disclosing an
  individual business), `(NA)`, `(NM)` and `(L)` are `withheld`,
  `not_available`, `not_meaningful` and `below_threshold`, with a `null`
  value; `dimensions.value_source` keeps the code.
- BEA's regions and its combined areas, such as the Virginia independent
  cities merged with their surrounding county, are not served: they are not
  counties.
- **A metro's income is summed from its counties, and says so.** BEA
  publishes no metro rows for county income, so the warehouse adds up each
  metro's counties as BEA does. Those rows carry
  `dimensions.derivation`: `sum_of_member_counties` for a summed line,
  `ratio_of_member_county_sums` for per capita income (summed income over
  summed population). It is `null` on every figure BEA published. Chained
  dollars are never summed, so a metro has no real GDP here.

### Price levels, regional and metro prices

Three sources describe what things cost below the nation, and none of them
publishes a county's prices. A county page shows the figure of the area that
contains it, labelled as that area.

- **BEA regional price parities** (`BEA:SARPP:<line>`, `BEA:MARPP:<line>`,
  `BEA:PARPP:<line>`, `dimensions.dollar_basis` `price_level_us_100`) are
  price levels relative to the nation's all-items level, which is 100: line
  1 all items, 2 goods, 3 housing, 4 utilities, 5 other services. A parity is
  comparable across areas within one year and is **not inflation**. There is
  no grocery line; food is inside goods. States are `STATE`, metropolitan
  areas are `METRO` (`geo_id` `cbsa:<OMB code>`, the July 2023 delineation),
  and the nation's and each state's metropolitan and nonmetropolitan
  portions are `PROVIDER_AREA` (`area:bea:<code>`). A portion that does not
  exist -- Delaware has no nonmetropolitan county -- is `not_meaningful` with
  a `null` value, never a price level of zero.
- **BLS regional and metro prices** add the CPI's food at home, gasoline,
  food and energy indexes, and average prices in dollars (gasoline, eggs,
  milk, bread, ground beef, chicken, bananas, coffee), for the four Census
  regions (`CENSUS_REGION`, `region:<1-4>`), nine divisions
  (`CENSUS_DIVISION`, `division:<1-9>`) and BLS's 23 metro areas
  (`PROVIDER_AREA`, `area:bls_cpi:<code>`, BLS's own definitions, not
  matched to a CBSA). Each metric is one series in one area. An area index
  is relative to its own base period, which `unit` states, so index levels
  are **not comparable across areas**: compare percent changes. Average
  prices are dollars and are comparable. Most metros are published every
  other month; a month BLS does not publish has no row.
- **EIA weekly retail gasoline** (`EIA:EPMR` regular, `EIA:EPMM` midgrade,
  `EIA:EPMP` premium, `EIA:EPM0` all grades) is the price in U.S. dollars
  per gallon for the week starting `period_start` (a Monday), from EIA's
  EIA-878 survey: the nation (`NATIONAL`), nine states (`STATE`), and EIA's
  Petroleum Administration for Defense Districts, their sub-districts and ten
  cities (`PROVIDER_AREA`, `area:eia:<code>`; a city's price is EIA's city,
  not a metro area). `dimensions.duoarea` and `dimensions.series_id` are
  EIA's own codes. A week with no reported price is `missing` with a `null`
  value. EIA publishes no release identity, so `release` is the day the
  warehouse read the week, and a week EIA later revised is a second reading
  under `scope=as_released`. Source: U.S. Energy Information Administration,
  Gasoline and Diesel Fuel Update.

### Reading a QCEW row: jobs located here, by industry and ownership

`BLS_QCEW` serves the Bureau of Labor Statistics Quarterly Census of
Employment and Wages for the nation, every state and every county. A metric
code is `BLS_QCEW:<measure>:<industry>:<ownership>`. For example,
`BLS_QCEW:employment:10:0` is employment in all industries with total
covered ownership, and `BLS_QCEW:avg_weekly_wage:62:5` is the average weekly
wage in private health care and social assistance. Every row carries the
industry and ownership as `dimensions.industry_code`/`industry_title` and
`dimensions.own_code`/`ownership_title`, so no row reads without them.

**These are jobs located in the area, not residents who work.** QCEW counts
employment where the employer reports it, from unemployment-insurance
records; `dimensions.observation_basis` says so on every row. The `BLS`
LAUS measures count residents who are employed, wherever they work. A county
with a large employer and few residents has more QCEW jobs than LAUS
employed residents. The two are different quantities, so do not subtract
one from the other or add them.

- `employment` is published per month: a quarter's row is three rows, one
  for each month, each with its own `period_start` and `period_end`.
- `establishments`, `total_wages` and `avg_weekly_wage` are quarterly.
- `annual_avg_*` and `total_annual_wages` are the provider's own annual
  averages, separate metrics from the quarterly ones and never derived here.
- A cell QCEW did not disclose has `value_status` `withheld`, a `null`
  value and `dimensions.disclosure_code` `N`. It is not zero. A
  `not_published` row (code `-`) is the same.
- A row's `release` is the time the warehouse read the file, because the
  interface names no release. A file whose bytes changed is a new release
| IRS SOI migration | the time the warehouse read the file | **Not an SOI publication.** The files name no release, so the identity is the read; a file whose bytes differ from the one held is a new release, and one that matches adds nothing |
  beside the old one, readable with `scope=as_released`.

### Reading a permits row: authorized, not built

`CENSUS_BPS` serves the Census Bureau's Building Permits Survey: new privately
owned housing units authorized by building permits, with the buildings and
the valuation of construction authorized, for the nation, every state,
every county and every permit-issuing place. A metric code is
`CENSUS_BPS:<measure>:<structure type>:<frequency>`. For example,
`CENSUS_BPS:units:5_plus_units:monthly` is units authorized in buildings of
five or more units, each month.

- **An authorization is not a start or a completion.** A permitted unit may
  be built later or never. `dimensions.observation_basis` says so on every
  row, and FRED's national `HOUST` (starts) is a different quantity.
- **The value is the Bureau's estimate, which imputes for jurisdictions that
  did not report.** `dimensions.reported_value` is what jurisdictions
  reported themselves. The two are kept apart, and nothing here subtracts
  one from the other.
- **Monthly and annual are separate metrics.** The annual figure is the
  Bureau's own (the December year-to-date county and state files and the
  annual place files), not a sum computed here.
- **Places are annual only, from 2007, and only permit-issuing ones.** A
  place that reported no month of the year has `value_status`
  `not_reported`, a `null` value and `dimensions.months_reported` `0`; its
  zeros in the file are not served as zeros. Unincorporated remainders and
  New England towns without a place code are not served.
- **State and national rows carry buildings and units, not valuation.** The
  state file states valuation in thousands of dollars, so it is not mixed
  with the dollars the county and place files use.
- A jurisdiction missing from a month's file has no row for that month. It
  is never a zero.

### SAIPE and SAHIE are model-based estimates, not survey estimates

`CENSUS_SAIPE_SAHIE` serves the Census Bureau's Small Area Income and Poverty
Estimates (`saipe`) and Small Area Health Insurance Estimates (`sahie`):
poverty rates and counts, median household income, and the uninsured share
and count of people under 65, for the nation, every state and every county,
every year. A metric code is `CENSUS_SAIPE_SAHIE:<dataset>:<measure>` -- for
example `CENSUS_SAIPE_SAHIE:saipe:SAEMHI` for median household income.

They resemble ACS figures and are not ACS figures. Each is a model-based
annual estimate that combines survey data with administrative records, and
`dimensions.estimate_method` says so on every row
(`model-based annual estimate (SAIPE)`). An ACS 5-year estimate describes a
five-year period; a SAIPE estimate describes one year. Show them side by side
with their own labels rather than substituting one for the other.

Every row carries the Bureau's 90 percent interval and margin of error under
`uncertainty` (`confidence_lower`, `confidence_upper`, `margin_of_error`).
SAHIE rows are the all-incomes, both-sexes, all-races figure for people under
65; no other SAHIE category is served yet. A row's `release` is the time the
warehouse read the Bureau's response, because the API names no release; a
changed response is a new release beside the old one, readable with
`scope=as_released`.

### Government finance: Census figures, county-area sums and fiscal years

`CENSUS_GOVFIN` serves the Census Bureau's state and local government
finances: taxes by type, charges, own-source revenue, aid between
governments and debt, in thousands of dollars (QTAX in millions). A metric
code is `CENSUS_GOVFIN:<dataset>:<measure>:<government level>` -- for
example `CENSUS_GOVFIN:asslgf:taxes_total:state_and_local` for a state's
state and local taxes, or `CENSUS_GOVFIN:cog_units:taxes_total:local` for a
county area's local government taxes.

- `dimensions.derivation` says whose figure it is: `census_published` for
  Census's own state and national figures, `county_area_rollup` for the
  warehouse's sum of the local governments Census places in a county, and
  `state_local_rollup` or `state_government_units` for a state summed from
  its unit records. `government_count` is how many governments a sum holds.
- A government spanning counties is counted whole in its Census home county,
  so a county area's taxes were collected in that county, not necessarily
  paid by its residents.
- County areas exist only for Census of Governments years (2002, 2012, 2017,
  2022). `record_coverage = reported_only` marks 2002, whose file left out
  the governments Census imputed; it reads low beside later years.
- `period_start` is January 1 of the year a fiscal year ends in, and
  `dimensions.period_label` says "fiscal year ending in 2022". Most states'
  fiscal 2022 ran from July 2021 to June 2022.

### Taxes and public money for one place, and governors' fiscal change

Two derived reads (taxes-and-public-money T-6) answer the place pages'
"Taxes and public money" group and the state pages' governor table. Both are
scoped to one place and follow ADR-0014's fiscal section: each measure on its
own, no score or rank, fiscal years dated by the calendar year they end in,
taxes "collected in" a place, payments read one way round. Every value is
text; null is missing, with `unavailable_reason`, never zero.

`GET /api/v1/public-money?geo_id=` takes the nation (`us:1`), a state
(`state:NN`) or a county (`state:NN|county:NNN`), anything else is 422, and
answers for the place, its state and the nation (`levels`):

- `payments`: BEA CAINC35 program receipts as shares of CAINC1 personal
  income for the newest year the place publishes, the same year for every
  level. Programs are grouped in six; `other` is BEA's total less the named
  programs, and is null rather than negative when their releases differ.
- `income_sources`: earnings and the rest, dividends-interest-rent and
  payments as shares of personal income (CAINC4 lines 46 and 47 over CAINC1
  line 1); earnings is 100 less the other two, BEA's line 45 in effect.
- `federal_tax_rate`: the `income_tax_share_of_agi` pairing over every year
  each level publishes (counties from 2010, the nation from 2020).
- `tax_burden`: `gold_census_govfin.tax_burden` -- state and local taxes for a
  state and the nation every fiscal year, a county area's local governments
  in Census of Governments years only. The two are different measures and a
  reader should not draw them on one line.
- `property_tax`: the `property_tax_to_home_value:acs5` pairing for the
  place's newest five-year period, with its derived margin.

`GET /api/v1/governor-terms?geo_id=state:NN` serves
`gold_elections.governor_term_fiscal`: one item per governor tenure
(consecutive terms of one holder and party joined), newest first. Each
`fiscal` entry is one measure's window -- the last full year before the
tenure to its last full year, or "so far" to the newest year the state and
nation both publish -- with the state's change, the nation's, and
`net_change` (state minus nation, in points). A completed tenure whose end
year is unpublished says `end_year_not_published` and is never moved to a
nearby year. `tax_mix` holds the shares of state and local taxes from
property, general sales, income and other taxes in the window's last year.

`GET /api/v1/where-money-goes?geo_id=` serves where public money goes for
the nation (`us:1`), a state or a county. There is one `layers` entry for each
government level, each read from its own gold view for one year, with
`lines` ordered by amount, largest first, and each line's `share_pct` of that
layer's own `total`:

- `federal_outlays` (the nation only): `gold_treasury_mts.outlays_by_function`,
  the newest fiscal year with a September statement, in US dollars.
- `state_local_spending`: `gold_census_govfin.spending_mix`. For the nation
  and a state this is state and local governments (`asslgf`), every fiscal
  year. For a county it is the local governments in the county area
  (`cog_units`), in Census of Governments years only. Amounts are in
  thousands of US dollars, and the shares add to 100.
- `federal_awards_by_type` and `federal_awards_by_agency` (a state and a
  county): `gold_usaspending.awards_by_award_type` and `awards_by_agency`,
  for the newest federal fiscal year that ended more than a year ago, in US
  dollars. Agencies keep reporting a year for months after it ends, so a
  newer ended year is named in the layer's `notes`, not served. Obligations USAspending lists with no agency count in the total but in no
  agency.

A layer with nothing to serve has empty `lines`, a null `total` and an
`unavailable_reason`. The layers are separate figures and are never added
together. The response's `caveats` say so with every answer.

### Reading a row honestly

Each row carries typed core fields plus the source's **declared** published
fields — `dimensions` is a reviewed set, not the serving relation's column
list, and `/catalog/capabilities` answers which fields it holds per source
under `observation_dimensions`. Read it once at startup, the way you read
`observation_filters`. When you need a relation's full shape, the
source-scoped routes serve it; that is what they are for.

- `value` is **text**, to preserve provider precision. Parse it yourself.
- `value` is **text**, and `null` whenever the source published no usable
  number — never zero. **Nothing is ever coerced to zero.**
- **Two source shapes, and `publishes_value_status` on
  `/catalog/capabilities` tells you which you are reading.** Where it is
  `true` (CDC, FBI UCR, USDA NASS, **Census ACS, BLS**), an unpublished figure
  arrives as a row with `value: null` and a `value_status` saying why in the
  source's own vocabulary — `suppressed`, `withheld`, `not_reported`,
  `absent`, `missing`, each source's own word. Where it is `false` (FRED,
  Census PEP), the serving relations carry only published numbers: `value` is
  never null, `value_status` is always null, and a period the source published
  **without** a usable number is *absent from the series* rather than present
  and marked. If you chart a history from one of those sources, a gap is a gap
  — do not draw across it as though the period were continuous with its
  neighbours. The flag is on the metric resource too, so a client that
  searched the catalog does not have to enumerate sources to learn the shape
  of its own rows.

  > **Census ACS and BLS changed shape.** They used to be on the `false` side,
  > and a cell Census suppressed was simply not in the response. It is a row
  > now, with `value: null` and a `value_status`. On the internal warehouse
  > that is **31,481,530 additional ACS rows** — just under a third of the
  > fact table — so a client that paged an ACS series and assumed every row
  > carried a number will now see nulls where it saw nothing. That is the
  > point: a value the Bureau withheld and a geography that was never
  > published are different facts, and they used to give the same answer.
  > Read `publishes_value_status` rather than assuming; it is why the flag
  > exists.
- `dimensions` carries the source's declared fields under the source's own
  published names — CDC strata and footnotes, FBI subject/offense/program,
  NASS commodity/domain/practice, Census dataset and vintage. The exact set
  per source is `observation_dimensions` on `/catalog/capabilities`, derived
  from the same declaration the rows are built from, so a field added to it
  reaches both at once and you never have to infer the shape from a row you
  happened to read.
- `uncertainty` is `null` when the source publishes none, and otherwise
  carries only the fields that source publishes — the rest stay `null`.
  Census ACS publishes `margin_of_error` and `margin_of_error_pct`; Census
  SAIPE and SAHIE publish `confidence_lower`, `confidence_upper`,
  `margin_of_error` and `margin_of_error_pct`; CDC
  publishes `confidence_lower` and `confidence_upper`; USDA NASS publishes
  `cv_value` with `cv_status` and `cv_symbol`, which is how it says an
  estimate is unreliable; County Business Patterns publishes `noise_flag`
  (`G`, `H` or `J`). Read them before treating a value as precise.
- `coverage` is `null` unless the source publishes a reporting basis. FBI UCR
  does: `participation_status` (a month nobody reported is `not_reported`
  with a `null` value, not zero crime), `coverage_percent` and
  `coverage_basis` for how much of the period was reported, and `population`,
  `participated_population` and `population_denominator` for what the count
  rests on.
- `release`, `as_of`, `source_record_id`, and `capture_id` trace a row back to
  its publication. What `release` *identifies* differs by source, because the
  providers differ, and the table below says so per source rather than
  leaving you to infer it.

### Reading an MVP-shaped row

The ten MVP-shaped operations answer `ObservationDashboard`: a flat row of 32
fields, **all of them optional**. It predates the neutral envelope above and
is kept as the shape `apps/web` consumes. Two things about it will mislead a
client that reads it as though it were `NeutralObservation`.

**Four fields are duplicates of four other fields.** They are the same value
under two names, projected by the same `SELECT`. Read the left column; the
right column is the MVP spelling, kept so nothing breaks, and marked
`deprecated: true` in the OpenAPI document so a generated client says so too.

| Read this | Not this | Why |
| --- | --- | --- |
| `source_code` | `source` | Same value. `source_code` is the glossary identity every other resource uses |
| `units` | `unit` | Same value |
| `dataset_code` | `dataset` | Same value |
| `vintage_year` | `vintage` | Same value, and `vintage_year` is an **integer** while `vintage` is that integer rendered as text |

`release_date` is a fifth repetition — it is `as_of_date` under another name —
and is not marked, because unlike the four above neither spelling is the
odd one out: `as_of` is what the neutral envelope calls it, and `release_date`
is what the MVP called it.

**A field this source does not publish is a typed `null`, not an absent key.**
Every row carries every column, so `margin_of_error: null` on a BLS row means
"BLS publishes no margin of error", never "this observation happens to have
none". Which fields that applies to is a property of the source, not of the
row:

| Source | Source-scoped route | Always `null` on that route |
| --- | --- | --- |
| Bureau of Labor Statistics | `/bls/observations/{latest,timeseries}` | `dataset`, `dataset_code`, `margin_of_error`, `margin_of_error_pct`, `vintage`, `vintage_year` |
| Census American Community Survey | `/census/observations/{latest,timeseries}` | `seasonal_adjustment_status` |
| Federal Reserve Economic Data | `/fred/observations/{latest,timeseries}` | `dataset`, `dataset_code`, `margin_of_error`, `margin_of_error_pct`, `vintage`, `vintage_year` |
| Census Population Estimates Program | `/pep/observations/{latest,timeseries}` | `seasonal_adjustment_status` |

That table is derived from the serving registry's own capability flags, not
maintained by hand, so a source whose published surface changes moves this
table with it.

The cross-source pair `/observations/{latest,timeseries}` reads union views
rather than the per-source relations, and they differ on one point: there,
a BLS row's `dataset_code` and `dataset` carry the BLS program code and a
FRED row's carry the literal `fred`, instead of being `null`. Everything else
in the table holds on both.

### What a release identifies, per source

A release identity is only as strong as what the provider publishes. Three
kinds appear here, and conflating them is the mistake this table exists to
prevent:

| Source | `release` is | What it means |
| --- | --- | --- |
| Census ACS | `vintage_year` | The provider's estimate vintage. Two vintages are two ACS publications of the same period, which is why an ACS history is read per vintage |
| CDC | `release_watermark` | The provider's own release identity, carried through from the capture |
| FBI UCR | the release key | The provider's dataset release, with its own refresh date |
| USDA NASS | `release_watermark` | The provider's validated release |
| Census PEP | the release date | The Bureau's published release date for that vintage |
| USDA ERS | the product, edition and the time the warehouse read the file | **Not an ERS release identity.** ERS replaces files in place and names no release, so a replaced file is a new release beside the old one |
| NCES schools | `CCD <school year> v<release> read <time>` | NCES's release (`1a`, `2a`) from the file name plus the read; a later release supersedes an earlier one for the same school year |
| HUD Fair Market Rents and income limits | the fiscal year and edition (`FY2026`, `FY2026-revised`) | HUD's own fiscal-year label; a reissued year is a second release beside the first |
| FHFA House Price Index | the workbook's "Last updated" date | FHFA's own date in the file; a second file of the same date with different bytes is that date with `.2` |
| FEMA National Risk Index | the NRI version (`December 2025`) | FEMA's own version label; declaration counts take the date of the OpenFEMA refresh the warehouse read |
| Elections (MEDSL) | `MEDSL <file name>` (`MEDSL countypres_2000-2024.csv`) | MEDSL's own file, whose name carries the span it covers; a corrected file under the same name is a new read that replaces the old as current |
| FCC broadband | `BDC <as-of> rev <revision> read <time>` | The FCC's vintage and its revision date from the file name, plus the read; a new revision is a new release |
| EPA air quality | `AirData <year> read <time>` | **Not an EPA release identity.** EPA regenerates the annual files in place, so each read of a changed file is a new release |
| NOAA climate normals | `Normals 1991-2020 <archive version> read <time>` | NCEI's archive version (`v1.0.1 (c20230404)`) plus the read; a new version is a new archive, registered before it is read |
| NOAA Storm Events | `Storm Events <file name>` | The day NCEI created the year's file, in its name (`StormEvents_details-ftp_v1.0_d2024_c20260728.csv.gz`); a restamped year is recounted |
| NOAA nClimDiv | `nClimDiv <file name>` | NCEI's release day and version in the file name (`climdiv-pcpncy-v1.0.0-20261105`); a month a later release changes is kept as replaced |
| Monthly Treasury Statement | `MTS <statement month> read <date>` | Treasury's statement month plus the day the warehouse read it; Treasury restates a recent month in place, and a restated line read again is a second release |
| USAspending | `USAspending FY<year> read <date>` | **Not a USAspending publication.** The search API names no release, so the identity is the fiscal year plus the day the warehouse read it; an amount a later read changes is kept as replaced |
| Census LEHD LODES | the data vintage | The state's `version.txt` vintage; a corrected vintage is a new release beside the old one |
| Census County Business Patterns | the time the warehouse read the file | **Not a Bureau publication.** The files name no release, so the identity is the read; a corrected file is a new release beside the old one, and one whose bytes match adds nothing |
| Census SAIPE/SAHIE | the time the warehouse read the response | **Not a Bureau publication.** The timeseries API names no release, so the identity is the read; a read whose bytes differ from the one held is a new release, and one that matches adds nothing |
| Census Building Permits | the time the warehouse read the file | **Not a Bureau publication.** The files name no release, so the identity is the read; a file whose bytes differ from the one held is a new release, and one that matches adds nothing |
| BLS QCEW | the time the warehouse read the file | **Not a BLS publication.** The open-data interface names no release, so the identity is the read; a file whose bytes differ from the one held is a new release, and one that matches adds nothing |
| BEA | the release date | BEA's release date, from the "Last updated" line of the file |
| BLS | `as_of` — the date the warehouse read the series | **Not a BLS publication.** The BLS response carries no release identity at all, so the honest identity is the read: the date this row's value was ingested |
| FRED | `as_of` — the date the warehouse read the series | **Not a FRED publication.** FRED publishes a revision window (`realtime_start`/`realtime_end`), and served rows now carry it — but the silver layer keeps one revision per observation, so the window on a row tells you which vintage that value belongs to, not the series' full revision history |

`realtime_start` and `realtime_end` on a FRED row are FRED's own vintage
window for that value: the period during which FRED considered it current. A
row ingested before the warehouse began capturing the window carries no dates
and reads as `0001-01-01` in the relation's keys — that is a fact about the
row, not a default, and those rows are not backfilled.

For BLS and FRED, then: a new release appears when a value is ingested that
differs from the one held, and re-serving the warehouse does not create one.
That distinction is load-bearing — the serving layer re-serves changed years
in chunks, and it used to stamp each row with the day its chunk was written,
so `/observations/releases` listed a "release" for every day a chunk happened
to be re-served and a full re-serve collapsed them all into one. It now
reports the ingestion behind each row, so `scope=as_released` lists one
release per distinct ingestion and `newest_release_per_period=true` settles
on the newest *value*, not the newest write.

### How a source identifies its metrics

A metric code is `SOURCE:<key>`, where the key is whatever that source's
publisher declares. Two shapes exist, and the catalog is what tells you which
you are holding — `source_object_type` on the metric's catalog row is
`series` or `measure`.

**BLS LAUS is published per measure.** The Local Area Unemployment Statistics
program codes a program, an area, and a measure into every series id
(`LAUCN010010000000003` is the unemployment rate for Autauga County, Alabama),
so publishing per series gave one metric per place and no BLS metric that
spanned geographies. LAUS therefore publishes seven measure-level metrics
whose observations span every published state and county:

| Metric code | Measure | Grains |
| --- | --- | --- |
| `BLS:LAU:UNEMP_RATE` | Unemployment rate | State, county |
| `BLS:LAU:UNEMP_LEVEL` | Unemployment level | State, county |
| `BLS:LAU:EMP_LEVEL` | Employment level | State, county |
| `BLS:LAU:LABOR_FORCE` | Labor force level | State, county |
| `BLS:LAU:EMP_POP_RATIO` | Employment-population ratio | State |
| `BLS:LAU:LFPR` | Labor force participation rate | State |
| `BLS:LAU:CNIP` | Civilian noninstitutional population | State |

The BLS series id is still on every row, under `dimensions.series_id`, so
lineage back to the provider's series is never lost. Grains are read from the
published rows, so `valid_geo_grains` on the catalog row is the authority —
do not assume every LAUS measure reaches counties.

The series-level LAUS codes are **retired catalog rows**: an existing link to
`BLS:LAUCN010010000000003` still resolves through
`GET /catalog/metrics/{metric_code}` and reports `freshness_state: "retired"`,
and `active_only=true` hides it from search. It no longer answers
observations, and the metric resource says so the way a client can act on:
a retired metric answers `served_by_neutral_routes: false` with
`observation_routes: []` and `observation_filters: []`, because no route
would answer it. `observation_dimensions` stays — it describes the rows the
warehouse published, which retirement does not withdraw. A saved
configuration or an evidence-packet block naming a retired metric is refused
on write and reported invalid on read, with a reason that says `retired`
rather than "not a published metric": the catalog entry is published, its
observations are not served.

Every other BLS program (CES, CPI, JOLTS, and the CPS national series) is
fixed-coded per series and keeps its series identity, so
`BLS:CES0000000001` is unchanged. The national CPS unemployment rate
(`BLS:LNS14000000`) stays a separate metric from `BLS:LAU:UNEMP_RATE`: it is a
different survey and seasonally adjusted, and BLS claims no comparability
between them.

### The geography vocabulary served rows carry

`geo_level` on a served row is always one of `NATIONAL`, `STATE`, `COUNTY`,
`PLACE` (Census PEP and Census ACS), `TRACT` (Census ACS 5-year), or `AGENCY`
(FBI UCR), and a metric's `valid_geo_grains` in the catalog uses the same six
words — so a grain read
from the catalog can be sent straight back as the `geo_level` filter and
will answer. A national row answers `geo_level=NATIONAL`. The filter is
case-insensitive, and it accepts `NATION` as an alias for `NATIONAL` because
the catalog published that word for CDC, PEP, and USDA NASS before the
vocabulary was unified; a saved configuration or a shared link holding it
keeps answering. Every source that publishes grains declares the `geo_level`
filter, including FBI UCR.

**Two routes take the grain under their provider's own name, and speak the
same vocabulary.** `/cdc/observations` calls it `geo_type` and
`/usda-nass/observations` calls it `agg_level_desc`; both accept the
vocabulary words case-insensitively with the same `NATION`/`US` aliases, and
both refuse an unknown grain by naming the words they publish. The parameter
names stay as they are — they are the providers' own — but you never have to
learn a second vocabulary to use them.

**An ACS place is a city, town, village, borough or census-designated
place,** identified as `state:SS|place:PPPPP` by its Census FIPS codes. A
place is a sibling of the counties in its state, not one of their children,
and some places cross county lines. The 5-year estimates publish every place;
the 1-year estimates publish only places of 65,000 people or more, so a
1-year metric's `valid_geo_grains` can include `PLACE` while most places have
no 1-year row. The warehouse loads each dataset's newest year at place grain,
so an ACS place history starts there rather than where the county history
does.

**An ACS tract is a Census tract,** identified as
`state:SS|county:CCC|tract:TTTTTT`: it nests in its county, so
`/catalog/geographies?geo_level=TRACT&state_fips=SS&county_fips=CCC` lists one
county's tracts, each with its own name in `area_name` (and `geo_name`) and
its county's in `county_name`. Only the 5-year estimates publish tracts, and
the warehouse loads the newest year for a short list of tables (population,
median household income, poverty status, median gross rent, median home
value), so a metric outside those tables has no `TRACT` in its
`valid_geo_grains`. Tract margins of error are wide; read
`uncertainty.margin_of_error` before comparing two tracts. Tracts are redrawn
each decade: a tract code names the tract of its decennial vintage, and a
tract the reference does not hold is not served.

The vocabulary is one warehouse function, `gold_glossary.geo_grain(text)`,
which the publisher views and the serving routes both go through; a grain
in the catalog is derived from the rows a source actually serves, never
declared from configuration.

### The MVP-shaped observation routes

`GET /api/v1/observations/latest` and `GET /api/v1/observations/timeseries`
are the original MVP shapes and answer for **only** Census ACS, BLS, and FRED (the
three sources in the cross-source union views).

They are **permanent `v1` resources**, and nothing about them is scheduled
to be withdrawn. `/observations` is not a successor they are migrating
toward — it is an additive resource serving the same rows in a typed,
structured envelope. ADR-0002's 2026-09-16 amendment records that decision.
Prefer `/observations` for new work because its row is easier to read
correctly, not because these are going away.

Source-scoped routes are permanent on the same terms, and remain the way to
explore one source: `/api/v1/{bls,census,fred,pep}/observations/{latest,timeseries}`,
`/api/v1/cdc/observations`,
`/api/v1/usda-nass/{observations,series,measures,source-notes}`.

All ten of those operations answer the same row shape, `ObservationDashboard`,
which is described under [Reading an MVP-shaped row](#reading-an-mvp-shaped-row).

### Which release you get, and what you get if you do not ask

**These defaults are not the same across routes.** Each resource says in its
own envelope which release selection answered, under its own field name:

| Read | How you ask | If you do not ask | The envelope says |
| --- | --- | --- | --- |
| `/observations` | `scope=latest` or `scope=as_released`, and `release=<identity>` to pin one | the source's newest publication | `scope`: `latest` or `as_released` |
| `/cdc/observations` | `release=<watermark>` to pin one; there is no history parameter | the newest release | `release_selection`: `latest_release` or `single_release` |
| `/usda-nass/observations` | `latest=true` for the newest validated release; `release_watermark=<watermark>` to pin one | **every published release** | `release_scope`: `as_released` or `latest` |

So the same bare request answers one release on `/cdc/observations` and the
whole revision history on `/usda-nass/observations`. NASS survey estimates
are revised until final, so an unqualified read there returns each figure
once per release that published it — chart it without `latest=true` and you
are plotting revisions as if they were observations. Read the envelope's
field rather than assuming: it is there to be checked.

`/cdc/observations` answers the newest release or one you name, and never the
history. For CDC revisions use `/observations?scope=as_released`, which
reaches every source through the same vocabulary.

### Paging a history, and what orders it

Every observation route — the neutral resource, the legacy pair, and the
source-scoped pair — takes `limit` and `offset`, and the envelope echoes the
page you asked for. The time-series routes gained `offset` in v1 as an
additive change; before that they counted rows into `total` that no parameter
could reach, and because history is served oldest-first the rows past `limit`
that went missing were the newest ones.

Each of those reads pages a **total order**, so two consecutive pages can
neither repeat a row nor skip one:

| Read | Ordered by |
| --- | --- |
| `/observations` | the source's own declared key for the scope you asked: its latest order for `scope=latest`, its as-released order for `scope=as_released`. Both end in a column no two rows of one metric share, which is why a reduction (`newest_per_geography`, `newest_release_per_period`) picks the same row every time |
| `/observations/releases` | the release ordering the source declares, descending, then the release identity itself — the group key, so no two rows can tie |
| `/observations/periods` | the served `period_start` descending, then `period_end` descending with null last — the pair is the group key, so paging is deterministic |
| `/observations/derived` | the numerator's (or the provider rate's) own `/observations` order for the scope you asked; each row is matched to its denominator, never reordered; an `agency_rate` pairing's rows by period, county and release |
| `/observations/latest` | `geo_id` — the three union sources publish one latest row per geography |
| `/observations/timeseries` | `observation_date`, then the release identity the union carries: `as_of_date`, `dataset_code`, `vintage_year` |
| `/{source}/observations/latest` | `geo_id`, then the source's own remaining key — for Census PEP that is `observation_date`, `vintage_year`, `capture_id`, because its latest publication is a series |
| `/{source}/observations/timeseries` | `observation_date`, then the source's own remaining key (the BLS/FRED series, the Census dataset/vintage/variable, the PEP vintage and capture) |
| `/cdc/observations` | `asset_id`, `measure_id`, `value_type_id`, `geo_id`, `period_start`, `period_end`, `stratum_id`, then `observation_sk` — the stratified grain answers several rows for one measure and geography, so the surrogate key closes the order |
| `/usda-nass/observations` | `product_id`, `release_watermark`, `short_desc`, `geo_id`, the year, then `observation_sk` — a commodity published across several domain categories answers several rows carrying one `short_desc`, so the surrogate key closes the order |

A period can hold more than one row wherever a source republishes it, so
`observation_date` alone is not an order — pin the release with
`scope=as_released&release=…` on `/observations` if you want one publication's
series rather than all of them.

That is also why a reduction to one row per geography needs more than the
period. Where `/observations/latest` answers from the durable history — the
latest view refreshes independently, so an empty page there means "not
refreshed yet", not "no such data" — the row you get for each geography is
the newest period's newest published release: `as_of_date`, then
`dataset_code` ascending (so `acs1` precedes `acs5`), then `vintage_year`.
The same question on `/observations` is `newest_per_geography=true`, which
ranks inside the source's own relation by the order that source declares.

## Analysis

**Preflight before you compare.** `GET /api/v1/comparison/preflight?metric_code_a=…&metric_code_b=…`
returns the full compatibility verdict without moving data: `comparable`, the
`derivations` it would compute, every `rule` with a `pass` / `fail` /
`unknown` status and a reason, and `caveats`. An incompatible pair is a `200`
explanation, not an error; only an unknown metric code is a `404`.

Rules are evaluated over published semantics — units, time grains, geography
grains, aggregation characteristic, and whether the owning source has an
aligned analysis surface. **`unknown` is not incompatible**: where a source
publishes nothing to check (Census ACS publishes no units), the comparison is
served and the unverified rule travels as a caveat, naming which of
`metric_code_a` and `metric_code_b` published nothing.

Time grains that nest compare. A measure published by year or by quarter
beside one published at a finer calendar grain (an annual measure beside a
monthly one) passes the time rule with a caveat: each side keeps its own
newest published value, and the coarser value is one value held across the
period it covers, repeated rather than measured at the finer grain. Read
`period_a` and `period_b` for what was combined. Grains that do not nest
(weekly beside monthly) or a word outside the calendar vocabulary still fail.
`MULTI_YEAR` is such a word: a CDC measure whose published figures each span
several years (cancer incidence for 2015-2019) lists it in
`valid_time_grains`, and is not compared as if it were one year's value.

Grains are compared in the vocabulary, not by spelling: the geography rule
reads the same five words and the same `NATION`/`US` aliases as the
`geo_level` filter, so a catalog row carrying a word the vocabulary replaced
shares a grain with one carrying its replacement rather than reading as a
measure published somewhere else.

Caveats also name what the comparison **cannot carry**. A comparison row
publishes `value_a`, `value_b`, `difference` and `ratio` and no uncertainty,
because the two sides' uncertainty vocabularies need not match and the
difference of two intervals is a statistic neither source published. Where a
side's source publishes one — Census ACS publishes `margin_of_error` and
`margin_of_error_pct` — the verdict says so and points at `/observations`,
where the published figures are. A `difference` is not more precise than the
estimates behind it.

`GET /api/v1/comparison` enforces exactly that verdict. Each side is reduced
to one newest value per geography inside its own relation before the join, so
a multi-period source cannot create Cartesian rows. Every row carries
`period_a`/`period_b` — the periods actually combined — and `value_a`/
`value_b` alongside the API-derived `difference` and `ratio`, which are named
in `derivations`. Each row also carries `geo_name`, the geography catalog's
name for its `geo_id` (joined by id, `null` where the catalog holds none): the
`state_name`/`county_name` attribution stops at county, so `geo_name` is the
only name a city or town row has. An incompatible pair answers `422` with the
failed rules.

Two things about that answer are easy to read past.

The join is an **inner** one: a geography one side publishes and the other
does not is absent from the answer entirely, and `total` is the size of the
intersection, not of either measure. `geographies_a` and `geographies_b`
report how many geographies each side published under the same filters, so
you can see how much of each was paired — 500 counties out of 3,143 is a
different answer from 500 counties.

The two sides are **not aligned to a shared period**. Each is its own newest
value, so `period_a` and `period_b` can differ on any row, and `difference`
and `ratio` are then computed across two publications. Compare them per row
rather than assuming the pair is contemporaneous.

`GET /api/v1/distribution/bins` returns API-derived equal-width bins over one
metric's latest values, labelled `derived: true` with its `source_code` and
`units`. Counts are exact counts of provider-published numeric values; null,
suppressed, and missing values are excluded rather than binned.

`period_start` optionally narrows the latest publication to an exact served
period **before** each geography is reduced and binned. It accepts the same
`YYYY` or `YYYY-MM-DD` values as `/observations`; no pin preserves the current
latest-per-geography bins. A period absent from the publication yields the
empty-bin answer rather than borrowing values from another period.

`items` holds exactly `bin_count` entries, `bin_index` 1..`bin_count`, with
contiguous bounds running from `min_value` to `max_value` — a bin no
geography falls into carries `count: 0` rather than being left out, so you
can draw the histogram straight from `items`. Two degenerate answers differ:
a metric with no numeric values answers `total: 0`, null bounds and no items;
a metric whose values are all the same answers one bin whose bounds are that
value.

**The bins say which period they describe and what they could not carry.**
The reduction behind them ranks each geography's *own* newest period, so an
answer can be built from more than one: `period` is the single period every
binned row came from, or `null` when they differ, and `periods_differ` says
which case you are in. A mixed answer names no period on purpose — the
earliest or the latest would label a whole histogram with a period most of
it is not from. `caveats` carries what the analysis could not carry, the same
note `/comparison` publishes: where the source publishes an uncertainty,
equal-width bins draw boundaries the margins can straddle.

A metric whose source the API has not registered yet — the catalog answers it
with its published semantics and no routes — is declined by `/observations`
and `/distribution/bins` with the same `422` naming the source and pointing
here, never a `500`.

**The analysis routes answer for Census ACS, BLS, FRED, Census PEP, and EPA
air quality.** CDC, USDA NASS, and FBI UCR are declined with a stated reason:
they publish stratified, multi-dimensional, or agency-grain observations that
an aligned one-value-per-geography analysis would silently collapse. NOAA
climate normals are declined because a 30-year normal is not the value of any
one year, so aligning it by year with annual values would mislead. USDA ERS
is declined because it publishes classifications -- rural-urban codes and
typology flags -- that an analysis would average or correlate as quantities.
The Monthly Treasury Statement (`TREASURY_MTS`) is declined because its years
are federal fiscal years (October to September) for the nation only, which a
year-aligned analysis would pair with other sources' calendar years.
USAspending (`USASPENDING`) is declined for the same reason: its years are
federal fiscal years, and its amounts are recorded where awarded work is
performed, which an analysis would read as money received there.
Query them through `/observations` with the appropriate stratum, domain, or
subject filters.

All four analysis routes — `/comparison`, `/comparison/preflight`,
`/comparison/correlation`, `/comparison/matrix` — and `/distribution/bins`
appear in `observation_routes` on `/catalog/capabilities` for exactly the
sources they answer for, so you learn which of them you may call without
trying one. The two correlation routes were absent from that list until
API-138: they were served, they were declined for the same three sources as
the routes beside them, and nothing said so, which left a client inferring
one route's availability from another's.

`GET /api/v1/comparison/correlation?metric_code_a=…&metric_code_b=…` answers
two API-derived coefficients over **exactly the pairs `/comparison` would
page** under the same `geo_level` and `state_fips`: the same per-side
reduction to one newest value per geography, the same inner join on geography
identity. It takes no `limit` or `offset` — a coefficient over one page would
describe a hundred geographies and be read as describing the country — and it
inherits `/comparison`'s refusals exactly: `404` for an unknown code, `422`
with the failed rules for an incompatible pair, `422` with the source's own
restriction for CDC, USDA NASS, FBI UCR, NOAA climate normals, USDA ERS, the
Monthly Treasury Statement and USAspending.

`pearson_r` is the linear coefficient; `spearman_rho` is the same computed
over each side's ranks. Both are published because published economic and
demographic measures are routinely skewed, and a rank correlation is the
honest companion to a linear one: where the two disagree sharply, the linear
one is being carried by the tail. Both are named in `derivations`, and the
answer carries `derived: true`, both metric codes, both source codes and both
units — a coefficient is unit-free, the measures behind it are not.

**A coefficient you cannot compute is `null`, never `0`.** Zero is a real
answer meaning "these two measures do not move together". The API reports
`null` with its reason in `caveats` when fewer than three geographies paired
(two points determine a line exactly, so Pearson over them is ±1 whatever the
measures are) or when either side publishes one distinct value across the
paired geographies. Check `pearson_r !== null` before formatting it; do not
default it.

**Read `n` against the coverage counts.** `n` is the number of pairs where
*both* sides published a number — a pair with a null, suppressed or
non-numeric side is excluded, not counted as zero — while `geographies_a` and
`geographies_b` report what each side published under the same filters, as
they do on `/comparison`. A coefficient over 50 of 3,143 counties is a
different claim from one over all of them, and `caveats` says so when `n`
falls short.

**The pairs are not aligned to a shared period unless you ask.** Each side
reduces to its own newest value, so a pair can combine a 2023 estimate with a
2019 one. `contemporaneous_pairs` counts the pairs whose two sides describe
the same period, `periods_differ` is true when any pair did not, and
`period_a` / `period_b` name the single period each side's inputs came from or
are `null` when they differ — the `/distribution/bins` convention. Passing
`year=YYYY` reduces **both** sides within that calendar year instead, which
buys contemporaneity at the cost of coverage; the answer reports the coverage
you actually got rather than predicting it.

`year` means for each side exactly what `year_from=YYYY&year_to=YYYY` means
for it on `/observations` — it is that source's own declared year filter, not
a second reading of "which year a row is about". This matters for Census ACS:
a five-year estimate covers a window, so its period *starts* four years before
the estimate year, while its `year_from` filter reads the estimate year. `year`
follows the filter, so pinning 2023 against a FRED series pins the ACS5 2023
estimate and not the one whose window opens in 2023. A source declaring no
year filter refuses the pin by name rather than answering as though it had
applied.

**Every answer leads with the same caveat, and it is not decoration.** A
correlation is an association between two published measures, never evidence
that one causes the other: a third measure, a shared geography effect, or the
way each source defines its universe can produce any coefficient here. The
sentence is the first entry in `caveats` on every answer, including the ones
whose coefficients are null. Present it with the number, not behind a
disclosure control. The rest of `caveats` is `/comparison/preflight`'s own —
the rules it could not verify, each side's published uncertainty — plus the
coverage and contemporaneity notes above, so a correlation and the comparison
it is a statistic of describe their inputs identically.

The saved-analysis contract needs nothing new for a correlation: it is a
statistic of a pair, and a `comparison` document already records that pair.

`GET /api/v1/comparison/matrix?metric_codes=a,b,c` answers **two to eight**
comma-separated measures at once. `/comparison` is a pair by contract — in its
response, its preflight and its saved document — so this is a separate
resource rather than a widening of it, and it adds the two things a pair
cannot express.

**A verdict per pair.** `pairs` holds every unordered pair with its own
`comparable`, its `rules`, its `caveats`, and — where the pair is comparable —
the same `statistic` block `/comparison/correlation` returns, with the same
null rules. A pair the policy declines is a **cell**: `comparable: false`,
`statistic: null`, its failed rules on the cell. The request still answers
`200`; a six-measure matrix with two declined cells is still six measures'
worth of answer. Draw those cells as declined rather than as zero.

**A wide row.** `items` holds one row per geography with one `values` cell per
requested measure, each carrying that measure's own `value`, `period` and
`release`. A measure the geography has no published value for carries `null`
in all three rather than being left out, so the row says "asked, and not
published" rather than leaving you to infer it from a missing key.

**The rows are a union, not an intersection.** `/comparison` joins its two
sides inner, which is right for a pair: a row with one side missing has no
difference and no ratio. The matrix asks the opposite question — which
measures is this geography published for — so its rows are the union of the
geographies the measures published, `total` is the size of that union, and
each measure's own coverage is `metrics[].geographies`. Read the two against
each other the way you read `total` against `geographies_a` on `/comparison`.

**Three things refuse the whole request**, and the line is deliberate. A
measure whose source the analysis routes decline (CDC, USDA NASS, FBI UCR,
NOAA climate normals, USDA ERS, the Monthly Treasury Statement, USAspending),
or whose source the API has not registered at all, answers `422` naming that
measure — a matrix with a row of holes labelled "stratified" invites exactly
the reading the refusal exists to prevent. An unknown code answers `404`. And a request in which *every* pair is declined
answers `422` naming each failure, because there is nothing in it to answer.
Anything else about a *combination* is a cell.

`items` pages `(geo_level, geo_id)` under the usual `limit`/`offset`; the
statistics are measured over the whole join, never over the page you asked
for. `year` works as it does on `/comparison/correlation` — each side's own
declared year filter — and pins every side.

### One measure in two places, at any level

`GET /api/v1/comparison/places?metric_code=…&geo_id_a=…&geo_id_b=…` answers
the reader's question "how does Austin compare with Travis County?": one
measure, two named places, which may sit at different levels (a city and its
county, a county and its state, a metro and the nation). It follows
[ADR-0010](../decisions/0010-cross-level-comparison.md).

- **Whether it compares is the measure's kind.** `measure_kind` comes from the
  metric's definition (`docs/semantics/metric_definitions.json`): a `median`,
  `mean`, `rate`, `share` or `index` describes its population whatever its
  size and compares across levels. A `count` does not, because a county has
  more of everything than a city inside it, so a count across levels answers
  `200` with `comparable: false` and `refusal.reason: counts_differ_in_size`,
  listing in `refusal.alternatives` the served per-capita and share views of
  that count (ADR-0009). Ask again with `ratio_id=` in place of `metric_code`
  to compare one of them. A metric with no declared kind is a count;
  `measure_kind_status` says whether the kind was reviewed (`draft` until the
  owner approves it, `undeclared` when no kind is declared).
- **One program and one period, or said otherwise.** `metric_code_b` puts a
  different code on side b, and is refused unless it is the same measure from
  the same program: `programs_differ` (the ACS 1-year beside the 5-year
  estimates), `universes_differ`, `units_differ`, or `different_measures`
  (use `/comparison` for two measures). Each side shows the newest period
  both places publish (`period_basis: newest_common`); with no common period
  each shows its own newest (`each_newest`) and the note `periods_differ`.
  `period_start` asks for one period on both sides (a year matches the
  periods starting in it). A side with no value has `published: false` (or
  keeps its withheld status) and the note `not_published`; it is never zero,
  and the comparison is refused with `refusal.reason: not_published` naming
  the place ("there is no published value for United States in this series":
  BLS LAUS publishes no national rate). The nation is named "United States".
- **Margins decide "different".** Each side carries its 90 percent margin and
  interval where one is published; `intervals_overlap` says whether they
  overlap, and an overlap adds the note `intervals_overlap` ("not
  distinguishable at 90 percent confidence"). A source with no margin adds
  `no_margin_published`.
- **Containment is disclosed.** `containment.relationship` is `contains` (b
  lies inside a), `part_of`, `intersects` (a city and a county or metro that
  overlap, with `share_of_smaller_inside_larger` from the reference's area
  overlap), `adjacent` or `none_recorded`. The nation contains every place.
- **No verdicts.** `difference` (`a - b`, named in `derivations`) is computed
  only for two independent places in the same period with two published
  values; never between a place and its container, across periods, or for a
  refused comparison. Nothing is ranked.

A refusal is `200` with `comparable: false`; an unknown geography, metric or
`ratio_id` is `404` naming the parameter; asking for both or neither of
`metric_code` and `ratio_id`, the same place twice, or a pairing that is not
served is `422`.

**Many measures for the same two places.**
`GET /api/v1/comparison/places/batch?geo_id_a=…&geo_id_b=…&metric_codes=…&ratio_ids=…`
takes comma-separated `metric_codes` and `ratio_ids` (at most 60 in all) and
answers each in `items`, in the order asked with metric codes first, exactly as
`/comparison/places` answers it alone. The two places, how they relate and the
rows are read once for the batch rather than once per measure, which is what
lets a compare page fill a chapter in one request. With `follow_alternatives`
(the default) a total refused as `counts_differ_in_size` also carries
`instead`: the answer for its first offered view. An item the single route
would refuse carries that `status` and `detail` and no `answer`; an unknown
place is `404` for the whole batch.

### Who lives here, by age and sex

`GET /api/v1/age-structure?geo_id=…[&dataset=acs5|acs1][&release=latest|YYYY][&compare_geo_ids=…]`
answers a population pyramid ([ADR-0013](../decisions/0013-age-and-sex-structure.md)):
the ACS sex-by-age table (B01001) added into eighteen five-year age groups
per sex, by the reviewed scheme in `docs/semantics/age_bands.json` (each
group names the published lines it sums). Each group's `count` and `share`
(percent of the place's total, both sexes) carry 90 percent margins (a sum's
margin is the root of the summed squares; a share uses the Bureau's
proportion formula), a `cv_percent` and `reliable` (CV of 30 % or less). The
answer also carries the provider's own median ages (B01002, `derived:
false`), the broad groups (under 18, 18 to 64, 65 and over, 85 and over),
the child, old-age and total dependency ratios (per 100 people aged 18 to
64, the Bureau's S0101 definition) and the sex ratio (men per 100 women).

`places` lists the place first, then **every level it sits in**, next level
up first: a city or tract's county, state and nation; a county's state and
nation; a state's nation; a metro's nation and, when it lies in one, its
state. `default_reference_geo_id` names the first. A city's county is the
county it lies in, or the one holding the largest share of its area
(`overlap_weight`). Every place is read at the place's own release; a level
that has no row for it is `unavailable_reason: "not_published"` with no
groups, never another release. A group whose line is suppressed or missing
has `count: null` and says which, and the rest are still served. Up to three
`compare_geo_ids` are added after the levels with `role: "compare"`.

`GET /api/v1/age-structure/history?geo_id=…[&periods=non_overlapping|all][&include_bands=true]`
returns the same block per release, newest first, read as released. By
default it keeps only releases that share no survey year (for the 5-year:
2019–2023, 2014–2018, 2009–2013).

`GET /api/v1/age-structure/cohorts?geo_id=…&from_release=YYYY&to_release=YYYY`
puts each group in the earlier release beside the next group up in the later
one (people 25 to 29 then, 30 to 34 now), with the change and its margin and
whether the two intervals overlap. It is refused (`comparable: false`,
`refusal.reason`) when the periods overlap (`overlapping_periods`), do not end
five years apart (`period_gap_not_five_years`), a tract was redrawn between
them (`boundary_changed`), or a release is missing (`not_published`). The
`caveat` says what such a change mixes; the API draws no conclusion from it.

`GET /api/v1/age-structure/map?indicator=…&geo_level=NATIONAL|STATE|METRO|COUNTY|PLACE|TRACT[&state_fips=NN][&release=YYYY][&dataset=acs5|acs1]`
maps one age indicator, never a single age line: `under_18`, `age_18_64`,
`age_65_plus` and `age_85_plus` (percent of everyone),
`child_dependency_ratio`, `old_age_dependency_ratio` and
`total_dependency_ratio` (per 100 people aged 18 to 64), `sex_ratio` (men per
100 women), or `median_age`, `median_age_men` and `median_age_women` (the
Bureau's own). Values come from a derived summary table built with the same
arithmetic as the place block above, so a mapped value is the one the place
page prints; `derived` is true. Cities and tracts are drawn one state at a
time, so `state_fips` is required for `PLACE` and `TRACT`. Without `release`
the grain's newest summary release is used. Each item is `geo_id`, `value`,
`moe`, and `unavailable_reason` when the value is withheld (null, never
zero).

`GET /api/v1/age-structure/rates?geo_id=…&rate=poverty_by_age|uninsured_by_age|disability_by_age|moved_by_age|veterans_by_age[&release=YYYY][&dataset=acs5|acs1]`
answers one by-age table as a rate per age group: people below the poverty
level (B17001), without health insurance (B27010), with a disability
(C18108), who moved in the past year (B07001) or who are veterans (B21001).
Each rate is a percent of that age group's own universe, named in
`rate.universe` (for poverty, the people of that age whose poverty status is
determined), never of the whole population. Each group carries `all`, and
`men` and `women` when `rate.by_sex` is true (null otherwise), each with
`numerator`, `denominator`, their margins, `rate`, `rate_moe` (the Bureau's
proportion formula), the numerator's `cv_percent` and `reliable`
(CV 30 % or less); `total` is the table's own all-ages rate. A group's
`label`, `age_start` and `age_end` are as the release labels them: B27010's
first two groups are under 18 and 18 to 34 before 2017, under 19 and 19 to
34 after, on the same lines. A release published in an older line layout
the scheme does not map (veterans before 2010, moved in the 2005 1-year
release) is `layout_not_mapped`, with no groups. `places` is the
place and then each level it sits in, read at the place's release exactly as
`/age-structure` reads them; a level without that release is
`not_published`. A withheld line leaves its group null with
`suppressed_input` (or `line_missing`), and a universe of nobody is
`denominator_zero`, never a rate of zero. The schemes are `draft` until
reviewed (`rate.status`); `scripts/check_age_rate_labels.py` checks each
scheme's lines against the Bureau's labels in the warehouse.

### One tract across the 2020 redraw

`GET /api/v1/place/tract-history?geo_id=<tract>&metric_codes=<code>,…`
answers, for one Census tract (up to 24 ACS 5-year `CENSUS_ACS:acs5:` codes),
whether its code named the same area before the 2020 redraw and each
measure's history on its 2020 boundary, in one request. `boundary.status`
is read from the Bureau's relationship files (`gold_census.tract_decade_change`):
`unchanged` (one 2010 tract, the same code, at least 99 % of both tracts'
land), `split` (all of this tract was part of one larger 2010 tract;
`also_became` names the other 2020 tracts it became), `merged` (several whole
2010 tracts), `redrawn` (parts of several) or `not_recorded`. Parts under 1 %
of this tract's land are boundary adjustments, counted in `slivers_ignored`.
`boundary.sentence` says the same in words.

Each series item has a `status`: `published` (the ACS estimate on this
2020 boundary, with its margin of error), `unchanged` (published before 2020
on the same area), `apportioned` (**derived**: earlier tracts' published
counts split by the relationship files -- share of land area from 2010, share
of 2010 population from 2000 -- and summed, from
`gold_census.acs_tract_comparable`, rounded to a whole count, with
`weight_basis` and `source_geo_ids` and no margin of error; the earliest is
the 2009 release, since Census 2000 tract counts are not carried) or `incomplete` (a contributing estimate was not
published, so no value). `derived` is true for the last two. A median or rate
is never apportioned: on a redrawn tract its series starts in 2020 and `note`
says why. A geography that is not a tract, a non-ACS-5-year code or more than
24 codes is `422`; an unknown `geo_id` is `404`. A tract's web page is
`/us/<state>/<county>/tract-<number>` (`tract-18-05` for tract 18.05), and
`/catalog/geographies/locate` answers it as the tract's `page_path`.

## Signing in, and your account

Self-service accounts — see [ADR-0005](../decisions/0005-self-service-accounts.md).

You sign in with an existing account at a third-party OpenID Connect provider.
This platform runs no password, sends no mail to authenticate you, and stores
no credential that a leak of its database could present anywhere.

### What it stores about you

Three things, exhaustively: the provider's stable identifier for you
(`issuer` and `subject`), your email address **only if the provider marked it
verified**, and whatever you create here. No IP log, no device fingerprint, no
analytics profile, no third-party tracker, and nothing else harvested from the
provider — not your name there, not your picture.

An unverified address is discarded rather than stored. You still get an
account; there is simply no contact address on file for it.

### The flow

1. `POST /api/v1/auth/sign-in` with `{"redirect_uri": "..."}`. The URI must
   match one the deployment registered, **exactly** — not by prefix, not by
   origin, and not ignoring a trailing slash. The response carries
   `authorization_url`; send the browser there. A short-lived `HttpOnly`
   cookie carries your half of the transaction.
2. The provider returns the browser to your `redirect_uri` with `code` and
   `state` in the query. Read them, **strip them from your URL**, and
3. `POST /api/v1/auth/callback` with `{"code": "...", "state": "..."}`.

The code goes in a body rather than a query string deliberately: a code in a
URL is recorded by browser history and can travel in a `Referer`. The callback
route is not the redirect target for the same reason.

The response is your session:

```json
{ "access_token": "...", "token_type": "Bearer", "expires_in": 900,
  "expires_at": "2026-09-20T22:15:00Z" }
```

### What to do with it

**Hold the access token in memory only.** Not `localStorage`, not
`sessionStorage`, not a cookie you set yourself. It expires in fifteen minutes
and you present it exactly as an operator token is presented:
`Authorization: Bearer <token>`.

The long-lived half is a refresh token in an `HttpOnly`, `Secure`,
`SameSite=Strict` cookie scoped to `/api/v1/auth/refresh` and to nothing else.
You cannot read it, and that is the point: script that compromises your page
can act as you until the page closes, but cannot lift the credential and reuse
it later from somewhere else.

- `POST /api/v1/auth/refresh` — no body, no header; the cookie is the
  credential. Returns a new access token and rotates the cookie.
- `POST /api/v1/auth/sign-out` — ends this session everywhere it reaches:
  the access token, the refresh cookie, everything descended from this
  sign-in.
- `POST /api/v1/auth/sign-out-everywhere` — every session this account holds,
  on every device, in one statement.

**Every refresh returns a new refresh token and spends the old one.**
Presenting a spent one a second time is treated as theft and revokes the whole
session — you are signed out on that device and on nothing else. Two browser
tabs refreshing within a few seconds of each other is not theft and does not
do this.

A session lasts 30 days of inactivity, with a hard ceiling of 90 days since
you signed in. Past either, you sign in again.

### Your account

- `GET /api/v1/account` — what this account knows about itself.
- `GET /api/v1/account/export` — **everything** the platform holds about you,
  in one document: the identity pair, the verified address if there is one,
  the timestamps on your credentials, and every saved analysis and evidence
  packet verbatim. Credential *values* are not in it and never were stored.
- `PUT /api/v1/account/public-display-name` — 3 to 32 characters, letters,
  digits, spaces and `. _ -`, beginning and ending with a letter or digit.
  Unique case-insensitively, and surrounding and repeated whitespace is
  collapsed, so one account cannot dress as another. `409` if it is taken.
  It is absent until you choose one, and nothing from the provider is ever
  used as a default.
- `DELETE /api/v1/account` — a hard delete of the account and everything it
  owns, in one transaction, immediately, with no soft-delete state and no
  grace period. It requires a sign-in completed in the last few minutes; a
  30-day session is not authority to destroy everything from an unattended
  laptop, so an older session answers `403` and tells you to sign in again.

  What deletion promises: gone from production immediately, and gone from
  every retained backup once the deployment's declared retention window has
  passed. The window is reported in the export and in the deletion response,
  or `null` where the deployment has not declared one. What it cannot promise:
  copies anybody already exported, cited, or cached elsewhere.

### Refusals

Every refused sign-in or session operation answers the same `401` with the
same body: `{"detail": "sign-in could not be completed"}`. Which check you
tripped is not reported, because that would tell an attacker which one to work
on next — and the callback never reveals whether an account already existed for
the identity it just authenticated, which would be an oracle for whether a
given person uses this site.

A deployment that has registered no OIDC client answers `503` on the sign-in
routes. That is a deployment fact, not something wrong with your request;
operator-issued tokens keep working there.

The sign-in routes have their own rate-limit bucket, separate from `catalog`
and `analysis` and far tighter than either, so signing in cannot be throttled
by your own chart browsing and a callback flood cannot be paid for out of the
analysis budget. Account creation is additionally bounded per hour across the
whole deployment; exceeding it answers the same `429` with `Retry-After`.

## Saved analysis configurations

Authenticated, user-owned storage — see ADR-0003.

- `Authorization: Bearer <token>` — either the access token from a
  self-service sign-in above, or an operator-provisioned token. The
  boundary, the scoping, and every refusal below are identical for both.
- **An account holds a bounded number of these.** Past the bound, a create
  answers `409` and says so; the remedy is deleting one, so there is no
  `Retry-After` and waiting does not help. The bound is a deployment
  setting and is separate from the size bound on any single document.
- `GET|POST /api/v1/analysis-configurations`,
  `GET|PUT|DELETE /api/v1/analysis-configurations/{configuration_id}`.
- Documents are validated on write against the same capability and
  compatibility contracts above, so a saved configuration cannot encode a
  request the API would refuse.
- **A document carries only its own kind's fields.** One shape serves four
  kinds, and their routes do not take the same parameters: an
  `observations` document carries `metric_code`, `scope`, `release` and the
  two reductions; a `distribution` document carries `metric_code` and
  `bin_count`; a `comparison` document carries `metric_code_a` and
  `metric_code_b`; a `workbench` document carries `series`, `presentation`
  and `alignment`. A field belonging to another kind is refused rather than
  stored, because `/distribution/bins` and `/comparison` have no scope,
  release or reduction to send it to — a distribution saved "as released in
  2022" would reopen as the latest publication with nothing saying the pin
  was dropped. A field left at its default is not a refusal: it changes no
  request, so a document that simply spells `scope: "latest"` is unaffected.
- **A `workbench` document is a composition, and its series are ordinary
  observations requests.** It carries one to eight `series`, a `presentation`,
  and an optional `alignment`; it carries no `metric_code`, `scope`,
  `release`, reduction or top-level `filters` of its own, because those belong
  to a series and a value at the top has nowhere to be replayed. Each series
  entry holds exactly the fields an `observations` document holds, and is
  validated by exactly the same rules — so a filter the source does not
  declare, a value outside its bound, a retired measure, or a
  `release` without `scope: "as_released"` is refused inside a composition
  just as it is on its own. The refusal names which series, by position.

  `alignment` is `{geo_level, state_fips?, year?}` and describes a
  cross-sectional reading: it is refused unless every series' measure
  publishes that grain, because such a reading is answered at one grain and
  nothing is rolled up to reach it. A measure whose grain declaration is
  absent or null does not narrow the check; an explicit `[]` refuses it.
  Leave `alignment` out for a
  longitudinal composition, which has no shared grain.

  `presentation.type` is one of `line`, `bar`, `scatter`, `ranking`,
  `correlation`, `heatmap`; `presentation.options` is opaque user content,
  stored and returned verbatim like `visualization`.
- `filters` maps a filter name to **one value**, the value the route would
  receive as a query parameter. An array, an object, or a null is refused:
  these parameters are single-valued, so a document naming two cannot replay
  as what it says. A filter declared with an inclusive range — `year_from`,
  `year_to` — takes a whole number or its text, and refuses a fractional one
  or a boolean, exactly as the live route does. A filter whose values are a
  closed set or a closed shape is held to it here as well, for the same
  reason: `geo_level` must be a grain, and `state_fips` and `county_fips`
  must be two and three digits, so `state_fips: 6` is refused here exactly
  as `?state_fips=6` is refused there. Storage is not a back door for a
  request the API would refuse — a document that stored clean and replayed
  as a `422` is a broken link its owner never saw coming. Every other filter
  takes any single scalar within its declared length.
- An `observations` document records the reduction it was viewed with:
  `newest_per_geography` or `newest_release_per_period`, under the scope each
  belongs to. A view saved without one replays as the whole publication,
  which for a source whose latest publication is a series is a different set
  of rows — so store the one you asked for. Both default to `false`, and the
  same contradictions the live route refuses are refused here.
- On read, `validation` reports whether the document still matches live
  capabilities. A stale configuration is returned **unmodified** with
  `validation.valid = false` and a reason — the API never rewrites your
  content. This is also how a document stored before a rule tightened reads:
  a configuration carrying `geo_level: "NOPE"`, which storage accepted
  before it was checked, still opens, still returns exactly what was stored,
  and says why it will not replay.
- Updates send `expected_version`; a mismatch is `409` naming the current
  version. Deletion is immediate and permanent.
- These responses are `private, no-store` and are never publicly cached.

## Saved evidence packets

Authenticated, user-owned storage for composed evidence packets — see
ADR-0004. A packet is an ordered composition of blocks (narrative,
methodology, caveats, and analytical blocks that each carry a query plus the
reproducibility envelope the composer recorded). It is a separate resource
from a configuration: a configuration is a live question you re-ask, a packet
is a document you hand to someone else, so each analytical block embeds its
own query rather than referencing a configuration that could later change.

- `Authorization: Bearer <token>`, the same operator-provisioned token.
- `GET|POST /api/v1/evidence-packets`,
  `GET|PUT|DELETE /api/v1/evidence-packets/{packet_id}`.
- **Contradictions are refused; incompleteness is reported.** A write is
  `422`, naming the `block_id`, when an analytical block's envelope names a
  measure its query does not ask for, names a **source** its query does not
  read — the sources a query reads are the owning sources of its measures,
  not a field the composer decides — records a scope, a release, or a
  reduction (`newest_per_geography`, `newest_release_per_period`) its query
  does not, records a `geo_level` that is not one of the five grains at all,
  when a prose block carries a query or an envelope, when a block
  id repeats, or when a block's query is one the live routes would refuse.
  A source spelled in another case is the same source, not a contradiction,
  and neither is a grain: the vocabulary and its `NATION`/`US` aliases are
  the same here as on the routes.
  The reduction is checked for the same reason `period` is recorded: a block
  composed from one value per geography whose query replays the whole
  publication answers a different set of rows than the envelope describes.
  `api_query` is crossed too, because it is the request itself spelled out
  and the one field a reader re-runs: a write is `422` when the recorded
  request names a measure, a scope, a release, a reduction, or a filter the
  block's query does not ask for, since the query would then answer a
  **wider** set than that request returns. A query *narrower* than the
  recorded request is the composer's own narrowing and is accepted — a block
  narrating one geography of a map carries `geo_id` where the map's request
  carried none, which is what the envelope's `geo_id` field records. Paging
  bounds are not part of what a request asks about, a string carrying no
  query is not read as one, and the path is never compared: a source-scoped
  `/{source}/observations/latest` and the neutral `/observations` answer the
  same question, and a comparison records its preflight path until the pair
  is comparable.
  An analytical block that is still empty or partially filled is **stored**,
  and reported: `validation.blocks[]` names each block, whether it is valid,
  the reason, and the envelope fields still `missing`. A block whose measure
  was retired after it was stored is reported the same way, with the
  document returned unmodified — as is a contradiction a block was stored
  with before the envelope carried the field, which is read rather than
  repaired.
- **A list summary carries `block_count` and `analytical_block_count` and no
  validation verdict.** Validation is a detail-read concern; the absence of a
  verdict on a summary means *not checked*, never *valid*.
- No observation value is stored. A block replaying the latest publication
  is live; a block pinned to a release reproduces that release.
- Bounds: at most 100 blocks, 50 of them analytical; the serialized document
  is bounded by the request-body limit below.
- Updates send `expected_version`; a mismatch is `409` naming the current
  version. Deletion is immediate and permanent; deleting an account deletes
  its packets.
- These responses are `private, no-store` and are never publicly cached.

**Request bodies are bounded.** Every request body is limited to 256 KB
(`API_MAX_REQUEST_BODY_BYTES`), by declared `content-length` and as a
chunked body streams. Over the bound answers `413 {"detail": "..."}` before
any parsing. Public analytical reads carry no body and are unaffected.

## Admin: the warehouse pages

Operator reads behind the web's `/admin/warehouse` page. They describe the
warehouse rather than serve observations, so a client building on the
analytical routes never needs them. Every response is `private, no-store`.

- `GET /api/v1/admin/warehouse/sources` — every source the warehouse loads
  (publisher, datasets, grains, declared years, schedule, credential, the
  tables it lands in), each joined to what `gold_glossary.dim_metric_catalog`
  holds for it now: metric counts, served grains, newest watermark.
- `GET /api/v1/admin/warehouse/coverage/{source_code}` — the years held at
  each grain and the rows behind them, measured from the source's as-released
  relation (CDC, FBI UCR and USDA NASS: their newest-release relation),
  grouped by raw grain and period values. Census PEP is measured on
  POPESTIMATE, and Census ACS is read from its year partitions, not scanned.
  Kept per API process until the source's catalog rows change, at most seven
  days; `?refresh=true` measures now. A measurement that exceeds 20 s answers
  `status: "timed_out"` instead of failing.
- `GET /api/v1/admin/warehouse/schema` — every warehouse table and view with
  its columns, keys, foreign keys and view dependencies, read from the
  Postgres catalog (cached five minutes) and laid out as one diagram per
  source.

Access: `API_ADMIN_ACCOUNTS` lists operator labels or signed-in email
addresses. Empty turns the routes off (`404` before any credential is read).
Otherwise a missing token is `401` and an account not on the list is `403`.

## Errors

| Status | Meaning |
| --- | --- |
| `401` | Missing, malformed, unknown, or revoked bearer token. Identical for every case by design |
| `403` | Authenticated, and not authorized for this act. `DELETE /api/v1/account` answers it when the sign-in is not recent (sign in again and retry); the admin warehouse routes answer it for an account not on the deployment's admin list |
| `404` | Unknown identifier, or a configuration you do not own (indistinguishable on purpose) |
| `409` | Version conflict, or a name you already use |
| `413` | The request body is over the accepted size. Refused before parsing |
| `422` | A refused request. One the API can explain — an unsupported filter, a contradictory scope, an incompatible comparison, a reversed range, an invalid document — or one refused before the endpoint ran: a missing, malformed or out-of-bounds parameter. Two body shapes; see below |
| `429` | Rate limited. Honour `Retry-After` |
| `503` | The API cannot serve: database unavailable, a required serving contract missing, or (for saved analysis) storage not configured. The body is deliberately sanitized and never names warehouse objects |

Every status above is **declared in `/openapi.json`**, on each route that can
answer it, with the body it answers: `{"detail": "<sentence>"}` as the
`ErrorDetail` schema, and the two 422 bodies as a union of it and
`HTTPValidationError`. So a generated client has a branch for each of them,
and this table cannot change without a snapshot diff. The declarations follow
what the application does: a route declares a `404` only where it resolves an
identifier, a `409` only where it holds a name unique, a `413` only where it
parses a body, a `429` only where the limiter meters it (the health resource
and the deployment probes are exempt), and a `401` only where a token is
required.

A `503` never tells you which warehouse relation is missing — that detail
goes to the server log, because responses must not be usable to probe
deployment state. `/health/ready` is the one route whose `503` has two
bodies: its own readiness report, or the sanitized refusal when no session
could be opened at all. Both are declared.

**`422` has two bodies, and which one you get says who refused the
request.** A refusal the API itself decided — an unsupported filter, a
contradictory scope, an incompatible comparison, a reversed range, a
document whose meaning the API rejects — answers `{"detail": "<sentence>"}`,
the same shape every other status above uses. A request refused before the
endpoint ran — a missing required parameter, one outside its declared
bounds, a value of the wrong type, a body that fails schema validation —
answers the `HTTPValidationError` the contract declares for it:

```json
{"detail": [{"loc": ["query", "limit"],
             "msg": "Input should be less than or equal to 1000",
             "type": "less_than_equal"}]}
```

`loc` is the path to what was refused (`["query", "limit"]`,
`["body", "blocks", 0, "type"]`), `msg` says why, and `type` is the stable
machine-readable reason. Entries also carry the `input` they refused and a
`ctx` holding the bound; treat those as diagnostic. Read `detail`'s type
before rendering it: a client that assumes a string shows the reader a bare
status code on the one class of error the API can explain.

## Caching, limits, and correlation

- **Every** public analytical GET is cacheable — the catalog, `/observations`
  and its releases, the legacy pair, all eight source-scoped observation
  routes, CDC, USDA NASS, distribution, and all four comparison routes. They
  answer with `x-cache: HIT|MISS` and
  `Cache-Control: public, max-age=<ttl>`. The authenticated resources never
  do, and neither does a health probe, whose answer must describe now. The cache key includes the served
  contract's fingerprint and the **warehouse publication epoch**, so a
  republication is reflected within the deployment's freshness window rather
  than after the TTL. You do not need to bust anything.
- **A failure is never cacheable.** Only a `200` carries
  `Cache-Control: public, max-age=<ttl>` and an `x-cache` label. Every other
  status on those same paths — a `404`, a `422`, a rate-limited `429`, a
  sanitized `503` — answers `Cache-Control: no-store` and no `x-cache` at
  all, because a response the cache was never a candidate to answer has no
  hit or miss to report. So a shared cache in front of this API cannot serve
  one client's refusal to another, and `Retry-After` on a `429` means what it
  says.
- **The headers do not depend on the deployment having a cache.** A shared
  response cache is an optimisation this API runs without, and a deployment
  configured with no Redis answers the same `Cache-Control` on the same paths:
  `public, max-age=<ttl>` on a `200`, `no-store` on every other status. Its
  successes are labelled `x-cache: BYPASS` rather than `MISS` — there was no
  store to look in, so no later request can turn that answer into a `HIT`.
  Treat `BYPASS` as a `MISS` you should not expect to stop seeing.
- Rate limits, when enabled, are per client and split by cost class: catalog
  reads and analytical reads spend independent budgets. Cache hits cost no
  budget. "Per client" means the address the request arrived from — or, when
  the deployment has declared the reverse proxies in front of the API, the
  address those proxies forwarded. Sending your own `X-Forwarded-For` from an
  undeclared hop changes nothing: the header is read only from a hop the
  deployment trusts, so it can never be used to claim a second budget.
- Every response carries `X-Request-ID`. Send your own (`[A-Za-z0-9._-]`, ≤64
  chars) to correlate your logs with the server's; anything else is replaced.
  The server's side of that correlation is one line per request, written to
  the process log at `INFO` by `apps.api.request`, so an operator holding your
  id knows what to grep for:

  ```
  2026-09-17T12:00:00+0000 INFO apps.api.request api_request method=GET path=/api/v1/catalog/metrics status=200 duration_ms=12.4 cache=MISS request_id=your-id-here
  ```

  `path` is the route shape, with each path parameter replaced by its name:
  query-string values are user input and are never logged. A deployment that
  raises `API_LOG_LEVEL` above `INFO` silences this line; the unhandled-failure
  record is written at `ERROR` and survives.
- Pagination is `limit`/`offset` with documented deterministic ordering per
  resource. `offset` is bounded; page with filters rather than deep offsets.
  The observation reads' orders are in [Paging a history, and what orders
  it](#paging-a-history-and-what-orders-it); every other paged read is here:

| Read | Ordered by |
| --- | --- |
| `/catalog/metrics` | `metric_code` — the catalog's own unique key, so no two rows can tie |
| `/catalog/geographies` | `geo_id` — the primary key of the published geography dimension |
| `/catalog/geographies/{geo_id}/related` | `relationship`, then `geo_id` |
| `/catalog/geographies/metros` | `geo_name`, then `geo_id` |
| `/catalog/geographies/search` | Match tier (`exact`, `prefix`, `word_prefix`, `fuzzy` by closeness), then population (largest first, none last), then grain, then `geo_id`; each of the three best city matches followed by its county and metro. Not paged: `limit` caps it at 25 |
| `/comparison` | `geo_id`. Each side is reduced to one row per geography before the join, so the joined answer holds one row per geography and the key is the whole order |
| `/comparison/matrix` | `geo_level, geo_id`. The rows are the union of the geographies the measures published, one row each, so `geo_id` closes the order on its own; the grain leads it so a mixed-grain answer reads in grain order |
| `/governor-terms` | Tenures by `start_date`, newest first, then `tenure_key`; each tenure's `fiscal` entries in the measures' display order; `tax_mix` property, general sales, income, other |
| `/where-money-goes` | `layers` in a fixed order (federal outlays, state and local spending, awards by type, awards by agency); each layer's `lines` by amount, largest first, then `label`, a line with no amount last |
| `/migration-flows` | `items` by the chosen measure, largest first, then `counterpart_geo_id`; `totals` in SOI's header order; `categories` by SOI's counterpart code |
| `/usda-nass/series` | `product_id`, `short_desc`, `geo_id`, then `series_id` — a digest over the exact tuple the series view groups by, unique per row by construction, which closes the order where one `short_desc` spans several domain categories |
| `/crime/county-rollup` | `product_id`, `measure_id`, `geo_id`, `period_start`, then `release_key` — the roll-up's own grain, so no two rows can tie |
| `/analysis-configurations` | `name`, then `configuration_id`. Names are unique per owner, and the id closes the order regardless |
| `/evidence-packets` | `name`, then `packet_id`, on the same basis |

  Each of those is a total order for the same reason the observation reads'
  are: two consecutive pages can neither repeat a row nor skip one.

## What this API will not do

- Return provider-published facts and API-derived values without
  distinguishing them.
- Convert missing, suppressed, invalid, or non-reporting values to zero.
- Serve a comparison whose published semantics contradict each other.
- Read raw captures, control state, or silver internals.
- Collapse a source's strata, domains, or subject grain into a single number
  you did not ask for.
