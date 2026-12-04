# ADR-0015: BLS series and area lists are kept as stored when download.bls.gov refuses

- **Status:** Proposed 2026-12-04, awaiting the repository owner (Nick).
- **Date:** 2026-12-04
- **Decision owners:** Repository owner and data-product maintainers
- **Related work:** PR #403 (the CPI area list keeps its stored areas on a
  refusal); `sync_or_keep_bls_series_metadata` in `bls/metadata.py` (the
  same rule for series lists, already in place).
- **Constraints it respects:** official free sources only; no hand-sourced
  files; no change to the client's User-Agent or headers and no bot-check
  workaround (owner's standing rule); true-to-source values.

## Context

Every BLS *value* on the site comes from the BLS Public Data API
(`api.bls.gov`). download.bls.gov supplies only *lists*:

| File | What we take from it | Used for |
|---|---|---|
| `la.series`, `la.area`, `la.area_type` | every LAUS series id with `area_code`, `area_text`, `measure_code`, `seasonal` | which county, metro and city unemployment series exist (`bls/geography.py`) |
| `ap.series` | `item_code`, `area_code`, `end_year` per average-price series | choosing the egg/milk/gas series by item and area, and only those still published (`bls/price_series.py`) |
| `cu.series` | `item_code`, `area_code`, `periodicity_code`, `base_period` | selecting CPI area series; the "Index 1982-84=100" unit label (`gold_bls/transform.py`) |
| `ln.series`, `ce.series`, `jt.series` | titles and measure codes for series we name by hand | labels |
| `cu.area` | CPI metro codes and names | `provider_area` entities in the shared reference |

download.bls.gov's edge has refused the scheduler (HTTP 403) since November
while api.bls.gov keeps answering. BLS does not document a 403. Its privacy
and security statement says it "reserves the right to block robots that do
not contain information that can be used to contact the owner. Blocking may
occur in real time" (bls.gov/bls/pss.htm). That points at the client's
identification, which we have ruled out changing.

## Can the API refresh the lists?

The API v2 endpoints are: series data (by id), `latest`, `popular` (a short
list of top series ids), `surveys` (survey names and flags), and
`catalog=true` on a data request. Its FAQ: "We do not currently have a
catalogue of series IDs." Each option, tested against what the lists give us:

| Option | What it gets | What it misses | Detects new series or areas? |
|---|---|---|---|
| **A. `catalog=true` on ids we already hold** (1 request per 50 ids) | Names as text: `series_title`, `seasonality`, `survey_name`, `measure_data_type`, `item`, `area`. Live probe 2026-11 on `CXUFOODHOMELB1103M` returned exactly those fields | Every **code**: `item_code`, `area_code`, `measure_code`, `periodicity_code`, `base_period`, `begin_year`/`end_year`. Catalog is offered only for some surveys | **No.** It only describes ids we already know |
| **B. Probe candidate ids by their grammar** (e.g. CPI areas `S[1-4][0-9][A-Z]`, LAUS counties from Census FIPS) | Whether a guessed id exists, plus the catalog's text name | Any area whose code breaks the grammar (BLS renumbered CPI areas in 2018); the codes in option A; "still published" (`end_year`) | **Partly**, only within a guessed grammar. Cost: CPI areas ~1,040 candidates = ~21 requests; LAUS counties ~3,200 × 7 measures = ~450 requests, which is most of the key's 500 a day while a full `bls_ingest` needs ~344 |
| **C. `popular` / `surveys` endpoints** | A short list of top series; survey names | Almost everything | No |
| **D. Another BLS host or a manual download** | The same files | Not official automation (manual download breaks the no-hand-sourced-files rule); other hosts sit behind the same edge | Yes, but ruled out |
| **E. Keep the stored list (chosen)** | The full list, with every code, exactly as BLS last published it; refreshed in full whenever download.bls.gov answers | Series or areas BLS adds while the refusal lasts | Not during the refusal; yes on the first run after it ends |

## Decision

When download.bls.gov refuses for now (403, 429, 5xx, a dropped
connection), the loader keeps the list already stored, records the refusal,
and logs a WARN. A list never stored, or a 404 (the file moved), still fails
the run. When the site answers, the list is refreshed in full as before.
`cx` keeps reading the API catalog (option A), because its few hand-named
series need names only.

## Why not the alternatives

- **A** would overwrite stored codes with text. The CPI unit label would
  lose its base period. Average-price selection would lose `item_code`,
  `area_code` and `end_year`, so it could not pick or retire series. LAUS
  would lose `area_code`. That changes data already loaded and detects
  nothing new.
- **B** turns a list BLS publishes into a list we guess. The LAUS version
  costs most of the daily key quota. The CPI version would miss any area
  BLS codes differently, which is how the 2018 revision arrived. A guessed
  list that looks complete is worse than a stored list that is known to be
  dated.
- **C** has no list to give.
- **D** is ruled out by standing rules.
- **E** keeps the codes true to source, costs nothing, and loses only
  additions made during the refusal. Those are rare: CPI metros change about
  once a decade, and LAUS areas change with OMB delineations.

## What would make us revisit

- BLS documents an area or series list in the API, or a catalog that carries
  codes. Then switch to the API.
- The refusal becomes permanent: a stored list goes six months without a
  successful refresh. Then ask BLS directly (labstat helpdesk) why the
  scheduler is refused. That asks permission rather than working around the
  block.
- BLS announces a CPI area revision or new OMB delineations reach LAUS while
  the refusal holds. The stored list would then be knowingly incomplete, and
  option B for CPI areas (~21 requests) becomes worth its cost for that one
  refresh.

## Consequences

- Loads keep running through refusals; the WARN and the `failed` run row say
  when the list was not refreshed.
- A series or area BLS adds during a refusal appears on the first run after
  download.bls.gov answers again, not before.
