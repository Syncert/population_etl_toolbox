# ADR-0012: A county crime rate from the FBI's own agency figures

- **Status:** Accepted 2026-10-31 by the repository owner (Nick), with a 50 % coverage floor
  and the reported population visible on every county rate; proposed the same day.
- **Date:** 2026-10-31
- **Decision owners:** Repository owner and data-product maintainers
- **Amends:** [ADR-0009](0009-per-capita-and-share-views.md). This adds one
  derived product that rule 5 did not foresee. It does not loosen rule 2.
- **Builds on:** the county crime roll-up
  (`docs/plans/needs_review/COUNTY_CRIME_ROLLUP_FROM_AGENCY_REPORTS_PLAN.md`,
  `gold_fbi.county_rollup`) and D-6's per-capita toggle (#183).

## Context

The per-capita toggle was asked to show reported violent offenses per
resident for a county beside its state. The FBI does not publish that figure:

- **The FBI publishes rates only for states and the nation.** These are rates
  per 100,000, which ADR-0009 rule 5 already serves as the provider's own.
- **The county roll-up is counts only, and it double-counts.**
  `gold_fbi.county_rollup` sums reported agency totals, and an agency serving
  several counties contributes its whole count to each of them. The roll-up
  says so itself (`includes_multi_county_agency`).
- **Two programs are off limits by rule 2.** Dividing FBI counts by a Census
  population mixes programs and periods, and ADR-0009 rule 2 forbids it. It
  would also be wrong even where it is tempting. A county whose agencies did
  not all report would read as low-crime, not as under-reported.

The FBI computes its own state rate from inside its program. The numerator is
the offenses that reporting agencies reported. The denominator is the
population those same agencies cover, as the FBI estimates it per agency.
Every agency's participation row in this warehouse carries that population
(`silver_fbi.participation_revision.population`). So a county rate can be
computed the FBI's way, from one program, with no Census figure involved.

## Decision

1. **A county rate is computed the way the FBI computes a state rate.** For a
   county and a month, take the agencies linked to that county that reported
   that month. The rate is their summed reported offenses, divided by their
   summed FBI-published agency population, times 100,000.
   - Numerator and denominator are both FBI figures from the same release and
     the same month. ADR-0009 rule 2 holds unchanged.
   - It is per 100,000, the same scale as the FBI's state and national rates,
     so a county and its state read on one scale.
   - It is monthly, like the agency reports it sums. It is never rolled up
     into a year (the project rule against rolling monthly measures up to
     annual).
2. **Agencies that serve more than one county are left out of both sides.**
   The FBI gives such an agency one population and one count for its whole
   jurisdiction, with no split by county. So it can be put in no single
   county's numerator or denominator without inventing a split. Leaving it
   out keeps every included offense matched to the population it was counted
   among. The excluded agencies are listed with the result.
3. **The result carries its coverage, and refuses when coverage is thin.**
   Each county-month row publishes:
   - the contributing agencies;
   - the agencies excluded as multi-county;
   - the agencies linked to the county that did not report that month;
   - the covered population (the reporting agencies' FBI population);
   - the linked population (every single-county linked agency's FBI
     population for that month, reporting or not);
   - the coverage share, which is covered population over linked population.

   Coverage is measured inside the FBI program, so no Census figure enters
   it either.

   The rate is unavailable with a reason, never zero, in four cases:
   - an agency the directory links to the county alone has no loaded
     reports for the month (`agencies_not_loaded`, see the amendment below);
   - no linked agency reported (`no_reporting_agency`);
   - every reporting agency was multi-county (`only_multi_county_agencies`);
   - the coverage share is under 50 % (`coverage_below_floor`).

   Every county rate shows its coverage where the reader sees the figure:
   "covers N people, X % of the population its agencies serve". A refused
   month shows the same numbers, so the reader can see why it was refused.
4. **It is derived and named as such.** The pairing is one draft entry in
   `docs/semantics/derived_ratios.json` with kind `agency_rate`. It is served
   through `/observations/derived` like every other pairing. It is labelled
   with the following:
   - `derived: true`;
   - the unit "per 100,000 people covered by reporting agencies in this
     county";
   - the method.

   It is never shown as an FBI-published rate, and the county card keeps the
   words "computed from agency reports" beside the figure. Like every
   pairing, it is served only once approved, or locally with
   `DERIVED_RATIOS_SERVE_DRAFTS=1`.
5. **It is computed in gold, beside the roll-up.** A
   `gold_fbi.county_agency_rate` view reads `gold_fbi.county_rollup`'s inputs
   (agency observations and the agency–county links) and the agency
   participation rows. The API then serves rows; it does not divide. This
   matches the roll-up's own warehouse-first boundary. ADR-0009 rule 7
   ("computed in the API over served rows") is amended for this one product,
   because the input it needs is agency rows, which the API does not serve.

### Amendment (2026-10-31): agencies whose reports are not loaded

The first live run read Dane County as 100 % covered by the Sheriff and
Fitchburg alone (about 117,000 people), because Madison's police and the
county's other agencies had no loaded reports. An agency with no loaded
report has no FBI population in the warehouse, so it dropped out of both the
covered and the linked population and coverage looked complete.

The linked set is therefore the agency directory's links, not the agencies
that happen to be loaded. When any agency the directory links to the county
alone has no loaded report for that month and release, the month is refused
as `agencies_not_loaded`, its coverage share is left empty, and those
agencies are listed (`not_loaded_oris`; `coverage.not_loaded_agencies` in the
API). The refusal clears by itself once every agency's reports are loaded.

Every agency's reports now come from the FBI's Return A master files (one
national file a year, every agency's months and population), loaded as the
products `return_a_violent_crime` and `return_a_property_crime`; the county
rate pairings read those (version 2). Their totals are the CDE's own
definitions summed from the file's offense components and are checked
against the CDE's published totals where both exist (DQ-FBI-011). On the
2023 file, Dane County's January covers 555,061 of 569,830 people (97 %),
Madison included.

With every agency loaded, computing the rate on read took over two minutes
per county, because the whole country's agency-months were summed before
the county filter applied. The rate is therefore computed once per product
when that product is published (`gold_fbi.county_agency_rate_month`), and
DQ-FBI-014 fails if a publication skipped it. The rule itself is unchanged.

### Amendment (2026-12-28): months an agency reported far fewer crimes than usual

The FBI's file can mark a month as a normal return that holds almost
nothing. Anne Arundel County Police (Maryland) sent property counts of 3,
591, 6, 2, 0, 3, 3, 2, 3 and 2 for January to October 2022, against about
800 a month in 2023; Harford County's 2022 and Paterson's (New Jersey) June
to December 2021 look the same. The county rate for those months is served
near zero, and nothing in the coverage share shows it, because the agency
reported and its population counts as covered.

The figures stay as the FBI published them and the rate is computed as
before. A county month that leans on such reports carries a flag instead:

- An agency's **usual month** is the median of its reported months (violent
  plus property offenses, the two Return A totals) in the other years within
  three of this one. Its own year is left out, so a year of thin months does
  not lower its own bar.
- A reported month is **far below usual** when it is a tenth or less of a
  usual month of 20 or more offenses.
- A county month is **flagged** when the agencies far below usual that month
  make up a tenth or more of the usual offenses of all the agencies behind
  its rate (the rate's contributing agencies). Each agency counts its usual
  month towards that total: its reference median whenever it has six or more
  reference months, even when that is under 20, because that is the same
  "usual" its own flag uses and a bad year cannot lower it. Only an agency
  with fewer than six counts its own year's median instead.
- An agency is **judged** when it has six or more reported months in the
  years around. An agency with fewer is not judged and never flagged; one
  whose usual month is under 20 is judged but never flagged itself.
- The edges: 2015, the first loaded year, is judged against 2016 to 2018, and
  2025, the newest, against 2022 to 2024.

**The thresholds are a judgment call.** The ratio of a month to its usual
has no clean break across the 2015 to 2025 files. A tenth catches the months
that are empty in all but name (Anne Arundel's nine, Paterson's seven,
DeKalb County's five in 2017) and leaves the real falls alone: the NYPD's
April 2020 (0.66 of usual), Lake Charles after Hurricane Laura (1.07),
Houma after Ida (1.15), Fort Myers after Ian (0.96) and Maui in September
2023, after the Lahaina fire (0.70). It misses three of Harford's thin 2022 months (April,
July and August, at 0.11 to 0.17 of usual; its December is normal); the test
that records the rule says so rather than moving the bar to catch them. On
the stored files the rule flags 3,753 agency-months across 1,051 agencies
(Codex's offline replay of the loader's facts, 2026-12-28; a covered
agency's months load as not reported, so they add no reported months to any
median). The county count is not yet measured on the warehouse.

**A known weakness, not tuned for.** A bad stretch longer than about a year
can hide itself: an agency with eleven good months of 100 in the years
around and twelve bad months of 1 has a reference median of 1, so the bad
months beside it are not flagged. Correcting either stretch on a reread
brings the flag back. The rule is kept simple rather than chasing this case.

Three county months sit on the boundary of how an agency with a small usual
month counts, and the tests hold them: Lake County, Ohio, July 2017 (25 of
252, clear), Prince George's, Maryland, September 2022 (172 of 1,729.5,
clear) and Benton County, Oregon, April 2022 (21 of 210, exactly a tenth,
flagged).

The API carries the flag beside the rate (`coverage.low_report_agencies`,
`coverage.low_report_note`), and the place page shows the note as written:
"Some police agencies reported far fewer crimes than usual this month, so
this rate may be too low." It says what is known and nothing about why.

The flag is computed from the stored facts when a Return A release is
published (`gold_fbi.refresh_return_a_low_reports`), and again for every
published release by `gold_fbi.fill_county_rollups()`, so a reread year
refreshes it. Each product's rate refresh then flags its county months
(`gold_fbi.county_low_report_month`); the rate view reads that table by its
primary key.

## Consequences

- A county page can show "violent offenses per 100,000 people covered by
  reporting agencies" beside the FBI's state rate on the same scale. Both
  figures are FBI-derived, and the reader is told which one was computed here.
- **Counties served mostly by a sheriff or state police** have FBI agency
  populations that exclude the towns that report separately. Their rate
  describes the covered population, which the coverage fields make visible.
  It is not the county's whole population.
- **Thinly reporting counties** show a refusal or a small covered population,
  not a misleadingly low rate.
- **Data quality:** one new rule checks that the county rate's numerator and
  denominator sum the same agency set. This is an executable check beside
  DQ-FBI-008.
- **What it does not give:** a county rate is not comparable with a Census
  per-capita figure, and nothing here invites that comparison.

## Alternatives considered

- **Divide county counts by the Census population (ACS or PEP).** Rejected.
  It breaks ADR-0009 rule 2. It double-counts multi-county agencies. It also
  turns non-reporting into apparent safety.
- **Split multi-county agencies by Census population share.** Rejected for
  now. It invents a split the FBI does not publish, and it brings the Census
  back in through the allocation. It can be revisited as its own ADR if
  excluded agencies leave many counties with a refusal.
- **Keep the state rate only (status quo).** This was the recommended option
  on the D-6 card. Nick chose this amendment instead on 2026-10-31.

## Settled at acceptance

1. **Coverage floor:** 50 %, as rule 3 states. A county-month under it is
   refused, and the refusal shows the coverage.
2. **Crime types:** violent crime and property crime, the two FBI products
   with state rates. Other products follow one reviewed pairing at a time.
