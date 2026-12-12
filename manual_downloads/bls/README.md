# BLS lists downloaded by hand

download.bls.gov sometimes refuses the scheduler (HTTP 403) while
api.bls.gov keeps answering. When it does, the loaders keep the list already
stored. If a list goes six months without a refresh, the data-quality rule
DQ-BLS-010 warns. That is the cue to download the list by hand and drop it
here ([ADR-0015](../../docs/decisions/0015-bls-lists-kept-when-the-download-site-refuses.md)).

Save each file **under the exact name BLS gives it**, with no extension
added:

| File | Save from |
|---|---|
| `la.series` | https://download.bls.gov/pub/time.series/la/la.series |
| `ap.series` | https://download.bls.gov/pub/time.series/ap/ap.series |
| `cu.series` | https://download.bls.gov/pub/time.series/cu/cu.series |
| `ln.series` | https://download.bls.gov/pub/time.series/ln/ln.series |
| `ce.series` | https://download.bls.gov/pub/time.series/ce/ce.series |
| `jt.series` | https://download.bls.gov/pub/time.series/jt/jt.series |
| `cx.series` | https://download.bls.gov/pub/time.series/cx/cx.series |
| `cu.area` | https://download.bls.gov/pub/time.series/cu/cu.area |

On the next run that BLS refuses, the loader reads a dropped file if it is
newer than the list's last refresh. It parses the file exactly as a download
and records it as `manual`, dated by the file's modified time. A file that
is not a BLS list (for example a saved error page) fails the run loudly. A
file that was already loaded, or that is older than a download that has
succeeded since, is ignored. Files here are never committed.

`BLS_MANUAL_LIST_DIR` moves the folder.
