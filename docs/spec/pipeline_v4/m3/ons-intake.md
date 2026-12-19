# Native ONS fixture intake

The [audited ONS readers](ons-readers.md) now feed the existing PostgreSQL intake stage for invented native-format fixtures. This is the integration slice of [issue #40](https://github.com/jamiethompson/postcod.es/issues/40), under [M3](README.md). It preserves the existing seven-product planner graph and supports only the fixture profile, fixture scope, fixture authority and lab target. `v4 ingest` can run through intake; `v4 build` refuses these native inputs before opening sources. No national source archive is processed and no downstream matching support is implied.

## Locked source contracts

The `v4.native-ons-parser/1` descriptor binds the audited reader and postcode grammar module bytes, its product and exact `release` object. For ONSPD this declares publication month `2026-11`. For NSUL it declares publication month `2026-09`, AddressBase epoch `128`, AddressBase release date `2026-06-25` and Code-Point Open month `2026-05`. Those distinct vintages are retained; they are not rewritten to the build month.

Input `source_release` is the publication month. Its coverage has null `start`/`end` and `source_epoch` equal to the first day of that publication month. This is a month marker, not a claim that every underlying record was current then. The build's `as_of` cannot precede that marker. Original member path, exact byte digest, byte count, complete logical record count and parser/mapping/selection digests determine each input identity. Storage location remains separate acquisition metadata. ONS has no per-member versions sidecar in this supported path; release metadata is pinned in the descriptor rather than an invented file.

Every admitted member uses its audited native header and all columns. ONSPD declares EPSG:27700 for consumed grid coordinates; the reader separately validates geographic cells. NSUL declares no consumed geometry: its unused grid cells remain opaque native evidence. The full native fields are retained only after territory routing and observed-scope checks.

NSUL must declare each of its eleven reviewed regional CSV members exactly once. Missing, duplicated, unknown or mixed native/synthetic product rosters fail before source access. ONSPD accepts a unique explicitly selected set of reviewed non-BT area members; the UK-wide mixed file and BT member are rejected. This selected set does not establish national directory completeness, postcode membership of an area file, or coverage of special/island records. The ordinary physical roster check still refuses undeclared, missing or multiply referenced files.

## Materialization, rights and recovery

`native_ons_intake.read_member` uses the bounded binary reader, hashes every original CSV byte including the BOM where present, counts all logical records and compares file identity/size/timestamps before and after the read. At EOF it reconciles the locked byte count, record count and digest. A header-only required member is refused. No mismatched lock value is silently refreshed.

The existing executor checks current grants before any source audit and again before admission or cached reuse. Observed ONS country evidence is checked against both scope and grant, including NSUL properties with no postcode. No country is inferred from an area or region filename. Excluded BT/NI rows arrive from the reader with their native payload removed and produce only the existing sanitized quarantine receipt: input ID, logical `row:N`, fixed exclusion rule/severity, count one and null diagnostic reference. Source tables, errors and receipts do not retain the excluded postcode, UPRN or other native cells.

Two sequential bounded COPY passes write `source` and `quarantine` in the executor's existing transaction. Each rereads and reconciles the complete original member. This deliberate extra read keeps exclusions bounded without adding a staging table or holding a relation-sized list. A failure in either pass rolls back both tables and cannot admit a partial member. Completed independent members remain eligible for verified reuse when the same lock resumes.

Admission and reuse validation streams the original member against two server cursors. Source rows compare by original logical row number. Quarantine coordinates compare by length and byte order so `row:2` precedes `row:10`, without casting untrusted stored text. Every expected row must match, neither output may have extras, and both cursors close on failure. The separate receipt verifier retains its own canonical ordering; this comparison order does not change receipt bytes.

Each original member has its own input ID and independent row numbering. Identical NSUL rows, repeated relationships across regions, conflicting postcodes for one UPRN and blank-postcode properties remain distinct source evidence. A missing postcode retains its UPRN, country and explicit missing reason. Intake neither counts votes nor chooses a winning postcode, and publication metadata does not establish current property membership.

## Bounds and acceptance

The reader has the existing 8192-byte physical-record limit and never reads a whole member. COPY and source/quarantine reconciliation hold one record at a time. Complete bounded receipt verification additionally depends on the separately reviewed [issue #42](https://github.com/jamiethompson/postcod.es/issues/42) source/quarantine cursor change; this integration does not alter `identity.py` or `materialization.py`. PostgreSQL ordering, disk/WAL requirements, national throughput, later-stage closure materialization and source acquisition remain outside this evidence.

The fixture suite in `tests/test_v4_native_ons_intake.py` checks one-worker execution, two-worker rebuilding and verified reuse; preservation of original member/row coordinates and unresolved/conflicting NSUL evidence; sanitized exclusions including single/double-digit coordinates; complete NSUL roster refusal; metadata binding; required empty members; current-grant denial before cached source reads; and rollback when bytes change before the second COPY's EOF, followed by successful resume.

The installed-command test runs outside the checkout, clears inherited Python/PostgreSQL/pipeline settings, ingests with one worker, verifies reuse with two workers and confirms full-build refusal. It requires a fresh matching installation through `V4_INSTALLED_CLI`; database tests require the explicit owned-cluster tools directory in `V4_TEST_POSTGRES_BIN`. These fixtures do not establish national execution readiness.

Local verification on 2026-12-19 used Python 3.15.0 / Unicode 17, PostgreSQL 18.2 and PostGIS 3.6.2. A fresh locked installation passed all eleven dependency checks; all 73 runtime/resource files matched the checkout from outside it. The ONS intake, native ONS reader, independent ONS, native LIDS intake and policy-planning selection passed **57 tests and 189 subtests**, with no failures or skips, including both installed-command paths. Frozen C0 vectors passed unchanged. Broader integrated acceptance, including the bounded receipt verifier, remains recorded separately by the M3 lead.

```sh
python -m pytest -q tests/test_v4_native_ons_intake.py tests/test_v4_native_ons.py \
  tests/test_v4_m3_ons_independent.py tests/test_v4_native_lids_intake.py \
  tests/test_v4_policy_planning.py
```
