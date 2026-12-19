# M3 independent acceptance

M3 is in progress under [issue #19](https://github.com/jamiethompson/postcod.es/issues/19).
Quinn owns independent verification; Alex owns the source-specific decision to
proceed and integration. This document records acceptance requirements until
executed evidence is added. It does not claim native-source compatibility,
national coverage, source permission or a completed M3 implementation.

## Source-contract gate

[Issue #36](https://github.com/jamiethompson/postcod.es/issues/36) precedes each
affected native adapter and its native-format fixtures. For all six sources,
reviewers must distinguish:

- The actual historical release used for February work from the latest release
  located at the audit date; a local filename containing `latest` proves neither.
- Publisher guide statements, delivered schema metadata and observations of data
  values. A generic GeoPackage geometry declaration does not establish actual
  geometry families or their validity.
- Native deliveries from local transformations, especially the combined Open
  Names CSV. A hosted service's schema does not establish a downloadable CSV's
  column names.
- Changed, evidenced unchanged and unverified aspects of the contract. Missing
  historical or current evidence is an explicit gate, not an implied match.

Independent review compares the captured headers, rosters, layer declarations,
version metadata and permitted guide evidence with originals. Any recorded digest
must identify the precise inspected bytes and their scope: a header digest does
not verify its full member. No restricted rows or national archives belong in Git.
Fixtures use invented values and the reviewed native schema, with no live download
dependency. A fixture proves only the behavior exercised by the tested reader.

## Required behavior by source

| Source | Independent cases required after its schema is verified |
| --- | --- |
| ONSPD | Exact release-specific country, date, coordinate, quality and user-type fields; equivalent postcode columns agree; valid calendar months and ordered lifetimes; blank versus malformed dates; coordinate pairs and sentinels; known territorial conflicts and BT exclusions before retention. |
| NSUL | Complete declared member roster; identical record positions in different members remain distinct evidence; blank postcode handling; duplicate pairs do not multiply support; conflicting current assignments remain unresolved; interruption and restart preserve member accounting. |
| LIDS roles 10 and 11 | Declared role, identifier namespaces and direction; original relationship key and version fields; duplicates do not inflate support; wrong role, reversed identifiers and incompatible fields fail explicitly. Numeric validity alone cannot prove UPRN/USRN direction. |
| Open Names | Delivered header and headerless member handling; first feature retained; exact record width and encoding; full postcodes versus districts; whole-road versus section parent identifiers; languages and names remain traceable; BT exclusions precede native/typed retention and downstream influence. |
| Open USRN | Declared layer, feature key, CRS and geometry metadata; actual geometry decoding against the supported family; positive identifiers; duplicate evidence versus conflicting facts; absent supplier fields are not synthesized. |
| Open Roads | Declared road-link layer, feature key, CRS and geometry metadata; unnamed links retained as explicit evidence; segment GUID and whole-road TOID remain separate; no invented direct postcode/USRN columns; invalid or incompatible geometries fail explicitly. |

Cross-source checks retain current-grant and scope validation on intake, admission
and reuse. Member identity and logical record or original feature key must be
recoverable from final lineage. Counts reconcile input records to accepted,
rejected and deliberately excluded records before aggregation. Reordering source
rows may change lineage while preserving answers; identical bytes, one/two-worker
execution and verified reuse must preserve the required identities.

## Installed execution and CI

[Issue #37](https://github.com/jamiethompson/postcod.es/issues/37) owns reproducible
CI preparation. Its acceptance must show the actual checked-out revision,
interpreter and Unicode versions, locked dependencies and PostgreSQL/PostGIS
versions. CLI commands run from an installed package outside the checkout, with
no source `PYTHONPATH`; in-process tests may intentionally test checkout modules
and must be labelled separately. Installation checks must compare packaged
resources with the reviewed checkout rather than merely proving imports work.

Database tests create and remove owned disposable clusters through the existing
socket-only harness; they never accept an ambient production DSN. Missing
PostgreSQL tools, the required spatial extension or an installed CLI must fail the
CI job instead of silently skipping the acceptance suite. Record the complete
pass/fail/skip counts and preserve the failure output. No national downloads,
optional paid sources or live credentials are required.

## Performance and recovery evidence

After a source has a reviewed native schema and implemented reader, measure
permitted invented fixtures at multiple representative sizes. Record environment,
source/member/record counts and bytes, elapsed time, rows per second, peak memory,
disk and WAL usage, plus cold, warm and interrupted/restarted behavior. Explain
which measurements are observed and which are unavailable. Budgets follow those
measurements; synthetic scaling does not establish national performance.

Streaming, bulk insertion and set-based joins should avoid memory growth
proportional to complete source payloads or repeated per-row database round trips.
This is a review criterion to verify against measured behavior, not an assertion
that the unimplemented native readers already meet it. Do not weaken byte
verification, rights, provenance, completeness or recovery to improve timings.

## Execution record

### Fresh installed native LIDS checkpoint

Alex installed application revision
`d8ff96d833e6b86cf9cae1813f9e1c0f8bc67c8c` into a fresh isolated environment.
All 71 installed runtime/resource files matched that checkout byte for byte;
dependency closure covered 11 requested distributions/extras. The full suite
passed **237 tests and 743 subtests in 269.77 seconds**, with zero failures or
skips, using CPython 3.15.0/Unicode 17.0.0, PostgreSQL 18.2 and PostGIS 3.6.2.
Installed CLI subprocesses ran outside the checkout with no source Python path.
This includes native LIDS one/two-worker intake, verified reuse and full-build
refusal. In-process tests use the reviewed checkout modules and are distinct
from those installed CLI subprocesses.

This receipt predates the subsequent streaming receipt change and additional
source readers; it does not certify their later executable bytes. Their focused
and final installed evidence must be recorded separately.

The inherited [M2 acceptance](../m2/acceptance.md) remains evidence for its exact
fixture runtime. The entries below distinguish newly executed source-reader and
CI checks from the later invented native-format registry intake checks. Native
matching and real-source admission remain unimplemented.

### Installed CI driver

Quinn independently installed CI implementation
`a28ca9309c9ef369112e4ae7f94d7719ec0e9c25` in a fresh environment, with only the
acceptance documentation added in the test checkout
`018432bd921f1f5c208a032900199b4338445d5a`. The retained application wheel is
158,142 bytes, SHA-256
`1aedf46102f10323b8780db15ce1819420b485dc0f0a8c80a75d5e0239bc72ec`.
All 69 installed module/resource files match the reviewed checkout. The complete
CI driver, started outside the checkout, passed C0 and **219 tests plus 677
subtests in 271.95 seconds**, with zero failed or skipped reports. This used
CPython 3.15.0/Unicode 17.0.0 and local PostgreSQL 18.2/PostGIS 3.6.2; dependency
closure checked 11 requested distributions/extras. JSON report `passed=896`
includes both top-level tests and subtests; `collected=219` counts test cases.

Independent review caught that Homebrew's current PostGIS formula is 3.7 while
the driver supports 3.6. Workflow commit
`d55b966a0cb5fdd876c65ea6e746fed0810d2d9a` replaces that unpinned extension install
with the checksum-pinned 3.6.2 source build. Further workflow-only corrections
make optional feature omissions and runner-path setup explicit. These do not
alter the locally tested driver or pipeline bytes. **A hosted workflow pass is a
separate acceptance gate**; the local run does not establish the hosted build.

### Native LIDS decoder

Independent review of runtime
`5954cdc95f41e92d185fbf4c6716a0aa3aefa8e2` found no outstanding decoder defect.
`tests/test_v4_native_lids_independent.py` passes **7 tests and 44 subtests** using
literal source-contract expectations. Combined with the implementation tests,
**14 tests and 71 subtests pass**. These are source-module tests, not installed
native CLI ingestion. No national source rows or downloads are used.

The independent cases verify both roles, original cells and duplicate record
positions, six-/seven-digit USRNs, integer boundaries, valid leap dates, malformed
calendars, optional versions, confidence refusal, inconsistent numeric reversal,
wrong identifier namespaces, strict headers/encoding and redacted errors. A
counted binary stream proves the first record is yielded after two bounded line
reads and a later oversized row consumes at most 4097 further bytes before
refusal. Invalid release metadata is rejected with zero CSV reads. Header-only
CSV behavior remains an explicit decoder/admission distinction. This does not
prove native source completeness, grants, currentness, reuse or durable restart.


### Native LIDS fixture intake

Quinn independently reviewed intake implementation
`b43530112b317416bdc51cc6a50884dfbe3a85a0`. The new
`tests/test_v4_m3_lids_intake_independent.py` passes **8 tests** against an owned
disposable PostgreSQL 18.2/PostGIS 3.6.2 cluster. Together with the implementation's
5 intake cases, **13 tests passed in 11.93 seconds**, with no skips. These are
source-module database checks; they do not establish installed native CLI behavior.

The cases prove that a later January build date retains December native coverage,
original native cells and distinct positions for duplicate rows; a sidecar-only
change changes just the affected input and its intake-node identity. Extra,
hardlinked and escaping sidecars fail before parsing. A cached run with a revoked
grant refuses before any source audit; full matching and nonfixture execution
are also refused. Empty required members and declared-count disagreements fail
resolution. Injecting a late malformed record or corrupting a typed stored value
aborts admission and removes the transaction's private tables. Restoring the
member permits resume with verified reuse of previously completed members.

No new intake defect was found at that revision. The fixture publisher/release
label remains synthetic; the exact pinned versions JSON and December coverage
establish the source-format vintage. This does not authorize a real source or
prove cross-source currentness. Installed execution and complete receipt-memory
bounds remain separate acceptance gates.


### Standalone Open Names reader

Quinn independently reviewed reader `75122a30f44db512a2471235054aad0ea346b9b8`
and its classification corrections `f59ca15` and `355da31`. The supplementary
published local-type page was independently retrieved: its SHA-256 matches the
pinned resource, and all 88 parsed values match exactly. No original audit capture
was changed. The [NamedPlace contract](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/feature-type/namedplace)
distinguishes settlement identifiers from compact postcode identifiers and gives
CSV point coordinates scale zero. These support the targeted identifier and
integer-coordinate checks without assuming that unused identifiers have a
universal format.

Review reproduced a P2 gap after the unknown-classification correction: an
invented postcode-shaped ID labelled as the known `Town` classification was
retained as an ordinary feature, including a BT identifier. Two independent
regression cases failed before `355da31` and pass after it. Non-postcode
classifications now reject postcode-shaped IDs before payload retention. An
ordinary road name that looks like a postcode remains text, not territory
evidence.

Seven independent cases in `tests/test_v4_m3_names_independent.py`, together with
the implementation suite, pass **17 tests and 66 subtests in 0.03 seconds**, with
zero failures or skips. The captured field order is the fixture oracle. The
checks preserve decomposed Unicode, quoted physical newlines and duplicate
logical positions; distinguish numbered whole roads and sections without making
up a USRN; validate full-postcode field agreement; and remove native payloads
from suspended generator locals in valid/excluded/valid sequences.

A counted stream proves that an exactly 65,536-byte multiline record, including
its initial BOM, is accepted while the next record remains unread. A 65,537-byte
record is refused within that bound plus one byte. Encoding and malformed-tail
errors exclude source cells from their messages. Invalid release, member and
header metadata fail before tile reads, including empty tiles. This is standalone
source-module acceptance using invented records; registry admission, source-byte
reconciliation, rights, currentness, recovery and native matching remain separate.

### Standalone ONSPD and NSUL readers

Quinn independently reviewed runtime
`54a281f8c6b0c53204115bdbb0521ccadb4f0778`. Seven adversarial checks in
`tests/test_v4_m3_ons_independent.py` use the pinned captured headers as a schema
oracle and invented records. Together with the implementation suite, **18 tests
and 111 subtests pass in 0.03 seconds**, with no failures or skips, under the
pinned CPython 3.15.0 environment. The initial cases found no defect; the
coordinate-range follow-up below records a subsequent finding and correction.

The cases check captured header bytes and historical-field rejection; restricted
members and altered underlying NSUL vintages fail before reading the header. A
valid/excluded/valid sequence preserves logical positions while the excluded
record yields no native payload, including in the suspended generator's locals.
A valid prefix is lazy; an invalid UTF-8, embedded-newline or oversized tail is
refused with at most 8193 additional bytes consumed.

Blank NSUL postcode retains its UPRN, country and missing-data reason. Coordinates
remain opaque native cells and cannot silently become typed points. Duplicate
positions, records from distinct members and conflicting assignments survive as
evidence without an inferred current winner or support count. ONSPD sentinel
pairs and same-month lifetimes retain their explicit meanings; inconsistent
coordinates and reversed or malformed dates fail.

A follow-up review reproduced P2 acceptance of consumed ONSPD easting/northing
values outside the supported national grid, including signed-64-bit maximum
values. The audited ONSPD guide identifies metre grid references with six-/seven-
digit fields. The [OS national-grid overview](https://ordnancesurvey.r-universe.dev/osbng/doc/osbng_overview.html)
gives extent `(0, 0)` to `(700000, 1300000)` metres. This supports a delivery bound,
not a claim that every point in the rectangle is valid land or country evidence.

The focused independent test first failed all four positive out-of-range cases
while its four inclusive corner cases passed. Runtime correction
`dddae65ce920eefbf5f9ae585653a493dd012400` now rejects those consumed out-of-range
points with `coordinate_invalid`, while quality-9 coordinates remain explicitly
unavailable. The complete ONS selection now passes **19 tests and 119 subtests in
0.03 seconds**, with zero failures/skips. No coordinate conversion or territory
inference was introduced.

These are source-module tests, not installed native CLI or registry-admission
acceptance. Source grants, complete selected-member reconciliation, source-byte
mutation, durable restart, cross-source currentness and performance remain
integration gates. No live data or restricted source rows were used in tests.


### Bounded intake receipt verification

Quinn independently reviewed streaming implementation
`24f3e23615bac183b118f8c7d11c5dc72dc3a47a`. No outstanding defect was found.
Five independent tests in `tests/test_v4_m3_streaming_independent.py` check the
ordered encoder and owned-database cursor boundaries. Together with the streaming
implementation and both native LIDS intake suites, **27 tests and 66 subtests
passed in 12.11 seconds**, with no failures or skips.

An independently assembled literal JSON stream matches the semantic receipt for
1,029 reverse-inserted rows with Unicode payloads. The checks also prove lazy
prefix handling, normalization collision refusal, a duplicate across rows 512/513,
and a late invalid quarantine count. Failure closes the server cursor without a
receipt; the connection remains usable and subsequent verification can reuse the
cursor name. Each quarantine text ordering key rejects non-ASCII characters,
while Unicode diagnostics and source payloads remain supported. This restriction
is explicit and matches current internal key producers; it is not a general
restriction on source names.

Independent fresh-process measurements used invented source rows on Darwin 25.1.0
arm64, CPython 3.15.0/Unicode 17.0.0 and PostgreSQL 18.2. The baseline loads the
previous `b435301` materialization verifier, as documented in the measurement
helper; canonical encoding remains byte-compatible.

| Verifier | Rows | Elapsed seconds | Traced Python peak bytes | Whole-client peak RSS bytes |
| --- | ---: | ---: | ---: | ---: |
| Streaming | 10,000 | 0.6898 | 833,348 | 47,906,816 |
| Streaming | 100,000 | 6.8473 | 833,301 | 47,857,664 |
| Previous buffering | 100,000 | 7.3878 | 185,115,256 | 393,478,144 |

Both 100,000-row runs produced 27,688,916 COPY bytes and identical semantic digest
`129fd63385f9cb0a260d6f945d2bdc46302ac6ec00591afa1ddab610cec181b9`
and physical digest
`b6a192e379f00d4fb6e24d9e6201a42233438d62a52b02793fdf57709e9ac237`.
This supports bounded Python memory for source/quarantine receipt verification,
subject to the 512-row batch and largest individual payload. It does not bound
PostgreSQL sort memory, downstream matching, arbitrary JSON row size or national
execution. Timings are diagnostic single runs; RSS includes the whole client
process, and PostgreSQL memory, WAL and disk peaks were not measured here.


## Independent LIDS contract review — 19 December 2026

**Verdict:** the observed December 2026 role 10 and role 11 delivery provides
sufficient schema evidence to implement and test a narrowly pinned CSV reader.
This is source-contract review, not executed reader acceptance or permission for a
national run. Other releases and unsupported shapes must remain explicit errors.

Quinn independently reopened the exact publisher ZIPs identified by Pip's
[role 10 capture](source-audit-evidence/LIDS-lids-2026-12_csv_Road-TOID-Street-USRN-10-schema.json)
and [role 11 capture](source-audit-evidence/LIDS-lids-2026-12_csv_BLPU-UPRN-Street-USRN-11-schema.json)
using bounded HTTP ranges. Both actual CSV headers match the historical extracted
members: UTF-8 BOM, CRLF and raw header SHA-256
`7d5112be480e0e400ca26c99406b4291a185eb45ccd7577b61b7cf331c2e5415`.
The eight columns, in order, are `CORRELATION_ID`, `IDENTIFIER_1`,
`VERSION_NUMBER_1`, `VERSION_DATE_1`, `IDENTIFIER_2`, `VERSION_NUMBER_2`,
`VERSION_DATE_2`, `CONFIDENCE`.

The independently retrieved embedded version JSON hashes equal the captured
values: role 10 `4914d3388f3c1cdffbdc9712dcf9a6eb94df13fb955dc2e95b358e37c81ad22a`
and role 11 `4d54b0ceb68b1dbe5337728b59e3017d220f60e2e7de9dfb01e5b2b6a1795997`.
Both identify LIDS Epoch 57 and December 2026; role 10 identifies whole Road TOID
then Street USRN, while role 11 identifies BLPU UPRN then Street USRN from
AddressBase Epoch 132. A filename or numeric column type alone is insufficient.

A bounded sample inspected the first 32 records of each current CSV in memory;
only the structural observations below were retained. This establishes observed
shapes, not complete-distribution statistics or integrity of either archive.

| Field | Independent observation and supported constraint |
| --- | --- |
| `CORRELATION_ID` | Text, not an integer: `Road_<IDENTIFIER_1>_Street_<IDENTIFIER_2>_10` or `BLPU_<IDENTIFIER_1>_Street_<IDENTIFIER_2>_11`. Compare the embedded native identifier text with both columns and the declared role. |
| `IDENTIFIER_1` | Role 10 samples use `osgb` followed by 16 ASCII digits; role 11 uses decimal UPRNs. Keep these namespaces separate. |
| `IDENTIFIER_2` | Decimal USRNs include six-, seven- and eight-digit examples. Do not impose an eight-character width. |
| Version numbers | All sampled cells were empty. The general guide permits optional integers, but a supplier-specific sign or minimum is unverified; do not invent a positive-only version rule. |
| Version dates | All 128 sampled values were 14 ASCII digits and parsed as valid calendar `YYYYMMDDhhmmss` values. Preserve the native value; no timezone is established. Non-sampled date spellings remain unverified. |
| `CONFIDENCE` | Every sample contains `Version information is correct`; both role-specific guides prescribe this constant. It concerns source-version agreement, not postcode/street matching certainty. |

The official [CSV attributes guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/linked-identifier-data-csv-attributes)
calls the key `RELATIONSHIP_ID`, unlike both inspected deliveries. Use the observed
`CORRELATION_ID` header for this supported family; an alias would conceal the
unresolved documentation difference. The guide makes version numbers and dates
optional but does not establish a literal `NULL` token or an exact date spelling.
An empty cell is the evidenced null form for numbers; optional dates are described
by the guide. Treat unsupported spellings as errors instead of silently coercing
them. Numeric representation bounds are implementation constraints, not supplier
semantic claims.

The [role 10 guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/road_toid_street_usrn_10)
explains that a whole-road relation follows shared road-link references. The
[role 11 guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/blpu_uprn_street_usrn_11)
includes provisional and historical properties, so a valid relationship does not
establish a current property assignment. Both documents prescribe the confidence
constant above; the other confidence strings in the general guide are not grounds
to accept them for these two roles.

Matching the correlation text detects reversed numeric columns when that text is
unchanged. It cannot identify a consistently fabricated correlation and reversed
payload by itself. Cross-source corroboration and duplicate handling remain
separate matching/acceptance requirements. No native records were committed.


## Independent six-source audit review — 19 December 2026

Quinn reviewed Pip's final audit commit
`b727371825e6409cca7f21f2315a579e8f4cc626`, including all 35 manifest-pinned
files. **GO for narrowly pinned native schema fixtures and reader implementation
for all six current sources.** This verdict does not approve actual acquisition,
complete source validity, currentness, downstream matching or a national run.

Independent historical inspection covered original CSV headers and ZIP rosters,
LIDS sidecars and read-only GeoPackage metadata. Current checks independently
repeated the LIDS header/sidecar and bounded in-memory observations recorded
above, the ONSPD LN and NSUL EE headers, both dated ONS ODT guide hashes, and
Open Names header/first-tile shape. The checked current ONSPD header SHA-256 is
`c43089d8d029f3a630bb4fc694219dbb65919268f11727c36e07506da82e1b9d`;
NSUL is `0599c37e9099d92522ae18fa400ef57071031d23c1f766a6b5f83a847b72697b`;
Open Names is `fe2b5c26ba4373805349cd3bef7c3a689347416482add9feed737863d457d4c7`.
These verify inspected header bytes, not full archives or all regional members.
The remaining current regional headers and full GeoPackage acquisitions were
reviewed through Pip's capture evidence; Quinn did not repeat those full downloads.

The current NSUL header and native Open Names header/first tile have a UTF-8 BOM;
the historical NSUL header does not. Open Names tiles are headerless, so dropping
the first logical record loses a feature. ONSPD's 2026 schema has 55 columns rather
than the historical 53; NSUL's upper-case geography columns and epoch-bearing
filenames are also real contract changes. The sources have distinct release and
underlying epochs; no common fictional source month is established.

Current Open USRN declares generic `GEOMETRY`, SRID 27700 and optional Z/M;
current Open Roads declares `LINESTRING`, SRID 27700 and no Z/M for road links.
Actual feature geometry families and validity were not inspected. These remain
reader validation requirements, as do full member identity, duplicate handling,
source grants and territory controls. Historical Open Names publisher release
identity is unverified; historical Open Roads timestamps support its alias but
are weaker than an authoritative publisher receipt. Neither gap needs a guessed
compatibility layer.

Review found a replay-tool defect: documented commands overwrote pinned report
files. The correction requires a fresh explicit output directory before any
network request and exclusive report creation. Offline checks covered missing
arguments, existing files/directories and fresh destinations with network calls
intercepted. All 32 original JSON evidence captures and their creation timestamps
remain unchanged; only the two helpers and their README manifest digests were
refreshed for this reviewed correction. Future replay never updates the manifest.
