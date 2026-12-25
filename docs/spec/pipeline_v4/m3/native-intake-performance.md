# Native per-member intake measurements

Alex ran the committed [measurement helper](../../../../scripts/v4_registry/measure_native_intake.py)
at `384a7a8` using invented LIDS role-11 CSV and Open Roads GeoPackages. Each
product/size ran in a fresh Python process and new owned, socket-only PostgreSQL
cluster. No existing database, real source rows or national archive is accepted
by the helper. [Raw receipts and their digests](native-intake-measurements/environment.json)
retain every phase, input digest, engine identity and source revision.

The host was an Apple M4 (10 logical CPUs, 16 GiB memory, Mac16,1), macOS arm64,
Python 3.15.0 / Unicode 17 and PostgreSQL 18.2 / PostGIS 3.6.2. Other acceptance
and measurement processes ran concurrently. These are single diagnostic samples;
they establish observed scaling and receipt parity, not isolated speed budgets.
`tracemalloc` ran during each measured phase and adds timing overhead. Fixture
generation and cluster setup are outside phase timings. The original runtime
bytes are the combined `1ef658a` checkpoint; later review/helper commits do not
change that runtime.

| Source | Rows | Original bytes | Audit seconds | Fresh COPY seconds | Verify seconds | Warm verify seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 1,027,908 | 0.46 | 0.67 | 2.94 | 2.90 |
| LIDS 11 CSV | 100,000 | 10,477,910 | 4.59 | 6.81 | 30.37 | 29.38 |
| Open Roads GeoPackage | 10,000 | 3,190,784 | 0.74 | 1.76 | 9.71 | 9.62 |
| Open Roads GeoPackage | 100,000 | 31,617,024 | 7.17 | 17.60 | 99.43 | 97.64 |

Audit exhausts the bounded native reader and reconciles the original source
receipt. COPY loads a new source relation. Verification rereads the source,
compares stored rows and computes the semantic/lineage/physical receipts. Warm
verification repeats those integrity checks; it does not claim zero source reads.
Fresh means new tables, not an operating-system cold-cache experiment.

| Source | Rows | COPY traced peak bytes | Verify traced peak bytes | Whole-process peak RSS bytes |
| --- | ---: | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 203,544 | 2,819,760 | 58,605,568 |
| LIDS 11 CSV | 100,000 | 203,526 | 2,822,885 | 49,168,384 |
| Open Roads GeoPackage | 10,000 | 2,372,806 | 11,461,358 | 84,574,208 |
| Open Roads GeoPackage | 100,000 | 2,336,030 | 11,461,309 | 83,640,320 |

The tenfold row increase did not produce proportional Python allocation growth
in these paths. The bound still depends on maximum row size, the 32-feature
geometry batch and 512-row receipt batch. RSS is the entire client process's
lifetime high-water mark, including setup/imports; it is not Python-only or
server memory. PostgreSQL memory and peak disk usage were not measured.

## Failure, recovery and resource limits

Each run next supplies an incorrect locked EOF count after all rows have been
copied. The expected `input_digest_mismatch` leaves zero rows in that attempt's
destination. A retry with the correct unchanged input succeeds. Fresh, warm and
recovered semantic, lineage and physical digests are exactly equal in all four
samples; counts alone are not the equality check. Original source hashes remain
unchanged. The raw receipts retain the exact identities and timings.

For 100,000 rows, the CSV failure/recovery COPY phases took 6.84/6.80 seconds;
the spatial phases took 16.79/16.69 seconds. Failed work still consumes WAL and
may leave reclaimable storage. Each phase records database-size snapshots and
owned-cluster WAL insert-LSN growth. For example, fresh COPY generated 72,326,984
WAL bytes for CSV and 124,676,360 for spatial rows. These totals include any
background cluster activity; read verification must not be described as zero-WAL
merely because the application issues no writes. Database size can also reflect
vacuum/reuse between phases, so snapshots are neither disk peaks nor additive
allocation totals.

This extends the earlier [receipt-only memory measurement](streaming.md) to
native audit, COPY, reread verification and rollback/retry. It does not measure
the whole executor, its complete-roster authorization overhead, downstream
matching, installed-command launch cost or national completeness. The separate
819-tile acceptance and final installed/hosted suites remain required. No new
engine, dependency, runtime switch or source permission follows from this helper.

Reproduce one sample per fresh process using the locked V4 interpreter:

```text
python scripts/v4_registry/measure_native_intake.py --product lids_11 --rows 100000 --postgres-bin POSTGRES_BIN --output NEW_RECEIPT.json
python scripts/v4_registry/measure_native_intake.py --product os_open_roads --rows 100000 --postgres-bin POSTGRES_BIN --output ANOTHER_NEW_RECEIPT.json
```

Use 10,000 rows for the smaller samples. Output files must not exist; preserve
prior receipts and compare new samples explicitly. These commands generate only
invented fixtures and always create and stop their own database cluster.

## Bounded native validation FETCHes

The native GeoPackage, LIDS, Names and ONS validators now consume each named
PostgreSQL cursor through one iterator with explicit `itersize=512`, including
the final extra-row check. Previously `fetchone()` sent a database `FETCH` for
every record; setting `itersize` alone would not change that behavior. Source
and sanitized quarantine iterators remain separate. In particular, the final
check must consume the existing iterator so it sees extra rows already buffered
inside a partial batch. No source replay, scope check, byte/hash/stat/count
reconciliation, current-grant lock, redaction rule or admission check is removed.
Row ordering, contents, lineage and receipt bytes are unchanged.

### Work and memory model

The 18 historical files/26.76 GB, approximately 43 million historical LIDS rows
and 819 Names tiles describe different workloads. Current national V4 row
counts, distinct keys, largest rows/groups and join fan-out remain unknown.
These fixtures have 10,000 or 100,000 source records per member. Roads uses that
many distinct feature keys; LIDS uses that many distinct UPRNs sharing one USRN.
Validation does no joins or per-group buffering: it compares each replayed
record to one stored source row or sanitized exclusion receipt.

For one stored stream of `N` rows, native validation now performs
`floor(N / 512) + 1` FETCHes, including a possible empty EOF request, instead of
`N + 1`. A partial last batch already establishes cursor exhaustion. The formula
applies separately to source and quarantine rows. Tenfold row growth therefore
adds proportional record comparisons and roughly tenfold batch traffic; tenfold
member growth repeats member setup, declarations, file hashing and EOF checks
tenfold. Splitting a fixed row total across more files adds partial batches and
per-file overhead. There is no scan of other members inside this validation
loop. This change does not remove the executor's separate roster/cache overhead
or establish the cost of the complete 819-tile path.

Each source cursor retains at most 512 decoded stored rows. Names and ONS can
also retain up to 512 sanitized quarantine rows at the same time, independently
of source size. One original record, expected row and canonical comparison
chunks are additional; GeoPackage replay retains its existing 32-feature decode
batch and bounded SQLite cache. The later receipt verifier retains its own
512-row batch after native validation closes its cursors. These are row-count
bounds, not a cap on maximum row/geometry/JSON bytes. PostgreSQL still sorts the
ordered relations and may spill; server memory and downstream matching memory
remain unmeasured. Per-record canonicalization and immutable member rereads are
still linear work. GeoPackage's existing PostGIS namespace lookup per reader and
geometry validation query per 32-feature batch also remain. Each validation
call replays the member once, including warm reuse. The measurement helper
performs seven reader passes per sample: audit, fresh COPY, fresh and warm
validation, failed EOF COPY, recovery COPY and recovery validation. Each
GeoPackage pass retains its before/after full-file hashes; CSV readers retain
their hash while reading.

### Boundary and integrity verification

`tests/test_v4_native_validation_batches.py` uses real PostgreSQL server cursors
for all four validators. Its 56 cases cover successful 511/512/513/1,024-row
streams, missing/extra source and quarantine rows around the 512-row boundary,
reader EOF integrity failure after matching rows, independent mixed streams,
actual bounded FETCH requests and cursor cleanup after success/failure. The
reader is invented in those focused cursor tests; existing intake tests retain
the full immutable-file, permission and sanitized-value checks.

Together with the existing GeoPackage, LIDS and ONS intake suites and targeted
Names reuse, excluded-only, cross-border and unsupported-postal-domain cases,
40 tests ran: 38 passed and two installed-CLI cases were skipped. The lead's separate
installed acceptance and full 819-tile execution are not rerun or claimed here.

### Paired measurements

The same committed helper now counts calls to the real psycopg
`ServerCursor._fetch_gen`, delegating to the original implementation unchanged.
Each consumed call issues one actual `FETCH FORWARD`, including empty EOF
requests. Counters retain only cursor names/counts and requested batch sizes;
they do not retain row histories or replace cursor iteration. These counts
exclude DECLARE/CLOSE, ordinary SELECTs, geometry validation, COPY and protocol
messages, so they are not a total-query or total-network-traffic claim.

Before and after samples use identical invented inputs, the same instrumented
helper, fresh Python processes and owned socket-only PostgreSQL clusters.
The before runtime is `70cb84f`; after runtime file digests and all raw sample
hashes are recorded in the [measurement ledger](native-validation-measurements/environment.json).
Both raw `checkout` fields show the base commit because the candidate was
measured before committing; the ledger identifies its exact executable files.
Host: Apple M4, Mac16,1, 10 logical CPUs, 16 GiB memory, macOS 26.1 arm64,
Python 3.15.0, psycopg 3.3.10, PostgreSQL 18.2 and PostGIS 3.6.2.
Before/after measurement processes and other development work ran concurrently.
These are single diagnostic samples with instrumentation and `tracemalloc`
overhead, not isolated timing budgets or a national-runtime forecast. They do
not measure Names/ONS client peaks or their full-roster path.

| Source | Rows | Native validation FETCHes before → after | All named-cursor FETCHes before → after | Fresh verify seconds before → after | Warm verify seconds before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 10,001 → 20 | 10,022 → 41 | 2.69 → 2.56 | 2.66 → 2.54 |
| LIDS 11 CSV | 100,000 | 100,001 → 196 | 100,198 → 393 | 28.07 → 25.39 | 28.32 → 25.10 |
| Open Roads GeoPackage | 10,000 | 10,001 → 20 | 10,022 → 41 | 9.53 → 9.35 | 9.52 → 9.40 |
| Open Roads GeoPackage | 100,000 | 100,001 → 196 | 100,198 → 393 | 97.41 → 101.18 | 96.65 → 101.13 |

The unchanged receipt verifier accounts for the other 21/197 FETCHes (source
plus the empty quarantine relation). Each phase's raw JSON separates native and
receipt cursors. The native validator issues only 512-row requests after this
change; 1-row requests occur only in the before samples. Large Roads elapsed
times increased in these concurrent samples despite fewer FETCHes; the observed
query reduction is not a claim that every end-to-end sample becomes faster.

| Source | Rows | Fresh verify traced peak bytes before → after | Process lifetime peak RSS bytes before → after |
| --- | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 2,822,445 → 2,920,352 | 59,621,376 → 57,212,928 |
| LIDS 11 CSV | 100,000 | 2,825,319 → 2,923,176 | 56,721,408 → 56,655,872 |
| Open Roads GeoPackage | 10,000 | 11,463,721 → 11,515,508 | 83,558,400 → 84,639,744 |
| Open Roads GeoPackage | 100,000 | 11,464,214 → 11,517,618 | 77,774,848 → 83,558,400 |

The 10x row increase leaves the candidate's traced verification peak near
2.92 MB for LIDS and 11.52 MB for Roads for these fixed row shapes. The larger
cursor buffer uses some additional Python memory; it does not grow with total
rows. RSS includes setup/imports and all phases. No server-memory bound follows
from those client measurements.

All four pairs have exactly equal original input bytes/hashes, audit receipts
and complete semantic/lineage/physical receipt triples. Every helper run also
checks fresh/warm/recovered receipt equality, unchanged original file hash and
zero committed destination rows after the intentionally wrong locked EOF count.
Raw samples retain all audit/COPY/verification/failure/recovery phases, WAL and
database-size snapshots. The ledger records their SHA-256 digests and exact
runtime file identities. Reproduce with the commands above at both row sizes;
use this change's instrumented helper in both checkouts and compare complete
receipts. These bounded per-member results leave the national memory, file-count,
cache and downstream execution gates open.
