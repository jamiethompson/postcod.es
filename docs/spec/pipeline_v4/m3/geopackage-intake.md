# GeoPackage fixture intake

The [reviewed native readers](geopackage-readers.md) connect to the existing
PostgreSQL intake path for invented Open USRN and Open Roads fixtures. This is
an intake-only acceptance boundary: `fixture`, the designated `lab` database,
fixture-only grants and `v4 ingest` through I. A native lock cannot build L or
activate a candidate. No real-source execution or national coverage is asserted.

## Source and rights boundary

Resolution binds the audited product release, exact original member and selected
layer, ordered native columns, EPSG:27700, native parser code, mapping and SQLite
encoding version. Open USRN selects `osopenusrn_202612.gpkg` / `openUSRN`; Open
Roads selects `Data/oproad_gb.gpkg` / `road_link`. The complete package metadata
is checked by the source reader, including the unconsumed Roads layer schemas.
The reader does not claim to validate unconsumed layer features or establish
country containment from national-grid coordinates.

GeoPackage resolution requires an explicit caller-owned PostGIS connection.
The CLI uses the existing selected lab target and explicit DSN or `PIPELINE_DSN`;
the reader discovers no database and opens no additional PostgreSQL connection.
Direct Python resolution checks the same target designation and requires
autocommit to be disabled so the grant pointer locks survive source decoding.
The service validates the request, locks its referenced current-grant pointers,
and evaluates the strict registered revisions before scanning the source roster
or opening a source member. Every requested pointer must be returned by that
locking read. A first registration committed between the locking read and the
metadata read cannot authorize the attempt: it fails `grant_review_required`
before source access and requires a fresh transaction. This closes the READ
COMMITTED missing-pointer race while retaining immutable grant metadata checks
and stable pointer lock order. Execution and reuse retain their existing current
rights checks. Country is not present in these native rows, so the reviewed
source grant must cover all three GB countries; no country is inferred and the
fixture work scope is not broadened. The resulting immutable lock still records
`current_grant_state: pending`: this resolution check does not authorize later
execution or change an old lock.

## Complete-file reconciliation and transactions

`native_geopackage_intake.read_member` hashes every byte in bounded chunks before
decoding and again after complete iterator exhaustion. It compares device,
inode, size, modification and change times around the reads, rejects symlink
paths and SQLite journal/WAL sidecars, and reconciles the selected-layer feature
count. Declared non-null byte counts, record counts and digests are checked,
never silently overwritten. A receipt is produced only after successful EOF.
The existing immutable-file storage requirement remains: these checks detect
normal concurrent replacement or mutation and do not claim an adversarial file
snapshot mechanism. An empty selected layer is represented explicitly by zero
rows, not promoted into a completeness claim.

The source decoder validates at most 32 bounded rows per PostGIS query. Intake
fully decodes one such batch before opening COPY on that same connection, closes
COPY, then advances the iterator. This avoids issuing a geometry SELECT while
COPY is active. All batches belong to the existing fenced executor attempt
transaction. A malformed later geometry, byte change or EOF count disagreement
rolls back every earlier batch and cannot admit a partial completed node.

Before admission and warm reuse, a named PostgreSQL cursor compares every source
row against a new complete native read and requires both streams to end together.
Quarantine must be empty: malformed spatial source rows fail the input attempt.
Existing physical corruption quarantine, immutable materialization receipts,
resume behavior and current-grant checks remain in force.

## Lossless native cells and typed fields

`source.layer` and `source.feature_id` preserve the selected layer and original
SQLite integer primary key as text. `row_number` is the deterministic logical
position in numeric feature-key order. Repeated USRNs or supplier IDs remain
separate source records; this intake performs no matching or deduplication.

`fields.native` has `{encoding: "v4.sqlite-cells/1", cells: {...}}`. Every original
column maps to the closed pair `{storage_class, value}`:

| SQLite value returned by the reader | Storage class | JSON value |
| --- | --- | --- |
| NULL | `null` | `null` |
| Integer | `integer` | Exact signed integer |
| Finite real | `real` | 16 lowercase hexadecimal digits of big-endian IEEE 754 binary64 |
| Blob | `blob` | Lowercase hexadecimal bytes |
| Text | `text` | Lowercase hexadecimal original UTF-8 bytes |

This source-specific representation distinguishes real from integer values,
preserves signed zero where returned by SQLite, and retains decomposed Unicode
text through canonical JSON's NFC rules. The original GeoPackage geometry blob
is retained alongside typed canonical EWKB. `fields.typed` carries the reviewed
supplier meanings, canonical text and decoded geometry. No JSON float is added
to C0, no existing relation changes shape and no generic serialization layer or
additional database engine is introduced. The native mapping's `sqlite_cell`
type identifies this representation; existing CSV mapping types are unchanged.

## Verification

`tests/test_v4_native_geopackage_intake.py` uses invented packages built by the
independent fixture encoder from retained publisher metadata. It covers exact
native cells and feature coordinates, full-file/count mismatch, same-size late
mutation, sidecars and symlinks, 65-row decode/COPY sequencing and rollback,
current-grant refusal before source access, exact source contract and fixture
gates, one/two-worker semantic hashes, warm reuse corruption, restart recovery
and CLI connection ownership. The standalone geometry tests remain the authority
for malformed wrappers, WKB, CRS, dimensions, finite coordinates and delivery
extent. Test receipts and the independently installed gate are recorded against
the exact implementation commit; no live feature download is a test dependency.

Implementation receipt, 19 December 2026: Python 3.15.0 / Unicode 17,
PostgreSQL 18.2 / PostGIS 3.6, isolated socket-only test clusters. The focused
GeoPackage intake, store, registry, policy/planning/canonical, authorization and
both standalone GeoPackage suites passed **98 tests in 29.773 seconds**, with no
skips. The CSV CLI/LIDS/ONS regression run passed **20 tests** in 16.920 seconds;
its two explicitly installed-package tests were skipped and remain part of the
separate fresh-install acceptance gate. The offline C0 vectors also passed.
These invented inputs retain four rows per spatial member in feature-key order
`-5, 0, 9, 50`; one-worker, two-worker reuse and two-worker rebuild produce equal
semantic hashes. The late-failure fixture has 65 rows so it crosses two complete
32-row COPY batches before EOF failure. No national performance claim follows
from these fixture timings.

### Lead review and installed spatial commands

Alex reviewed implementation `17b5ccf8f54591a0f4759f5a4356c8452fbc24b9`
in the combined runtime `1ef658a` and added
`tests/test_v4_geopackage_intake_review.py`. Six tests plus five subtests passed
in 3.81 seconds with the same local Python/PostgreSQL environment above.
The review tests use the previously independent metadata/WKB fixture encoder.
They prove an actual malformed geometry after 32 copied rows rolls back the
whole attempt; changing metadata outside the selected layer invalidates the
whole-file digest before decoding; signed-64-bit extreme feature keys and
original SQLite cells survive PostgreSQL; extra/missing cached rows close the
cursor and allow revalidation; and changed encoding/mapping declarations fail
before source-roster access.

The sixth case runs a freshly installed CLI outside the checkout through spatial
lock creation, one-worker ingestion and two-worker reuse. All intake node keys,
semantic, lineage and physical receipts remain identical. The installed runtime
was built from `1ef658a`; this review adds tests and documentation only. This is
lead review, not a completed additional Quinn review or national-data acceptance.

### First-registration concurrency regression

The two-session fixture registers a missing grant after the locking SELECT and
before any metadata read. The original behavior admitted that unlocked pointer;
the corrected behavior refuses before roster/member access. A fresh transaction
accepts the registration, holds its pointer against an actual revocation until
transaction end, and then permits that revocation. A repeated-ID one-shot
iterator exercises the same required-pointer check. This changes admission only;
source records, lock identities, output counts and deterministic ordering are
unchanged for complete reviewed grants. No authorization survives a transaction.

Source-checkout verification on 19 December 2026 used Python 3.15.0,
PostgreSQL 18.2 and PostGIS 3.6 with disposable local clusters. The registry,
store, independent authorization, native GeoPackage intake and intake-review
suites ran 55 tests in 30.094 seconds: 54 passed and the fresh-installed-CLI
acceptance test was explicitly skipped. The final concurrency test also passed
in isolation. Running the regression against the original function fails at the
source-roster access guard. These source-focused checks do not replace the
separate fresh-wheel integration acceptance.
