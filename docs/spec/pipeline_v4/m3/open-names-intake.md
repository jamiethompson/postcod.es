# Native Open Names intake boundary

## Complete-roster acceptance budget

The full 819-tile cold/failure/resume test remains mandatory. The first local
attempt ran for 1,046.39 seconds before an unexpected lease conflict; it is
retained as failed evidence, not successful recovery acceptance. Hosted suites
have taken roughly twice the local time at earlier installed checkpoints. CI's
job ceiling is therefore 90 minutes, allowing the complete cold and warm paths,
the regression suite and toolchain setup. This is an execution budget, not a
performance target. Lease duration, heartbeat rules, full-roster checks and
source validation are unchanged. Unexpected failures report admitted-member and
target-read counts to make a subsequent diagnosis easier. Final acceptance
still requires the exact installed revision to pass.

This implements the October 2026 [audited reader](open-names-reader.md) through
restartable I intake using invented fixtures in the lab. The complete seven-product
planning roster remains required. Native Open Names cannot execute later matching
or create a candidate release; `build` refuses before source reads.

## Identity and complete membership

All 819 original `Data/*.csv` members are mandatory, including members with only a
small number of records. Missing, duplicated, unknown or mixed native/synthetic
tiles fail before source audit. Every tile references the same original
`Doc/OS_Open_Names_Header.csv` through one `acquisition.header_path`; its exact raw
SHA-256 is retained in every parser descriptor. There is one physical header file,
not 819 copies or invented sidecars. Its sole shared metadata reference is the only
exception to unique storage-member references. Data/header collisions, other
metadata collisions, file aliases, hard links and undeclared files still fail.

Each input retains its original member, raw tile SHA-256, byte count and logical
record count. Source release is exactly `2026-10`, with source epoch `2026-10-01`;
a later requested as-of date does not relabel that vintage. The parser descriptor
pins the reader and identity modules plus the raw packaged bytes of both
`contracts/native_open_names_members.json` and
`contracts/native_open_names_local_types.json`. The original header digest is a
semantic dependency even when a different newline spelling decodes identically.
Changing that digest changes all 819 input and intake-node identities.

## Admission, exclusions and recovery

Existing current-grant authorization runs before source audit and before cached
reuse/admission. Execution requires fixture-only authority, a fixture publisher,
the full native field selection and mapping, lab scope and intake-only execution.
The supplier's `country_context` is checked against declared fixture scope and
grant territories. This within-or-nearest label remains context; it is not proof
of geometric containment or an authorization to process national source data.

Explicit `GY`, `JE`, `IM` and `GIR` postal domains in either a full postcode or
outward district are unsupported by this GB-only native intake contract. They
fail with sanitized `unsupported_source_territory` before source COPY retention;
the surrounding transaction rolls back the complete member. A broader fixture
scope or grant does not extend the reader's source capability. The same shared
check refuses a previously admitted incompatible cache during source reuse
validation. This separates explicit postal-domain evidence from the supplier's
within-or-nearest GB country context without asserting a country conflict.
Ordinary GB postcode prefixes do not determine England/Wales/Scotland permission:
the supplied context must independently occur in both scope and grant. BT
exclusions keep their existing sanitized handling.

The territory correction changes the I-transform fingerprint and requires a new
resolved lock; an old lock must not acquire the new behavior under its old
identity. Ordering and row coordinates remain deterministic. Eight invented
full-postcode/district combinations that previously passed the GB context check
now fail; supported GB cross-border context still passes with both permissions.
Fixture tests cover fresh member rollback, refusal of matching legacy cache
payloads, sanitized errors and independent scope/grant denial on both paths.

The focused territory-correction run against a fresh installed wheel passed
33 tests and 107 subtests, with no failures or skips, in 31.49 seconds. It includes
the native reader, native intake, independent Names reader/intake tests and the
installed full-build refusal. The 819-tile cold/failure/resume test was explicitly
deselected; this focused correction does not claim that separate acceptance.
All 78 installed runtime/resource files matched the checkout and all 11 locked
dependency checks passed under CPython 3.15.0/Unicode 17 and owned PostgreSQL 18
with PostGIS 3.6. No source downloads were used.

The reader preserves the first headerless record, optional first-record BOM and
quoted multiline text. Provenance is `(input_id, row_number)`, where `row_number`
counts logical records from one; original member names remain in the input
envelope. Native and typed fields are retained for admitted records. BT exclusions
emit only the existing sanitized receipt: input identity, `row:N`, rule, severity,
count and a null diagnostic reference. Excluded names, IDs and postcodes are never
stored in the source relation or exclusion receipt.

Source and quarantine each use one sequential COPY pass. Both passes reconcile
original bytes, count and SHA-256 at EOF, and compare tile/header file state before
and after reading. Required empty tiles fail. The enclosing executor transaction
admits both relations together or rolls both back; cached relations are compared
to fresh source decoding through two server-side cursors. The relation encoder's
[bounded source/quarantine verification](streaming.md) remains in use. No full tile
or exclusion list is buffered. The header is bounded to 4 KiB and logical records
to the reader's 64 KiB limit; these are Python intake bounds, not claims about total
PostgreSQL memory, national throughput or total lock/planner memory.

This keeps the small source-specific intake module parallel to ONS intake. Its
headerless CSV and shared-header reconciliation remain explicit; it introduces no
general importer framework. Existing ONS and LIDS dispatch and contracts are
unchanged.

## Validation status and measured full-roster cost

`tests/test_v4_native_names_intake.py` constructs all 819 original tile names with
tiny invented records and exactly one shared header. Focused cases cover complete
roster refusal, shared-header identity changes, both packaged resources, storage
aliases, empty tiles, mid-read header changes and country-context scope. The full
integration case includes first/multiline logical coordinates, sanitized exclusion
counts, late second-COPY failure, transaction rollback, two-worker resume, cached
reuse and current grant denial. Its full execution is an outstanding acceptance
gate at this implementation checkpoint. The focused Open Names intake, native
reader/independent tests and existing ONS/LIDS intake regressions passed: 34 tests
and 79 subtests, zero failures/skips, 51.57 seconds. The pending full-roster
integration and two installed CLI cases were explicitly deselected for that run.

On the local Python 3.15.0/Unicode 17, PostgreSQL 18.2/PostGIS 3.6.2 fixture setup,
resolving the complete 819-tile request took 2.164 seconds and one existing
`PostgresStore.authorize` call took 2.870 seconds. Intake currently repeats that
whole-lock validation several times per member. Those measurements expose a real
scaling cost; they do not justify reducing the native roster or bypassing rights.
The lead developer owns the separately reviewed authorization improvement before
full-roster intake acceptance. No national archive was scanned or executed.

Additional focused source tests pass: eight tests and 14 subtests in 41.30 seconds,
with the full executor case explicitly deselected. They prove second-COPY EOF
mismatch rolls back both private tables, corrected bytes can then be admitted,
changed/extra sanitized receipts and altered retained fields refuse reuse, named
cursors close on failure, all-excluded members reconcile across rows 9/10, and
publication or missing-header errors precede tile reads. These direct relation
tests complement the pending full executor gate; they do not replace it.

A fresh installed wheel also passed the native full-build refusal from outside
the checkout with the source directory withheld (one test, 6.85 seconds). All 78
packaged runtime/resource files matched source bytes, all 11 locked dependency
checks passed, and frozen C0 conformance passed. Installed wheel: 188,232 bytes,
SHA-256 `6f53ef4f2946ca2895a52be1bc08da194892779924ef58356a905c49f189d041`.
The full-roster test uses the installed CLI for two-worker resume when
`V4_INSTALLED_CLI` is set, as required by the installed CI harness.
