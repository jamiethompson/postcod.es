# Independent ONS intake review

Quinn reviewed implementation `8c0df2074a87ac057eaacfa2c173c240cca8e728`
against the audited ONS source contracts and the existing PostgreSQL intake path.
The relevant implementation, tests, documentation and streaming-verification files
match PR #46 head `86d051505bb01d4b2186ed560221a20b227befd0`.
**No outstanding finding in this invented-fixture intake checkpoint.** This does
not approve national acquisition, complete directory coverage or native matching.

## Executed evidence

Six independent tests in `tests/test_v4_m3_ons_intake_independent.py` passed with
seven subtests in 8.02 seconds. The combined independent/implementation ONS intake,
ONS decoder and streaming selection passed **42 tests and 194 subtests in 26.93
seconds**, zero failures or skips. One installed-CLI test was explicitly deselected:
that requires an installation matching the complete integrated revision and is a
separate acceptance gate. These checks used CPython 3.15.0/Unicode 17.0.0 and owned,
disposable PostgreSQL 18.2/PostGIS 3.6.2 databases, with invented source records.

The independent cases establish the following boundaries:

- A member containing only three excluded rows retains a locked count of three,
  produces zero source rows and exactly three sanitized quarantine receipts, and
  supports verified reuse. No excluded postcode or original identifier appears in
  those outputs.
- Corrupted private copies of exclusion evidence fail original-member
  reconciliation: changed count, malformed large row coordinate, unexpected rule,
  diagnostic payload and an extra row. Both named cursors close after failure and
  the same connection can validate restored copies. Admitted append-only tables
  remain unchanged throughout these checks.
- Replacing source bytes after the first yielded record raises
  `input_changed_during_read` and leaves the requested receipt empty. Restoring the
  original member permits complete validation.
- Individually incorrect locked byte count, record count and digest are refused
  at EOF after a valid prefix; no partial receipt is published or silently refreshed.
- A duplicated ONSPD original member under a distinct declared role is refused
  before member reads.
- Moving the build date into January 2027 leaves native ONS input identities,
  publication metadata and parser release objects unchanged. NSUL remains its
  September 2026 publication with AddressBase epoch 128 / June 25 input and May
  Code-Point Open; ONSPD remains November 2026.

The combined implementation cases additionally exercise complete NSUL rosters,
pre-read current-grant refusal, missing-postcode country scope, exclusions across
single/double-digit row numbers, one/two-worker parity, and rollback plus resume
when the second COPY pass reaches a changed member. Those checks run against the
streaming receipt verifier; the earlier buffered implementation is not the basis
of this combined verdict.

## Scope of the verdict

The existing executor owns transactions, grants, leases and immutable admission.
Two sequential COPY passes deliberately reread the member to avoid buffering all
excluded records. All source bytes and logical records are reconciled, including
excluded rows, before admission. Per-member provenance remains separate from
cross-source duplicate reconciliation and current-property decisions.

This is source-module/database acceptance, not a hosted or installed-CLI pass for
these new files. The earlier successful CI workflow tested an earlier revision.
National throughput, PostgreSQL sorting/WAL/disk bounds and downstream native
matching remain outside this review. No live download, restricted source row,
provider message or source grant was required for these tests.
