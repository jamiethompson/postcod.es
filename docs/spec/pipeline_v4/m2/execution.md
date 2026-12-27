# M2 PostgreSQL execution and recovery

Owner: Grace, [issue #32](https://github.com/jamiethompson/postcod.es/issues/32),
within [M2 #18](https://github.com/jamiethompson/postcod.es/issues/18).
Base `cde17b34c56a0030e59dde75d980997c0da4e209`; branch
`develop/v4-m2-executor`. Ada owns fixture adapters/transforms; Alex owns the
executable identity, graph and resolution contracts. This page records the
operational store/executor implementation; the whole application remains
preproduction. No activation is added.

## One execution path

`engines.postgres.materialize(conn, *, node, lock, root, tables, parents)` fills
the executor's exact mapping of logical output roles to `(schema,table)` pairs.
It creates durable typed tables only at those names, never commits, writes the
registry or publishes. `parents` maps each declared dependency role to verified
output tables. Both one and two workers use this same implementation.

Attempt-private names are `v4_work.a_<24hex>_<relation>`, where the prefix hashes
the full execution UUID, node key and try number. Existing names fail closed.
Full identities and physical-name uniqueness remain in the catalogue. No
per-attempt schema or generic multi-engine framework is introduced.

Executable requests bind exact installed transform/adapter bytes and an actual
engine fingerprint. `engines.postgres.engine_fingerprint(conn)` returns PostgreSQL version,
PostGIS full version, server encoding and database collation/ctype. The PostGIS
string excludes exactly PROJ's `USER_WRITABLE_DIRECTORY` and `DATABASE_PATH`
fields, including paths containing spaces; every version, feature flag and
endpoint remains. Installation/cache locations cannot change semantic identity.
The actual normalized fingerprint is also retained in the run record.

Before source reads, run registration or leases, execution requires a reviewed
M2 executable transform family and matching actual fingerprint. It validates
current grant pointers before cache reads, and rehashes every original member
even on fully cached runs. A path/size/mtime-preserving change therefore fails
against an old lock. Planning remains an intent check with physical work pending.

### When the scheduler stops handing out work

[`run_lock`](../../../../pipeline/src/pipeline/v4/executor.py) gives each
worker at most one outstanding job. When all slots are occupied it waits for
a completion before submitting more. A rights or target refusal (exit 3)
or failure of the shared input directory check stops submission as soon
as the scheduler observes it. Work already in flight
keeps its normal transaction, permission and lease checks. The executor waits
for that work to settle before it marks the run failed.

An individual file failure still permits independent work to finish.
Dependent jobs check their parents before taking a lease. The reported
error stays the first failure in plan order, even if a later refusal stops
submission. A retry still requires the original directory contents and
current permission for the original lock.

The error code alone cannot tell the scheduler which jobs are affected.
[`validate_lock`](../../../../pipeline/src/pipeline/v4/service.py) sets
`stops_run` when the shared directory check fails. For instance, a missing
file there invalidates the roster for every worker. The same
`required_part_missing` from an individual read leaves other jobs eligible
to run. Both keep the original error message, recovery advice and exit 2.

In the [eight-input tests](../../../../tests/test_v4_permission_stop.py),
a refusal on the first input previously started all eight probes with either
worker count. Now the bound is one or two. With a local file failure all
seven unrelated files still finish. Tests also cover a refusal after taking
a lease and a successful resume once the injected refusal is removed.
Adding an undeclared file or moving one declared file out of the directory
after preflight also used to start all eight probes. Both now stop within
the worker count and resume after the original folder is restored. This
avoids further failed probes. Every authorization checks the folder. A
[command with continuous local monitoring](../m3/authorization-scaling.md#what-one-command-can-share)
can verify an unchanged listing without walking it again. A changed
folder, unsupported filesystem or lost observation requires a full walk.
An invalid grant record or changed installed code also affects all workers.

An unreadable subdirectory also makes the shared check fail. The CLI
returns `required_part_missing` (exit 2) with advice to restore access.
It does not expose the private path or write a new lock. When access is
restored, an undeclared file inside that folder gives `unexpected_part`.
See [the directory check and measurements](../m3/authorization-scaling.md#checking-the-input-folder).

The scheduler retains results and dependencies for the submitted plan.
Ten times as many successful jobs still means ten times the scheduling work
and result metadata for the same dependency pattern. Only the number of
outstanding jobs is bounded by the worker count.

## Operational leases and admission

Additive migration `0003_execution.sql` leaves the original migrations intact.
It adds attempt state, a monotonic PostgreSQL fence sequence, immutable physical
materialization/relation receipts, external incidents, mutable admission pointers
and append-only per-run node events. Completed node metadata and edges remain
immutable.

A single writer acquires a node lease under a transaction advisory lock. The
claim binds node, run, try, owner, monotonic fence and server-clock issue/expiry.
Heartbeat renews only the current unexpired claim. Expired attempts become
abandoned; a successor gets a larger fence. Materialization occurs in a separate
transaction at private table names. Commit checks current grants and the exact
unexpired writer fence after physical validation and again before finishing.
Failed SQL rolls back both private objects and catalogue admission. A stale
worker cannot publish its private tables over a successor.

Committed tables reject INSERT, UPDATE, DELETE and TRUNCATE. Physical cache
verification still rechecks actual columns, types, nullability, durable table
kind, table OID, row count and hashes; administrative tampering is not treated as
safe merely because triggers normally reject application writes. Parent reads
hold table locks while the stage consumes verified content. Grant pointer locks
prevent changing a relevant current grant between admission checks and commit.

Admission and reuse also independently read the complete reachable source/evidence
closure. They check original typed input rows, stable source coordinates and facts,
canonical evidence identities, parent DAG and exact grant union, referenced
evidence, foreign keys, postcode key coverage, and the complete flattened L
projection. Immutable node edges must exactly match declared dependency roles and
keys. The engine and verifier share the evidence/lineage rules in one location;
the verifier obtains fresh stored rows rather than trusting engine success.

## Hashes and explicit recovery

Logical hashes use the C0 relation encoder: declared schema digest, ordered exact
rows, fixed-scale decimals, explicit nulls and UTF-8. Output-set semantic hashes
use `v4.materialized-node/1` with role-labelled schema/hash/count entries sorted
by role. Lineage summaries include source/evidence/parent/influence/lineage roles.
Empty lineage sets have an explicit hash.

The physical hash covers actual PostgreSQL **ordered binary COPY serialization**
of the declared columns, with byte counts. It is a verified database export
encoding, not a PostgreSQL heap-file checksum. Execution identifiers and physical
table names stay outside semantic and lineage identities.

### Recording reuse while permission is still current

[`reuse_if_verified`](../../../../pipeline/src/pipeline/v4/store.py) verifies
the exact copy and records its use in one PostgreSQL transaction. A miss
writes no reuse entry. On a hit the grant, admission and table locks stay
held until commit. Previously a second connection wrote the entry after
the first had released its locks. A grant could change in between.

Time can pass even under a lock. After inserting the history entry, both
the reuse and fresh build paths check grant deadlines. A refusal rolls back
the entry and any new admission in that transaction. It leaves earlier
entries intact. Expired permission does not indicate damaged storage.
Lease acquisition, failed attempts and reporting physical damage still
use separate transactions.

The [permission tests](../../../../tests/test_v4_permission_stop.py) use a
second session to try to lock the grant for replacement during registration.
They move the clock to the review or expiry deadline after the last real
insert, check the retained copies and resume with two workers.

For eight invented inputs, counting entries to `PostgresStore.connect` and
distinct PostgreSQL backend process IDs across `run_lock` through intake
gave 28 connections on a clean one-worker run before and after. An all-hit
retry went from 20 to 12 with either one or two workers. Each hit saves one
connection. The final clock check uses the validated time interval described
[below](#permission-deadlines-during-a-write). It does not scan input rows
or repeat the directory walk.

### Damage and recovery

During reuse we may know the saved copy's ID before checking its parents.
A shared authorization failure at any depth keeps its original refusal and
stops scheduling. It must never create a storage incident against the copy
being checked. A changed parser or invalid shared filename can return
`schema_mismatch` (exit 2). An unreadable installed definition returns
`semantic_dependency_mismatch` (exit 2) without a local path. Restoring the
shared input allows verification of the original copy again.
[Real database tests](../../../../tests/test_v4_run_authority.py) also delete
the stored list of output relations to check that actual damage still causes
quarantine.

Default reuse of changed/missing physical data records a separate integrity
incident, quarantines admission and fails the current run. It never edits a
completed node or erases its original receipt. Explicit rebuild computes fresh
private objects. Equal semantic/lineage hashes admit a new physical replica and
retain all old materializations/incidents. A differing result under the same key
records a determinism incident, retains both receipts and the candidate tables,
and refuses admission. Repeated attempts preserve producing objects and expose
which replica was used.

Resume creates a new run linked to the requested previous run, requires the same
lock and actual engine, then validates checkpoints through the ordinary reuse
path. It does not rewrite the old attempt's history. Resume and rebuild are
mutually exclusive. A complete build registers the full C0 unpublished candidate claim, all eight
root identities and five semantic outputs under its release ID and deterministic
dataset label. Additive migration `0003_execution.sql` retains that exact
candidate on the run. Every output and current grant is reverified in the same
transaction before registration. Eligibility stays ineligible and sealed stays
false; no activation is produced.

## Verification

The owned PostgreSQL harness tests actual leases, heartbeat/expiry takeover,
stale commits, transactional failure rollback, byte/semantic reuse and replay
incidents without a live database DSN. Fixture grants are explicitly registered
by test setup; neither `lock` nor execution invents permissions. Final installed
CLI, one/two-worker fixture, corruption/recovery and full-suite results are
recorded with their tested commits in the PR and M2 acceptance page.

## Command surface

```sh
pipeline v4 ingest --lock resolved.json --checkout "$REVIEWED_GIT_REVISION" --environment lab --root "$POSTCODES_V4_ROOT" --workers 1
pipeline v4 build --lock resolved.json --checkout "$REVIEWED_GIT_REVISION" --environment lab --root "$POSTCODES_V4_ROOT" --workers 2
pipeline v4 inspect --lock resolved.json --run-id "$RUN_ID" --environment lab --root "$POSTCODES_V4_ROOT"
```

DSN selection uses the existing global `--dsn` or explicit `PIPELINE_DSN`.
`--engine postgres` is the sole execution engine. `--actor` records an operational
actor and defaults to the authenticated database role; it confers no rights.
`--resume RUN_ID` and `--rebuild` are mutually exclusive. Ingest stops after P/I;
build runs the complete executable graph. Results expose each node's identity,
semantic/lineage/physical hashes, materialization UUID, reuse/replay/recovery
decision and output table handles/counts. Inspection rechecks current rights and
the exact physical outputs recorded by the run; it never updates public views.
The common command run UUID matches the new execution attempt and its private audit receipt.

Candidate integration verifies a full 64-character release ID, its deterministic
dataset label, all eight roots and five output claims, ineligible/unsealed state,
matching inspect metadata and unchanged release identity on warm replay. Final
installed CLI and full-suite evidence is recorded in the
[independent acceptance page](acceptance.md). The focused infrastructure tests
also cover a source change after audit and missing BT exclusion receipts; both
fail before admission.

Typed source verification applies the same observed-territory scope and full
current-grant rules as intake on every reuse. An England-only claim cannot retain
island rows, and country-unknown property influence requires the explicit full-GB
grant. Excluded BT rows remain excluded with complete reconciliation receipts.

## Review corrections: incidents and historical inspection

A determinism incident is a persistent same-key disagreement. Neither an ordinary
P recheck nor an equal-content retry clears it. Acquisition and commit refuse
that node, and cache reads retain the original incident pointer. Equal-content
replica recovery applies only to physical corruption incidents.

Each materialization records the exact parent materializations consumed while
holding their admission/table locks. Run events retain their exact producing
materialization IDs. Final candidate verification and historical inspection read
those receipts, including their parent receipts, instead of substituting newer
admission pointers. Supersession and current admission state are separate fields;
historical table handles and producing decisions remain unchanged after warm
replay or rebuild.

### How inspection checks a shared input

When two results use the same input table, [`inspect_run`](../../../../pipeline/src/pipeline/v4/executor.py)
checks that copy once while it holds the database locks. Each result keeps its
own role and the decision recorded for that run. The record of completed checks
lasts for one inspection transaction. [`verified`](../../../../pipeline/src/pipeline/v4/store.py)
uses the node key, the exact stored copy identifier and the historical flag.
Only a successfully verified copy enters that record.

For example, rebuilding only the inputs can leave an older result pointing
at the original table. Inspection checks both copies even though they describe
the same logical input. Damage to the original still fails inspection. Each
new inspection starts again with current permissions. Before returning, the
executor checks the grant and file list again and reads the clock after the
directory walk. An expired grant or a review deadline reached during the
last check prevents a result from being returned.

[PostgreSQL tests](../../../../tests/test_v4_m2_store.py) counted the actual
validation calls on the same invented graph before and after this change.

| Source history rows | Stage validations before → after | Table verifications before → after |
| ---: | ---: | ---: |
| 526 | 80 → 17 | 209 → 47 |
| 5,260 | 80 → 17 | 209 → 47 |

At both sizes the 17 results reference 47 distinct tables. Their decisions,
exact copies, output receipts, lineage hashes and release identifier match the
build. [CLI tests](../../../../tests/test_v4_m2_acceptance.py) cover a mixed
history, damaged copies and revoked permission. The counts measure repeated
checks. Reading a larger table still costs more. Memory for checked handles
grows with distinct copies and output descriptors, without retaining table
rows. Each new copy still requires permission checks and a walk of its
ancestors. Whole-run costs remain under [#49](https://github.com/jamiethompson/postcod.es/issues/49)
and [#59](https://github.com/jamiethompson/postcod.es/issues/59).

Evidence reference checks also run when the evidence collection is empty, so a
populated D relation with dangling evidence IDs cannot be admitted. Canonical
validation failures while reading committed relation content, including decoded
JSON floats, are physical-integrity failures (exit 4) with quarantine and a
separate incident. New input errors and grant failures retain their own exits.
Seven real PostgreSQL store tests pass with the four focused review regressions.

The stored numeric-set validator checks list shape and each positive signed
64-bit USRN before ordering or uniqueness. A committed R row containing nested
`usrns=[[]]` now fails with exit 4, exactly one integrity incident and quarantined
admission; no raw Python type error escapes. All eight store tests pass against
disposable PostgreSQL (15.33 seconds at this checkpoint).

## Permission deadlines during a write

The database holds each current grant revision under a shared lock while the
writer verifies its work. Time can still pass. Immediately before recording a
materialization and after the last writer check, compare the locked grants with
a fresh clock reading. Do the same after hashing coverage and again after
linking the candidate to the run, inside the same transaction. Reaching
`review_due` or `valid_until` rolls back the write, including the admission
pointer or candidate link. A previously admitted result remains in place.

Each check reads the clock once. For the exact read-only declarations of
this invocation, use the [shared time interval](../m3/authorization-scaling.md#when-several-permissions-apply).
An out-of-range reading requires the original checks in declaration order
at that same instant. Standalone calls with mutable declarations still check
every grant. Candidate creation also retains one complete check after hashing
coverage. These clock checks add no inventory scans or database queries.
The folder fallback and the number of live permission rows remain open in
[issue #49](https://github.com/jamiethompson/postcod.es/issues/49).
