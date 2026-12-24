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

At the admission write boundary, recheck the time limits of the exact lock grants
whose current revisions were verified under transaction locks, after physical and
stage validation. Candidate registration repeats this same time rule after
coverage hashing and capability validation. A shared registry lock cannot prevent
`valid_until` or `review_due` passing during expensive verification. Expiry raises
the existing rights error and rolls back the transaction, preserving admissions
and candidate metadata. These checks do not repeat source roster walks, decoding,
input evaluation or database queries: added work is linear in distinct lock grants
per admission/candidate, with no added per-file, per-batch or per-row work. Valid
build identities and deterministic outputs are unchanged. National row totals,
fan-out, largest groups and memory budgets remain unmeasured; this closes the
expiry defect, not the broader national execution blockers in #49.
