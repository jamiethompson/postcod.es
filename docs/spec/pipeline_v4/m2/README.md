# M2 PostgreSQL golden slice

Implemented and independently validated from integrated M1 commit
`cde17b34c56a0030e59dde75d980997c0da4e209`. [Issue #18](https://github.com/jamiethompson/postcod.es/issues/18)
tracks acceptance; Alex leads integration, Ada owns [transforms #31](https://github.com/jamiethompson/postcod.es/issues/31),
Grace owns [execution #32](https://github.com/jamiethompson/postcod.es/issues/32),
and Quinn owns [independent tests #33](https://github.com/jamiethompson/postcod.es/issues/33).
Morgan reviews critical contracts. The [C0 contracts](../contracts/README.md),
[M1 foundation](../m1/README.md) and preserved [synthetic fixture](../handover/r1/12-fixtures.md)
govern behavior. The [independent acceptance evidence](acceptance.md) records the
installed runtime, complete regression results and review corrections.

V3 has never been in production; the whole application remains preproduction. This milestone does not carry a live V3 migration or live-user compatibility requirement.

## Direct PostgreSQL interface

The engine exposes `materialize(conn, *, node, lock, root, tables, parents) -> None`.
`node` is the exact planned node and immutable envelope. `tables` maps each
declared logical stage output to a quoted `(schema, table)` destination;
`parents` maps each dependency role to its verified logical output handles.
The executor allocates attempt-private destinations under `v4_work`, distinguishing
the full run, node and try identity. The engine creates and populates every
declared typed relation, including empty outputs; it does not commit, acquire
leases, write the registry or activate public views. PostgreSQL performs the
joins; Python provides pinned Unicode normalization and canonical identities.

The executor owns byte verification, current-grant checks, leases/heartbeats,
schema and provenance validation, physical checks and fenced atomic admission.
Node semantic hashes bind a sorted `v4.materialized-node/1` output manifest of
`role`, `schema_digest`, `semantic_sha256` and `row_count`. A separate lineage
manifest includes source, evidence, parent, influence and flattened lineage
streams. Validate reachable source/parent/grant closure, not just counts.
Completed node/edge evidence stays immutable: corruption records an incident and
refuses reuse; explicit recovery can admit a newly verified materialization only
after matching original semantic and lineage identities. A changed result under
the same node key is a determinism incident.

M1 planning-intent locks remain inspectable and non-executable. M2 requires a
fresh lock with explicit executable transforms and relevant code/engine
fingerprints; execution never substitutes descriptors into an old lock. Candidate
inspection is private and unpublished. M1's five public views stay unavailable.

## Acceptance and design review

The target is 12 directory rows, 11 active, eight active GB, four active GB with
choices, eight street rows, three multi-street keys and zero prefills. Property
totals, unresolved membership, ranking, shares, territorial refusals and full
lineage must match the independent fixture expectations. Repeated attempts and
one/two workers preserve identities for identical bytes; reordered source rows
preserve answers while changing source lineage. Synthetic matching closure is
distinct from national coverage: fixture absence claims remain disabled.

Kevin's [cross-postcode conflict](https://github.com/jamiethompson/postcod.es/issues/18#issuecomment-7855123075)
and [same-size source mutation](https://github.com/jamiethompson/postcod.es/issues/18#issuecomment-7855240670)
are required cold/warm/restoration tests. His [standing guidance](https://github.com/jamiethompson/postcod.es/issues/13#issuecomment-7855362049)
is recorded in the repository [agent instructions](../../../../AGENTS.md): one
straightforward PostgreSQL path, one definition per rule, consistent descriptive
names and no speculative framework. Rights, correctness, provenance and recovery
remain mandatory. Each added abstraction must solve a current requirement.

No national build, production source permission or live publication follows from
this milestone. Exact executed evidence and remaining limitations belong in the
implementation PRs before these acceptance targets are marked complete.

## Executable identity and fixture request

`fixtures.golden.generate_fixture(root)` preserves the original generator bytes and
moves its legacy lock outside the eight-member input roster. The executable
request helpers are `fixtures.request.make_request(root, engine_fingerprint=...)`
and an explicit `refresh_request` for deliberate source mutations. The first pins
the original generator digests; the latter requests fresh digests during lock
resolution. Neither overwrites a resolved lock or modifies source bytes.

`manifest.executable_config()` binds the packaged C0 rule documents and concrete
relation schemas. `executable_transforms(config, engine_fingerprint)` pins the
actual PostgreSQL/PostGIS settings and relevant implementation modules. Typed
parser descriptors bind the adapter for each source role; a names-only adapter
change does not change the property-support parser. M2 accepts the reviewed fixed
fixture parameters only. A configuration the engine does not implement fails
before execution instead of becoming a misleading identity label.

The executable DAG gives S explicit D/E/N parents, reusing N's validated road
segments. L receives D/U/N/O/E/S/R so full lawful lineage is assembled from
explicit dependency handles. These extra dependencies correct the M1 intent
sketch for actual execution; M1 planning-only locks are not promoted implicitly.
Fixture capability domains always disable absence claims and production
eligibility. `scope.complete` describes the invented matching universe only;
false withholds street results as incomplete. The supplied coverage digest must
bind reconciled evidence, not merely a row or file count.

## Pure consumer resolution

`resolver.resolve_postcode(value, read_metadata=..., read_row=...)` implements
C0 precedence without an HTTP server or implicit database reads. Invalid input
and plausible BT return before either callback. Metadata supplies the full active
state, capability descriptor and a current-policy validation result; malformed,
stale or mismatched identities fail before membership. The caller must keep both
callbacks in one read-only repeatable-read snapshot. `read_row` takes the compact
postcode and full release ID, returning only the closed consumer fields.

The 23 preserved C0 resolver cases run against an explicitly in-memory policy
oracle, including national absence cases. This is distinct from real fixture
capabilities, which always return incomplete for absent keys. Incomplete matching
withholds stale street choices while retaining supported directory status. No
public view is activated by this helper.

## Unpublished candidate identity

After the executor rechecks current grants and materialized outputs, the candidate
helper constructs the C0 `v4.release/1` envelope from all eight roots and all five
projection streams. The full capability descriptor is reconstructed from the
retained lineage and compared with actual capability rows. The registered
candidate remains unsealed and ineligible for production; its build-evidence
receipt is not an M6 verification certificate. It neither changes public views
nor authorizes activation. Inspection checks the full release identity and its
`v4_` label before exposing private metadata; physical admission and current
rights remain executor checks.

Independent review added consumer regressions for positive support that rounds
to a `0.0000` share, malformed suggested results with multiple choices, and USRN
values outside int64. Zero rounded share remains a valid visible choice; invalid
cardinality and identifiers fail closed.

Critical review also requires candidate roots to equal `build_plan(lock)` exactly;
a valid materialization from a different lock is not sufficient. See the
[transform boundary corrections](transforms.md#critical-review-boundary-corrections)
for territory, snapshot epoch, selection/mapping and empty-result provenance
checks added through the independent feedback cycle.

Kevin's consumer review requires production metadata to name an eligible national
`gb_open` scope; fixture capabilities cannot become production eligible through
an active-state label. Supported GY, IM, JE and SPECIAL domains remain status-only.
Contradictory descriptors fail before membership. Installed rule digests and
immutable consumer enum sets are computed once per process; release metadata and
current-policy validation are checked on every lookup. This removes repeated
package reads without caching authorization or membership.

An asserted production-eligible scope also requires retained closure, all three GB
territories with complete property matching, and complete directory coverage for
every supported domain. Denied domains and status-only matching remain distinct;
no coverage is inferred for them. A contradictory eligibility claim is rejected
before membership even when its descriptor digest is internally consistent.

## Delivered boundary

The final reviewed runtime is `0afc7186c3f7880a28ae1cf10bfa8a961c0e3548`.
Independent fresh-wheel acceptance passes 217 tests and 669 subtests with no
failures or skips on Python 3.15/Unicode 17 and PostgreSQL 18.2/PostGIS 3.6.2.
All 69 installed module/resource files match the reviewed source bytes. The
golden candidate has 12 directory rows, eight street rows, 526 lineage records,
seven notices and six capability rows across 17 nodes, with zero prefills.
One/two-worker clean builds and verified reuse preserve candidate identity.

Kevin's ten inline findings were reproduced or validated, fixed with regression
coverage, and independently re-reviewed. Morgan also verified temporal/scope
refusals and malformed numeric-set quarantine. Reviews use COMMENT submissions
because agent roles share one GitHub account. There is no configured repository
CI workflow; the exact installed local evidence is recorded explicitly.

The final Open Names correction excludes BT districts before retaining native or
typed name values. Independent fresh and reused CLI builds retain one redacted
exclusion and the original 13:1 support, with no excluded content in source,
evidence or lineage. The same parser and scope checks govern intake and reuse.

M3 native adapters remain the next delivery boundary. M2 does not establish
native-source compatibility, national quality/performance, production permissions,
calibration, sealing or activation. Original inputs, C0 contracts, handover bytes,
V3 runtime and M0 comparison evidence remain preserved.

### Operation-local cache and rights work

A cache probe authorizes once before reading the current admission under `FOR
SHARE`. Verification and a subsequent damage incident retain that exact replica
identity. After rollback, the incident may quarantine only that replica if it is
still current; a concurrent replacement remains admitted. Recursive ancestor
verification and write-boundary authorization remain live checks. Missing
admission also performs one authorization and one protected admission read.

Within one validated grant evaluation, permitted roles use one local membership
set; ordered declarations remain unchanged. Planning computes one full grant
digest per grant for all rights slices, and registration computes one per grant
for its membership receipts. The policy closure still separately hashes its
complete policy/grants declaration. Nothing persists across operations, so grant
edits and operation clocks remain visible. Node and plan identities are unchanged.

The 100/1,000-role fixture measures one membership construction and 100/1,000
membership requests, plus one full grant digest for rights slices at each size;
it compares complete plans. Instrumented string equality counts are 100/1,000 for membership lookups
after declaration validation; the ordered declaration itself is retained. These
are operation counts, not timings. Grant bytes hashed equal the canonical declaration
size once per plan, with separate policy-closure hashing. Role-set memory is O(roles).

This is a guarded local correction, not file-count scaling acceptance. With F
independent input probes, full-lock authorization still validates F inputs per
probe, hence O(F²) input visits before recursive ancestors and write checks.
A hit previously duplicated that work inside the root probe; so did a miss.
Both now do it once. Ancestor traversal, whole-lock structural validation,
source-byte checks and admission/write boundaries still need a reviewed separation
of immutable structure from live permission and source checks. At 10× files the
remaining roster work can still grow 100×. Increasing rows separately increases
source-byte and physical verification work; national memory remains unresolved.
The historical 18-file/26.76 GB receipt, roughly 43-million-row LIDS report and
819-tile Names fixture are separate references. Current national counts, fan-out,
worst groups and memory budget remain unknown. Consolidated 819-tile recovery and
one/two-worker acceptance belong to integration and were not run for this patch.
