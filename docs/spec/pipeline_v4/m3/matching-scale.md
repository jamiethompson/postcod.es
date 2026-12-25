# Guarded matching-loop scale correction

This checkpoint removes repeated Python scans in E, R and the final lookup
projection against revision `70cb84f`. It does not authorize full native execution
or establish national acceptance. The native guard and all matching, temporal,
name-selection, rank, share and provenance contracts stay unchanged.

The workloads are distinct: M0 checked 18 historical files totalling
26,760,151,616 bytes; V3 reported approximately 43 million LIDS rows; native
Names has 819 tiles. Current national V4 row totals, distinct postcode/property/
street counts, duplicate and join fan-out, largest groups and memory budget are
unknown. These fixtures measure operation growth, not national throughput.

## Execution and memory model

E groups its already-fetched joined rows once by postcode and eligible
postcode/USRN. For each summary it accumulates invalid direct-use parents once,
and groups edge roles once by parent. A direct directory use remains included;
any invalid direct assignment/link/name use excludes other parents, even when
another use of the same parent is valid. Historical parent roles retain the
previous semantics. R groups fetched SQL candidates once by postcode. The lookup
projection groups fetched ranked rows once and still sorts each postcode by rank.
SQL computes the same eligibility, union votes, ordering and integer shares.

The touched E/R/lookup output loops flush at most 500 rows per relation with the
existing `insert`/`executemany` path. Each relation keeps at most 499 pending rows
between flushes. Pending output memory is bounded independently of retained
inputs; the helpers do not copy the full run into a second output list. This is
an `executemany` invocation bound, not a measurement of network packets or SQL
server execution costs. The whole-relation evidence and lineage writes are
unchanged and are not covered by this bound.

Grouping adds references to existing rows. It is **not streaming**:
`common.rows/query/sources` still fetch whole relations; E retains joined rows,
summaries and support rows; `Evidence` retains known and newly derived claims;
projection retains the complete lineage closure and ranked relation. Client
memory remains O(rows + parents), including fan-out and required derived edges,
with substantial Python/JSON overhead. `Evidence.flush` still materializes
whole evidence/parent write lists. Full-list JSON parameters elsewhere, SQL join
plans/aggregates/fan-out and memory, provenance traversal for shared closures,
and the largest individual claim remain unresolved national execution blockers.
Do not describe this checkpoint as a scalable national implementation.

## Evidence

`tests/test_v4_matching_scale.py` executes test-only frozen copies of the three
pre-change modules from `70cb84f` against exactly the same invented row identities
as the changed code. It compares every captured output, including canonical
E claims, complete role-labelled parent rows and included/excluded influences.
Its skew includes shared parents with valid and invalid uses and a direct
directory parent with an invalid secondary use. Counts are actual iterable
visits and dictionary field reads, not timing estimates.

| Fixture | Before | After |
| --- | --- | --- |
| E: 100 / 1,000 postcodes, one joined row each | 20,000 / 2,000,000 joined-row visits | 100 / 1,000 |
| E: one postcode, 100 / 1,000 joined rows | 121,334 / 11,863,184 field reads | 2,437 / 24,337 |
| R: 100 / 1,000 postcodes, one candidate each | 10,000 / 1,000,000 candidate visits | 100 / 1,000 |
| Lookup: 100 / 1,000 postcodes, one ranked row each | 10,000 / 1,000,000 candidate visits | 100 / 1,000 |

For 100 / 1,000 distinct keys, R's ranked/influence/decision writes each use
1 / 2 `insert` invocations; lookup street/directory writes each use 1 / 2.
E's postcode/support writes each use 1 / 2 and influence writes 2 / 12.
No touched output batch exceeds 500 rows. Output ordering inside each relation
is retained; different relations may be flushed in a different order inside the
same caller-owned transaction.

`test_matching_grouping_preserves_every_sql_output_and_lineage` in
`tests/test_v4_m2_transforms.py` compares **all persisted relations** through L
between the frozen and changed loops, with the same admitted source identities.
It runs the golden fixture and versions adding 100 / 1,000 properties to one
postcode, including missing links and conflicting links. Golden rows retain
zero/absent candidate and name cases, terminated histories and unsupported
territories. It counts actual cursor `executemany` calls and verifies the
500-row bound for touched relations. Complete canonical relation comparisons
include ranks, shares, decisions, notices, capabilities, grants, excluded
influences and final lineage, independent of physical insertion order.

Validation uses the owned PostgreSQL 18/PostGIS harness and fixture sources;
there are no downloads, full 819-tile runs or published outputs. Deterministic
identity inputs, SQL ordering, parent-role sorting and exact decisions are
unchanged. See the [architecture overview](../../../architecture/README.md).

The persisted comparison recorded 8 / 8 / 12 touched-table `executemany` calls
for golden / +100 / +1,000 properties, with maximum batch sizes 73 / 272 / 500.
The source run passed 30 focused transform tests plus two scale tests. A freshly
built wheel is also checked with the same two modules, asserting that the imported
engine comes from the wheel installation rather than the source checkout.
