# Authorization across the complete Open Names roster

[Issue #49](https://github.com/jamiethompson/postcod.es/issues/49) records a measured
problem with the complete invented 819-tile Names fixture: one current-grant
authorization took 2.870 seconds across 826 total input members. Profiling found
2,480 repeated grant-structure validations and 826 canonical hashes of the same
large grant inside one semantic-lock calculation.

The correction groups input permission evaluations by grant for each call.
Declaration structure is validated once per group; every input still receives
its own role, release, field, territory, purpose and operation-clock checks.
Semantic-lock construction calculates each grant digest once in that operation.
Nothing is retained between calls. Every executor authorization, current-pointer
lock, current registry read, full source-roster check and source-byte verification
remains in place.

The follow-up profile identified canonical text validation as the largest
remaining cost. ASCII text is already NFC and contains no surrogates, so its
existing canonical result can return immediately after the Unicode-runtime
check. Non-ASCII text follows the same normalization and surrogate rejection
path as before; the encoding contract and golden results do not change.

On the same local CPython 3.15 / PostgreSQL 18 fixture helper, the first grouping
change reduced authorization to 0.532 seconds. With the ASCII fast path, three
subsequent measurements were **0.3064, 0.3063 and 0.3091 seconds**; resolution
took 0.603 seconds (baseline 2.164). These are local single-authorization timings,
not full intake or national benchmarks. Full 819-node cold/reuse/recovery and
installed acceptance remain separate gates.

Tests cover a denied final member's role/release/field, review expiry between
members in one call, revocation and malformed declarations between calls,
semantic-lock equality with the repeated-digest reference, ASCII control
escaping, Unicode normalization and surrogate refusal. Existing rights,
canonical, roster and intake tests remain applicable. Runtime code fingerprints
change, requiring newly resolved locks; encoding and semantic rules do not.

## What repeats on hits and misses

At `86f1299`, one probe takes one shared admission lock, checks the exact
stored copy and uses its identifier when reporting damage. A two-session
test demonstrates that a second writer must wait during verification. After
rollback the replacement succeeds and the incident still names the original
copy. The verifier also checks the grant at the operation clock, the roster
on disk, applicable source bytes, receipts and locked parent copies.

To isolate file count, extend the invented request in `tests/v4_policy_fixture.py`
with distinct one-record LIDS 10 members under the same grant. Resolve each
request, register it in the owned test database, and call `store.cached` on the
policy node once per input before admission. Admit that node and repeat the
probes. The policy node isolates a single admission from recursive dependencies.
Every hit matched the admitted copy ID and all three receipt hashes.

| Files | Probes per case | Roster passes per case | Input validations per case | Live and locked input evaluations together per case | Admission locks per case | Ordinary cursor execute calls, miss / hit |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 10 | 10 | 100 | 200 | 10 | 110 / 230 |
| 100 | 100 | 100 | 10,000 | 20,000 | 100 | 1,100 / 2,300 |

The counters wrapped `check_roster`, `validate_input`, `policy._evaluate`,
`authorize` and the psycopg cursor methods. Each hit also opened one server
cursor and one COPY. These counts describe calls, not packets. At 1,000 files
a separate single probe made 1,000 validations and 2,000 input evaluations
on either path. A miss used 11 ordinary cursor calls and a hit used 23.

| Roles in the grant | Role lookups per permission pass | Membership sets per pass | Rights entries across the plan | Full grant digests for planning | Grant bytes hashed for those entries | Separate policy closure bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 100 | 1 | 601 | 1 | 2,620 | 2,935 |
| 1,000 | 1,000 | 1 | 6,001 | 1 | 19,720 | 20,035 |

The canonical sizes depend on the role names. This measurement appends
`lids_10.probeN` roles starting at the original input count. One miss also
hashed the grant twice during authorization, for 5,240 and 39,440 bytes.
A verified policy hit additionally checked its stored grant digest, taking
those totals to 7,860 and 59,160 bytes. The planner hashes each complete
grant once for all rights slices. It separately hashes the policy closure.
The role comparison test in `tests/test_v4_policy_planning.py` recorded
100 and 1,000 equality checks after grant validation. The earlier ordered
list took 5,050 and 500,500 positions by calculation.

**File-count scaling remains open.** Each probe still validates the entire
retained definition, compares the authoritative grant and walks the input
directory. A change to another member or to the active grant must still be
visible at the required boundary. A future change needs to separate validation
of immutable definitions from these live checks and demonstrate the same
refusals. Simply remembering the previous permission result would be unsafe.
