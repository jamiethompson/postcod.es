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
