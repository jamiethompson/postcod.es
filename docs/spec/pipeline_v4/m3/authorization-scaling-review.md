# Independent grouped authorization review

Quinn reviewed `3dec7f5fbe979b06d6e5e31f0af74b8801f97d65` for
[issue #49](https://github.com/jamiethompson/postcod.es/issues/49).
**GO for the per-operation optimization; no outstanding correctness finding.**
The [implementation notes](authorization-scaling.md) and full Names execution
acceptance remain separate: this review verifies authorization and canonical
equivalence, not completion of the 819-node executor.

## Independent evidence

The combined implementation, independent authorization, policy-planning and
canonical selection passed **36 tests and 108 subtests in 2.23 seconds**, with no
failures or skips. The four independent tests are in
`tests/test_v4_m3_authorization_independent.py`.

- Interleaved inputs assigned to two grants still reject an unauthorized later
  product, insufficient derivation permission, territory, environment or fixture
  authority. A malformed final member remains a safe schema refusal.
- Repeated `PostgresStore.authorize` calls in an owned disposable database observe
  an advanced operation clock, a newly revoked current grant revision and a changed
  allowed revision. They respectively refuse expiry, revocation and revision drift
  without modifying the retained lock.
- A lock with two grants matches the frozen C0 encoding oracle, including each
  grant's influencing input slice. A later grant mutation changes the affected
  semantic identities; no digest result is retained across operations.
- Mixed nested ASCII controls, Unicode normalization, supplementary characters,
  normalized-key collisions and invalid surrogates agree with the independent C0
  oracle. The ASCII fast path still checks the pinned Unicode runtime first.

An independent complete-roster experiment used 826 input members, including all
819 Names tiles, on CPython 3.15.0/Unicode 17.0.0 and PostgreSQL 18.2/PostGIS 3.6.2.
Resolution took **0.662 seconds** and three authorizations took **0.347, 0.340 and
0.322 seconds**. These measurements independently reproduce the improvement from
the recorded 2.870-second baseline; they are not throughput or national benchmarks.

For a differential check, the pre-change manifest, policy and canonical functions
from `3dec7f5^` were executed against the same complete request and current runtime
code identities. The entire resolved-lock serialization and semantic-lock bytes
were exactly equal; both implementations accepted the same current registry
records. Holding code identities constant isolates algorithm equivalence. It does
not claim that old runtime fingerprints remain usable after code changes.

## Preserved boundaries

Inspection confirms that grouping lasts for one call only. Every input still
receives its own permission and operation-clock evaluation. Current registry
reads, pointer locking, complete physical-roster checks and executor authorization
calls remain in place. Full source reconciliation remains a separate existing
intake responsibility. No national inputs or new permissions were needed.
