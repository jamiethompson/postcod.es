# V4 handover review

Review date: 18 December 2026. Status: **proposed, not implemented**.

The authorised deliverable is a review and GitHub delivery plan. The [original handover](handover/r1/README.md) is preserved as supplied. Its embedded implementation prompt and operational commands are proposals, not separate instructions to execute them. This change does not implement V4, repair V3, run a database migration, or publish a release.

The architecture is a sound starting point: retain immutable originals and provenance, materialise property support independently of names and ranking, begin with whole-node reuse and PostgreSQL, and keep prefill disabled. The items below are specification gaps and decisions to resolve during implementation, **not observed V4 defects**. They do not block M0 preservation work.

## Review evidence and limits

The review team recorded these checks:

- All 16 Markdown documents were reviewed; the three Mermaid blocks and local document links were inventoried, and the local links resolve. This is not a rendered-diagram validation.
- The [synthetic generator](handover/r1/12-fixtures.md) ran twice with identical generated files and the expected `12 26 25 8` printout. This validates generation, not the proposed pipeline answers.
- The [A/B release recipe](handover/r1/10-release.md) changes only `names.csv`, `lids_10.csv`, and `lock.json` between A and B. No database publication or rollback was exercised.
- All seven [V3 smoke source manifests](../../../data/manifests/v3_smoke/) matched their local file hashes and sizes; the inputs contain nine rows in total.
- The 18 members in the [national source inventory](handover/r1/13-inventory.md) matched their declared local sizes, totalling **26,760,151,616 bytes**. National file hashes and permissions were not verified.
- No pipeline CLI, database integration checks, or repository test suite ran during this review. Licence permissions, national quality, coverage, performance, and operational readiness remain unverified.

The timings in [08 · Performance](handover/r1/08-performance.md#a-measured-small-improvement) are handover claims, not measurements reproduced in this review. M0 must preserve a runnable comparison harness, exact revisions, individual measurements, and output-equivalence evidence before using them as a project baseline.

## Contract decisions

### C1 · Canonical release envelope and encodings

[Architecture identity rules](handover/r1/02-architecture.md#identity-atomicity-and-restart) require a new release for a logic change even when answers coincide, but their construction sentence mentions the semantic lock and sorted unlabelled output digests. Output content alone cannot guarantee that requirement.

Before M1 contracts freeze, define a versioned canonical envelope containing role-tagged output identities, semantic transform/root keys, contract and policy digests, and any prefill-calibration certificate digest that affects ranking. Verification receipts generated after sealing must bind to the release without introducing a circular identity dependency. Specify candidate-ID encoding, field ordering, decimal scales and rounding, Unicode treatment, and nulls alongside the [deterministic artefact contract](handover/r1/05-model.md#deterministic-artefacts).

Acceptance: golden hash vectors shared by engines; a no-output-change rule revision changes the release ID; location, retrieval time, worker count, and execution IDs do not; a shortened collision fails; an identical key with different logical results is a determinism incident. Ranking changes must reuse I through S.

### C2 · Capability and completeness metadata

The [resolver contract](handover/r1/11-consumers.md#resolver-semantics) needs complete supported coverage before answering `unknown`, including when there is no postcode row. Per-row capability flags cannot answer that question for absent keys.

Define release-level scope, supported territories, completeness, health/eligibility, effective policy, and contract metadata in M1/M2. Publish the metadata with both projections and notices in the same atomic operation in M7. Supply a read-only query/example and contract tests; implementing an HTTP service remains outside this repository.

Acceptance: an absent key in a complete supported directory differs from an unsupported territory, incomplete regional data, and an unavailable release. Concurrent reads must observe mutually consistent projections and capability metadata for one release.

### C3 · Conflict states and denominators

The [matching decision table](handover/r1/06-matching.md#4-assemble-and-decide) refers to a "material unresolved conflict". Define an exhaustive mapping for missing links, multiple postcodes, multiple street IDs, conflicting names, temporal uncertainty, and contradictory independent observations. Distinguish missing evidence from contradictory evidence when one visible choice remains.

Keep `property_total` as the completeness denominator and sum of eligible displayed scores as the share denominator. In the [conflicting-property mutation](handover/r1/12-fixtures.md#mutate-one-condition-per-test), removing one West Parade vote changes scores to 12 and 1: shares are **0.9231 and 0.0769**, while `property_total` remains **14**. A share of `1.0000` alone never proves completeness or prefill eligibility.

Acceptance: M2/M5 fixtures assert counts, shares, state, reasons, and confidence separately; missing evidence cannot silently become a contradiction or a fabricated vote; unresolved identities cannot enable prefill.

### C4 · Executable negative cases

Extend the [golden fixture cases](handover/r1/12-fixtures.md#golden-answers-for-r1) with malformed input, plausible BT input, absent keys in a complete supported directory, incomplete regional input, corrupt objects, and denied or expired inputs. The expected results are distinct; they must not all collapse into a generic empty result.

Acceptance: exercise the real CLI against disposable databases in M2 and publication in M7. A fixture-only candidate already fails production eligibility, so that failure alone does not prove rights, integrity, completeness, or atomicity gates. Test each gate independently with an appropriately constructed candidate and assert its specific reason and unchanged active release.

### C5 · Revocation and the external-service boundary

[Rights enforcement](handover/r1/03-rights.md#implement-the-gate) and [recovery](handover/r1/10-release.md#5-routine-refresh-and-recovery) require withdrawal to invalidate dependent outputs and prevent unsafe restoration. Define the pipeline's concrete deactivation/access transition and atomic metadata update in M7, including the case where both active and predecessor releases are ineligible.

The pipeline owns grant rechecks, dependency tracing, publication eligibility, read access, and a reproducible revocation receipt. An explicitly named external-service owner must handle HTTP availability and downstream cache eviction; these are handover dependencies, not implied service implementation here.

Acceptance: revoked input cannot be reused, activated, or restored; a safe predecessor is restored only while authorised; lack of any eligible predecessor produces an explicit unavailable state. Record the external cache/serving procedure and its owner before operational sign-off.

### C6 · Postal exceptions and optional site counts

Version the [special-case routing table](handover/r1/07-territories.md) with permitted evidence, effective dates, and expected status/capability outcomes. "Known non-geographic" and "confirmed streetless" need evidence-backed rules; a large-user flag, missing property, or absence of a candidate does not establish either.

Before enabling site observations, define `property_count` for site-only rows in the [read model](handover/r1/05-model.md#read-model). A proposed default is zero, with the independent site count retained separately; this requires an explicit contract decision. Optional sources remain disabled until their rights and schema gates pass.

Acceptance: M3/M5 tests cover special versus malformed formats, temporal reuse, and missing versus confirmed streetless evidence. Pilot tests keep property votes and independent-site counts distinct. This optional pilot decision does not block the base profile.

## V3 baseline items for M0

- Both [Open Names expansion](../../../pipeline/sql/migrations/0019_v3_open_names_feature_expansion_spatial_fallback.sql) and [USRN metadata](../../../pipeline/sql/migrations/0019_v3_usrn_street_type_metadata.sql) use migration ID `0019`. The [migration runner](../../../pipeline/src/pipeline/db/migrations.py) derives IDs from filename prefixes and persists one row per ID. Record the collision and actual database state; add disposable-database regression evidence before choosing a repair. Do not renumber historical migrations blindly.
- The existing [Open Names migration test](../../../tests/test_migration_0019_open_names_feature_expansion_contract.py) and [USRN migration test](../../../tests/test_migration_0019_usrn_street_type_contract.py) inspect SQL text. Their assertions cannot establish executable SQL, migration ordering, or idempotence.
- The user's existing uncommitted [V3 workflow patch](../../../pipeline/src/pipeline/build/workflows.py) contains geometry-parameter text casts, aggregate `FILTER` placement fixes, and a `jsonb_build_object` text-parameter cast. Preserve and inventory the whole patch in M0. This documentation change neither adopts nor validates those repairs.

## Delivery dependencies and acceptance refinements

- **M0 → M1:** preserve the reference revision, local patch, source inventory, database state or exact blocker, and timing harness. Resolve C1 before concurrent implementations depend on shared identity contracts.
- **M1 → M2:** freeze schemas, registry/lock interfaces, explicit capabilities (C2), and the initial decision table (C3). Make the thin PostgreSQL slice executable before broadening adapters.
- **M3 and M4:** adapters can proceed independently after their interfaces freeze. Keep the V3-compatible control separate from r1 rule changes; compare identical permitted populations and include conversion, indexes, verification, and transfer costs. National evidence is required before promoting DuckDB or partition deltas on national-performance claims.
- **M5 and M6:** apply matching changes separately, with C3/C6 cases, before evaluating their effects. Verification and publication infrastructure may develop against synthetic outputs after M2; changed inputs/rules invalidate affected evidence and prefill certificates.
- **M7:** prove C2/C4/C5 with isolation, concurrency, interruption, corruption, failed activation, and A → B → A recovery drills. Test each safety gate independently.
- **M8 → M9:** require permitted compatible national inputs, fresh-versus-cached equivalence, complete metrics, independent rebuild and recovery evidence, and an operational owner. Missing national evidence remains a recorded blocker; it does not prevent independent engineering work. Live publication remains a separate authorised action.
