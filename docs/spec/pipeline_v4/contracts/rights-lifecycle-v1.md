# Rights, revocation and the service boundary · v1

Resolves C4/C5. Source: [rights gate](../handover/r1/03-rights.md#implement-the-gate), [activation](../handover/r1/10-release.md#4-physical-publication) and [recovery](../handover/r1/10-release.md#5-routine-refresh-and-recovery). These are engineering requirements, not a legal determination about any source. No new production grant is supplied by C0.

## Gates and exact failures

An influencing field/role must have an explicit in-date allow for the selected release, territory and purpose; unknown is review, not allow. Rights are checked before acquisition/import, every reuse, full influence closure, verification, activation and restore. A permission record must distinguish acquisition, retention, derivation, ranking, evaluation, public lookup, client retention and export. Losing candidates, dictionaries, suppressions and certificates count as influences. QA-only data may not affect commercial predictions or threshold selection.

Use stable machine codes and the existing [CLI exit classes](../handover/r1/10-release.md#2-cli-surface). One primary failure is the earliest failing gate; retain sorted permitted secondary codes. A fixture tests one gate at a time with all prior gates satisfied. Codes do not imply that their underlying source is licensed.

| Stage | Code | Exit | Consequence |
|---|---|---|---|
| P / any subsequent rights recheck | `grant_denied`, `grant_review_required`, `grant_expired`, `grant_scope_mismatch`, `grant_revoked` | 3 | Stop before content read/reuse where possible; no candidate or activation |
| I | `input_digest_mismatch`, `schema_mismatch`, `crs_mismatch`, `required_part_missing` | 2 | Do not commit I; do not use earlier cached descendants as a substitute |
| I routing | `territory_prefix_country_conflict`, `territory_country_unknown` | 2 | Quarantine only permitted diagnostics; block candidate until resolved |
| Reuse/integrity | `cache_integrity_mismatch` | 4 | Invalidate object and descendants; fail the current verification/reuse attempt; a new explicit rebuild can recover |
| Any sealed node replay | `determinism_incident` | 4 | Preserve lawful receipts, disallow reuse and publication |
| R | `calibration_invalid` | 4 | No enabled-prefill output from invalid or stale certificate |
| V | `coverage_incomplete`, `routing_incident`, `provenance_broken` | 4 | Ineligible candidate |
| A | `target_scope_forbidden`, `release_ineligible`, `dataset_version_collision` | 3, 4, 4 respectively | No active-set change |
| A compare-and-switch | `active_release_changed` | 6 | No change; operator must inspect current state before retry |

Grant validity is evaluated at the authenticated operation clock, recorded in an audit wrapper, using UTC and inclusive `valid_from`, exclusive `valid_until` timestamps. Semantic as-of dates do not extend an expired grant. A grant revision with no expiry must explicitly say null and document its review obligation; no implied perpetual permission. Calibration date validity is separately inclusive at both date endpoints under identity v1. When an enabled certificate expires, its current release becomes ineligible for its advertised prefill mode; do not mutate it in place.

Fixture grants are synthetic lab permissions. Rights-failure integration tests need an otherwise valid lab grant changed to denied/expired at the specific stage; they must fail on the intended code, not merely on a fixture-to-production rejection. Production target refusal is a separate test. Production-like activation gates may be tested with a mock policy oracle in a disposable environment; never mint a real production allow from synthetic data.

## Concrete pipeline withdrawal transition

The pipeline owns both the registry and database reader boundary. A withdrawal/expiry applies to every object in the **transitive influence closure**, including cached nodes, sealed candidates, active release, rollback predecessors, pinned versions, exports and retained backups. Denied objects cannot be reused, activated or restored even when their answer text is unchanged. Retention permissions are evaluated independently; keep only lawful audit metadata and handle deletion through a separately recorded retention procedure. Never edit archived raw bytes to erase influence; remove access or lawfully dispose of whole objects when required.

An operational revocation runs as the constrained pipeline publisher/security operator, using this ordered protocol:

1. Acquire the environment publication lock and a grant-state lock; serialize activation, restore and revocation. Record the new immutable grant revision and mark dependency closure ineligible. Block new leases and cache reads for that closure. If closure cannot yet be computed, fence the entire V4 environment.
2. Fence affected database reader and builder admission using the dedicated V4 roles/connection gate. Cancel and terminate existing affected sessions, including repeatable-read transactions and version-pinned readers; if attribution is uncertain, drain all dedicated V4 reader sessions. Verify none survive. Merely replacing views or revoking SELECT does not erase an already-open snapshot or client buffer. Failure to fence/drain leaves access disabled and the incident open.
3. Select only a retained predecessor that independently passes current grant, integrity, scope, certificate, contract, verification and target checks. Deterministic choice: newest prior successful activation sequence among eligible releases, with full release ID as a final tie-break. Never assume the immediately preceding release is safe. No eligible predecessor means choose no release.
4. In one bounded transaction publish either the safe predecessor's complete active set or the unavailable set: both lookup views become typed empty relations, capability and notices views become empty, singleton status becomes unavailable with null active references, and pointer/history/receipt reference update atomically. Status retains safe public routing policy and `lookup_unavailable`; private history records `grant_revoked`/`grant_expired`. Deny direct reader access to all revoked versioned tables/exports, not only views. Partial DDL failure rolls back, but the external access fence remains in effect.
5. Verify safe/empty views and role grants, then reopen only permitted database access. Emit a revocation event for the external owner. Recheck archived/pinned objects on every future access/restore. A deactivated release never becomes eligible just because the grant table changed again; fresh current-policy verification is required.

The semantic effect is atomic even though admission fencing surrounds the transaction. The withdrawal boundary is the successful fence/drain plus metadata commit, recorded explicitly; do not claim data already delivered to an external cache can be recalled by PostgreSQL. If the metadata transaction cannot complete, keep the environment fenced and report unavailable through the operational signal until repaired. Engineering tests must prove there are no new successful affected reads after the boundary, including old-session and direct-version attempts. Live production invocation requires separate authorization.

## Reproducible receipt and external handoff

`v4.revocation/1` is a closed canonical claim with `schema`, `cause_digest` (withdrawal/expiry evidence and grant revision), `policy_digest`, `affected_inputs`, `affected_nodes`, `affected_releases` (each sorted unique full digests), `previous_release_id` (digest or null), `replacement_release_id` (digest or null), `action` (`restore|deactivate`), `reason_codes` (sorted unique), `retention_plan_digest`. Its hash is the receipt ID. No raw source values, postcode keys, clock, actor or execution UUID appear. Execution attempts/signatures, fence/drain checks, observed current state, timestamps, notification acknowledgements and delivery status are attached externally. Repeating the same canonical decision yields the same claim hash; attempts remain separate. The active-state receipt is an outgoing reference, never an input into the revoked release ID.

The pipeline emits `v4.access-event/1`: `schema`, `environment`, `generation`, `availability`, `active_release_id` (digest or null), `revocation_receipt_id`, `invalidated_release_ids` (sorted unique), `action` (`evict_and_repin|stop_lookup`). This trusted private event carries no source records. It is an outbox item committed with the state transition; delivery/retry is audited outside the release identity.

**Named external role: `external_service_owner`.** This owner operates the separate HTTP/service and cache layer: stop unsafe requests, evict memory/CDN/client-reusable caches under the applicable agreement, block repopulation from invalidated versions, verify version-aware re-pinning, acknowledge the access event and record limits on already delivered values. The role's human/team assignee and contact procedure are **unknown** at C0 and are a required M9 operational sign-off item. `pipeline_operator` owns the database/registry procedure above. HTTP availability, downstream cache eviction and customer communications are external dependencies, not implied repository features. M7 can test an event-consumer stub; it cannot mark the external procedure complete without its owner's acknowledgement and recovery evidence.
