# M1a · Input policy and planning

Issue [#16](https://github.com/jamiethompson/postcod.es/issues/16), owner Ada. Implementation base `95c32df4abf05dc590fbe7662e2e05f021150b7f`, branch `develop/v4-16-policy-planning`. The frozen [C0 contracts](../contracts/README.md) govern identities; the preserved handover remains unchanged. This foundation is separate from V3 and does not build, verify or publish a dataset.

The runtime canonical encoder is independent of the documentation validator and is checked against the frozen canonical bytes and hashes. It requires Unicode 17.0.0 when a V4 operation is used; importing the V4 namespace does not change V3's Python 3.11+ support. Duplicate keys, including NFC collisions, malformed Unicode and floating/exponential/nonfinite tokens fail explicitly. Unsealed integer `-0` normalizes to zero; sealed canonical documents reject it and require exact canonical bytes, as the normative C0 text specifies. The C0 offline validator's stricter unsealed parser is not imported as runtime behavior. Generic arrays preserve their declared order. Errors contain stable codes and operator recovery guidance without raw source values or local paths.

## Local request and resolved lock

`service.resolve_lock(spec_path, environment=..., root=...)` accepts the closed `v4.request/1` object with `profile`, `as_of`, `input_directory`, `scope`, `policy`, `grants`, `inputs`, `config` and `transforms`. The source namespace `input_directory` contains exactly the declared acquisition members; target configuration, request/lock documents and run logs may live elsewhere under `root`. Missing and extra members, escaping paths/symlinks, repeated storage identities, unsupported products and unknown schema fields fail. M1 audits UTF-8 CSV headers, every row width, byte hashes and exact byte/record counts; type-specific native adapters and CRS geometry validation remain M2/M3 work.

Each input has `role`, the closed C0 input `envelope`, `acquisition` (`path`, `retrieved_utc`, `origin`, `expected_header`), `grant_id`, and retained `selection`, `parser`, `mapping` descriptors. Only request `member_sha256`, `bytes` and `records` may be null/pending. Declared non-null identities never get silently replaced. The global role is `product.native_role`; supported base products are `onspd`, `nsul`, `os_open_usrn`, `os_open_names`, `os_open_roads`, `lids_10`, `lids_11`. The resolved wrapper adds each `input_id`, the closed C0 `lock`, and `lock_digest`, retaining the complete preimages. Movement of storage paths and retrieval times does not change semantic IDs.

`service.write_lock(lock, out)` persists canonical UTF-8 with an immutable no-clobber same-filesystem link, fsync and cleanup. It does not claim output publication. `service.plan_lock(...)` rechecks the lock, source roster, installed transform fingerprints and current grant validity. A plan has schema `v4.plan/1`, status `planned`, `execution_supported=false`, explicit node decisions/reasons and pending physical checks. It never reports a materialized build, verified candidate or cache hit without outstanding checks.

The fixture helper `tests/v4_policy_fixture.py` creates a complete seven-member request for integration tests; it is synthetic lab data and supplies no production authority. These are new V4 identities: V3 output rows and hashes do not change.

## Policy and influence

No production grant ships with this implementation. A `v4.grant/1` declaration explicitly retains ID/revision, decision (`allow`, `review`, `qa_only`, `deny`, `revoked`), fixture flag, products/releases/roles/fields/territories/environments, all eight permissions, effective timestamps, review obligation, reviewer/evidence ID, exact terms digest/reference and attribution. Current UTC operation time governs expiry, with inclusive start and exclusive end; `as_of` never extends a grant. Fixture scope/grants can target only `lab`; regional/control scopes cannot target production.

Resolution validates local reviewed declarations and explicitly records `current_grant_state=pending`. `plan_lock` accepts optional authoritative `grant_records`, keyed by grant ID. Without them, every node reports `grant_registry_not_checked` and current-state validation stays pending. An inspected empty registry fails `grant_review_required`; a current denied/revoked/expired grant fails its specific code before catalogue access. A changed current grant revision or content fails `grant_revision_changed`, requiring a new reviewed lock rather than silently updating the old identity. These checks do not invent an authoritative current pointer by sorting arbitrary revision labels.

M1 supports the full prediction baseline only: every influencing source requires acquisition, retention, derivation, ranking and public-lookup permissions. QA-only inputs cannot join this graph, including as hidden labels, losers or ranking influences. This intentionally fails closed rather than implementing a separate QA workspace. Reviews are retained declarations, not a new authenticity or legal-verification oracle. Further rights signatures, registry/current-state authority and operational withdrawal belong to later milestones.

Each node binds complete grant digests only for its transitive influencing roles, preserving immutable grant references in lineage. A revised grant changes every node using that grant, even when its permitted columns appear unchanged; an unrelated supplier's grant cannot invalidate U. This provenance constraint takes precedence over finer permission-only caching.

## Graph and semantic boundaries

The plan has P, one I per input role, and D/U/N/O/E/S/R/L. P always rechecks current rights. U depends only on NSUL and LIDS 11; names and ranking have no edge into it. O is an explicit typed empty stage. I through S never depend on the whole semantic lock. Ranking-only configuration changes preserve all I–S keys, while R/L change and P rechecks. Cache matches remain `reuse_pending_checks`; missing, uncommitted or unlogged objects explain their misses, and contradictory identity/integrity metadata fails with `cache_integrity_mismatch`.

Transform descriptors in this milestone are explicitly named `v4.planning-intent.<stage>/1`. They pin installed semantic module bytes, Unicode implementation bytes, stage configuration and output schemas; they are not implemented build engines. Recognized repository-relative module IDs resolve through installed package resources, making checkout and wheel behavior consistent. The standalone CSV parser fingerprint excludes ranking/default-configuration code. Future executable adapters/transforms require new reviewed descriptors and cannot claim completion through this foundation.

The runtime relation encoder follows the full normative C0 ordering contract, including descending, nullable and nulls-first order keys. The frozen offline oracle intentionally supports fewer fixture orders; its three unsupported-order examples are not universal invalid-schema cases. Both frozen positive row streams and duplicate-key failure remain unchanged. Fixture tests explicitly cover numeric descending order, nullable-key placement and repeated null keys.

## Attempt and lease contracts

`execution.new_attempt` creates the audit-only `v4.attempt/1` tuple `node_key`, canonical `run_id` UUID and positive `try_number`; new execution UUIDs never enter input or node identities. `v4.lease/1` adds `owner`, positive monotonic `fence`, `issued_at` and `expires_at`, with strict UTC timestamps and a positive interval. `validate_fence` requires the entire current claim to match and the current operation time to be inside the lease interval. Different owner, run/try, stale fence or expiry fails `lease_conflict` with exit 6.

These pure contracts do not acquire operational leases. Registry persistence, exclusive acquisition, heartbeat renewal, commit fencing, crash recovery and concurrency/race proof remain explicit M2 execution work. The M1 planner does not create attempts or leases as a side effect.

## Fixture evidence and review corrections

The targeted policy/identity suite has 27 tests. Its seven tiny local CSV members resolve to seven input IDs and a 16-node plan; no rows are materialized. Tests cover missing/extra/hash/size/count failures, traversal and an escaping symlink, repeated physical members, normalized duplicate JSON and closed nested fields, CSV header/row-width safety, pending-count resolution without source mutation, operation-time expiry/review and scoped permissions before source audit. Credential-bearing origin/terms references and unsupported CRS declarations fail. The immutable writer rejects incoherent retained preimages before creating any destination or temporary residue. Relocation/retrieval changes preserve all semantic IDs. Ranking-only changes preserve I–S, name-only configuration preserves U/D, and an unrelated name-source grant revision preserves U. Complete matching cache metadata produces 15 `reuse_pending_checks` decisions with physical checks still pending; a lost unlogged ancestor invalidates its descendants and integrity corruption refuses reuse.

Quinn's independent checkpoint review found a malformed native-role scalar that escaped as `TypeError`; it now fails safely before role composition and has a regression. The review also found omitted wheel contract resources in the M1a-only checkpoint. The shared package-data declaration now includes JSON contracts and migration SQL, and missing packaged contracts raise a safe V4 error. Grace independently owns actual installed-wheel CLI and disposable-registry integration evidence; those results are reported separately from this pure/local fixture suite.

Final M1a-branch verification on Python 3.15/Unicode 17 passes **113 root unittest tests** and **seven identifier pytest tests**. The unchanged offline C0 validator also passes its 13 envelope hashes, three JSON hashes, 32 rejection vectors, two positive row streams and remaining fixture/link/source checks. An additional exploratory 3,091 nested-type mutations returned no raw exceptions; this is robustness evidence, not proof that every semantically invalid input is rejected. `git diff --check` is clean. Reproduce with an isolated supported environment:

```sh
PYTHONPATH=pipeline/src:tests "$V4_PYTHON" -m unittest discover -s tests -p 'test_*.py' -v
"$V4_PYTHON" -m pytest -q pipeline/tests
"$V4_PYTHON" docs/spec/pipeline_v4/contracts/validate_vectors.py
git diff --check
```

No live downloads, national processing, production migrations, candidate activation or API-serving scope were added. The original handover and the user's pre-existing V3 workflow patch remain outside these changes.

Kevin’s runtime review identified repeated relation-bundle decoding on the lineage hot path. The lead’s fix prepares immutable field tuples and frozen enum sets once per process while preserving fresh `relation_bundle()` copies for callers. Five focused lineage tests now cover independent hash equality, 1 versus 1,000 distinct edges with exactly one resource read/decode, and rejection of malformed enums/types after cache warm-up. The full 113-test root suite and seven identifier tests pass after the fix.
