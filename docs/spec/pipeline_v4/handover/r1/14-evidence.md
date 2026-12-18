# 14 · Evidence and continuation ledger

[Start](README.md) · [Milestones](00-delivery.md) · [Benchmarks](08-performance.md) · [Quality gates](09-verification.md) · [Release](10-release.md)

Copy this template to a dated work record at M0. Keep stable links to private evidence without committing sensitive reports. The next developer should be able to tell what was actually run without asking the previous developer.

## Handover state at issue

| Item | Evidence |
|---|---|
| Reference | GitHub main resolved to `42a12f7adfa1141664b3cd34dc2ec313d816ae8e`. Local review snapshot matched 152 Git blob identities. |
| V3 checks run | 59 root unittest tests passed. Seven identifier test functions passed directly without pytest. Seven smoke CSVs checked against their manifests. No live DB, migration or national run in this handover. |
| V4 examples | Synthetic input generator executed twice. Reference property query exercised on generated rows in SQLite. Independent arithmetic checked expected splits. Generated the B mutation and confirmed that only two CSVs change. Exercised the QA and four-way gap queries in SQLite with a substituted run ID for the PostgreSQL parameter. V4 application and database integration remain to be implemented. |
| Performance | Two Python-only measurements in [08](08-performance.md). No hardware-specific wall-time promise or selected second engine. |
| Commercial | Default GB open design, no paid data purchased and no permission inferred for restricted uses. No deployment performed. |
| Next action | Start [M0](00-delivery.md). Capture current checkout, permitted inputs, hardware and disposable baseline. |

## Session record

| Field | Enter before handoff |
|---|---|
| Date, author, reviewer, milestone and status | Use `planned`, `active`, `blocked`, `passed` or `failed` |
| Branch and commits | Starting revision, final revision, local modifications, uncommitted work, drift |
| Purpose and change | One behaviour or optimisation under evaluation, risk and rollback |
| Environment | CPU, cores, RAM, disk, OS, architecture, tool versions, package lock, extension versions and budget |
| Data | Input lock hash, coverage date, scope, policy digest, exclusions, snapshot locations and evidence permissions |
| Build | Run IDs, full release IDs, profile, engines, node hits and misses, hashes, output paths |
| Evidence | Exact redacted commands, exit codes, counts, test report, failures, unrun work, difference report and reproducibility check |
| Next action | First incomplete step, exact command or test, prerequisite, owner and evidence that would unblock it |

## Record observations

Use a row per scenario and run. Use `unmeasured` for an unknown quantity and `0` only for observed zero. Attach the raw timing series and the plan. Treat a failed attempt as a result.

| Run / arm / scope | Scenario | Node | Input / output rows | Wall s | CPU s | Peak RAM | Peak scratch | Spill / WAL | Cache reason |
|---|---|---|---:|---:|---:|---:|---:|---|---|
| To measure | Cold, warm, rerank, no-op, update or region | Stage ID | Pending | Pending | Pending | Pending | Pending | Pending | Pending |

| Release / nation / stratum | Live keys | Named choices | Manual | Multi | Eligible prefill | Correct / judged | Lower bound | Unknown truth |
|---|---:|---:|---:|---:|---:|---|---:|---:|
| To measure | Pending | Pending | Pending | Pending | Pending | Pending | Pending | Pending |

Add a row per gap category from [09](09-verification.md). Record new and lost answers separately. Include counts for every unsupported or status-only territory where permitted. Supply named-street coverage only with the independently justified denominator.

## Decision log

| ID | Default until reviewed | Evidence required to change it |
|---|---|---|
| D1 | Typed PostgreSQL as comparison implementation | Same-lock benchmark and semantic parity before adopting DuckDB for specific nodes |
| D2 | `gb_open` only, optional sources disabled | Release-specific evidence of rights, freshness, authority and incremental correct results |
| D3 | Direct property count ranking and offer mode | Independent adjudication, rule revision, ambiguity report and stratum certificate |
| D4 | Private spatial QA only | Coverage delta, precision, segment conflict and wrong-nearest examples |
| D5 | Geographic place separate, postal town null | Permitted full-unit mapping with dates and handling of conflicts |
| D6 | No automatic live activation | Named authorisation, target identity, eligible predecessor and rehearsed recovery |

For each change record owner, decision date, alternatives, selected behaviour, evidence, consequences and invalidated outputs. A new data source may affect ranking even if it is never displayed. Recheck downstream grants.

## Final review

- [ ] Supported clean setup, package lock, tools, OS and offline fixture commands documented.
- [ ] Legacy drift and two 0019 migrations accounted for. V3 and its live objects remain safe.
- [ ] Every output field maps to a permitted source or a documented calculation. Notices work on both free and paid paths.
- [ ] Rejected records, common origins, blank values, unknowns, duplicates, stale periods, territory exclusions and coordinate quality are measurable.
- [ ] Same-lock clean and cached runs match. A rank-only change reused I through S. Both old and new dependency edges tested on mutations.
- [ ] Smoke, property, mixed-format, spatial, regional, state transition and adversarial tests executed. Database and QA-only access tested with actual roles.
- [ ] National counts and timing recorded from actual releases, or national status explicitly blocked. The selected engine decision includes unsuccessful experiments.
- [ ] Independent truth set and precision certificate documented where applicable. Missing evidence disables automatic filling.
- [ ] Rights withdrawal, corruption, process failure, race, failed switch and restore rehearsed. Time to recover and responsible operator recorded.
- [ ] A second operator can build and explain a result from the approved artefacts, trace it to source records and reproduce the ledger.
- [ ] Candidate status, unresolved risks, authorisations and first next action reported separately from any live deployment.

## Final report format

1. State the highest completed milestone and exactly what remains unverified.
2. Give revision, release identity and reproducible commands.
3. Show before/after coverage, precision, time, storage and cost for comparable inputs.
4. List changed user-visible outcomes with one accepted example and one decline.
5. List every blocked source and operational dependency with owner and resolution.
6. Identify the authorised rollback target and report the drill. If no switch occurred, say so.
