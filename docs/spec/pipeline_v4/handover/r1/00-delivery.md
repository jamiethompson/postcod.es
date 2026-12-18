# 00 · Implementation sequence

[Start](README.md) · [Reproduce V3](01-v3-baseline.md) · [Evidence template](14-evidence.md)

Build a vertical slice early. Keep the old CLI and results available until the replacement passes a clean rebuild, an update, an interruption and a rollback. Start each work session at the first unfinished milestone in the ledger.

## Work in the right place

Use [jamiethompson/postcod.es](https://github.com/jamiethompson/postcod.es). The separate [island research project](https://github.com/jamiethompson/crown-dependencies-onspd) can inform tests. Its harvested records have no blanket clearance. Do not merge old branches as a shortcut. The February review rejected an alternative implementation that would have reversed later changes.

Read `AGENTS.md` then `docs/README.md`, `docs/agent/start-here.md`, `docs/architecture/README.md`, and `docs/spec/pipeline_v3/{spec,data_model,canonicalisation}.md`. Apply the nested instructions in `docs`, `pipeline`, `pipeline/src/pipeline`, `data` and `tests` where relevant. If an expected path has moved, locate its successor and document the mapping.

| Proposed path relative to repository | Responsibility |
|---|---|
| `pipeline/src/pipeline/cli.py` | Register the `v4` namespace without changing V3 defaults |
| `pipeline/src/pipeline/v4/{cli,config,manifest,policy}.py` | Arguments, explicit settings, immutable inputs and authorisation |
| `pipeline/src/pipeline/v4/{plan,store,metrics}.py` | Dependencies, locks, identities, restart and instrumentation |
| `pipeline/src/pipeline/v4/adapters/` | Format-specific readers and contract tests |
| `pipeline/src/pipeline/v4/engines/` | PostgreSQL baseline and experimental DuckDB adapter under one interface |
| `pipeline/src/pipeline/v4/{directory,streets,support,spatial,rank}.py` | Pure stage orchestration and deterministic rules |
| `pipeline/src/pipeline/v4/{project,verify,publish}.py` | Read models, reports, signed-off publication and rollback |
| `pipeline/sql/v4/{migrations,queries}/` | Independently tracked DDL and parameterised SQL, outside V3 migration discovery |
| `pipeline/config/v4/` | Schema versions, per-source aliases, territory policy, rights, thresholds and attribution |
| `data/manifests/v4/` and `data/source_files/v4_fixture/` | Sanitised examples and tiny generated fixtures only |
| `tests/v4/` | Package with `__init__.py` for discovery, unit and integration suites |
| `docs/spec/pipeline_v4/` and `docs/architecture/` | Living contracts, source lineage, stages, CLI, runbooks and decisions |

Keep data, credentials, temporary databases, reports containing restricted inputs and local paths out of commits. Include lock files and a supported installation path for the chosen engine. Preserve `pipeline` as the CLI entry point. Update applicable repository instructions and indexes when adding V4-specific configuration, without redirecting existing V3 commands to untested code.

## Milestones

Each row is a reviewable change set. Use conventional commits on an authorised working branch. Before moving on, update tests, contracts, operational docs and the ledger. Record a dependency as blocked when appropriate and proceed with independent tasks.

| ID | Implement | Exit evidence |
|---|---|---|
| M0 · Preserve | Capture [baseline](01-v3-baseline.md), DB and repository drift, hardware and source inventory. Add reproducible timing to a comparison harness. | V3 smoke transcript or exact blocker, no changes to a live DB, migration collision covered by a failing regression case. |
| M1 · Guardrails | Create V4 migrations, CLI skeleton, [source policy](03-rights.md), manifest validators, ledger and cache planner. | Second migration is a no-op. Duplicate migration IDs, forbidden inputs and corrupt files fail. Plan explains every miss. |
| M2 · Thin slice | Generate [fixtures](12-fixtures.md). In PostgreSQL only, implement directory, one direct street link, support count and both projections. | End-to-end CLI outputs a valid suggested street and an empty active result. Denied and unknown territories behave differently. Same inputs give identical semantic hashes. |
| M3 · Ingest | Implement all required [GB adapters](04-sources.md), partition-safe loading, provenance and restart. Enable the [territory rules](07-territories.md). | Two files with the same row numbers remain distinct. A crash after one import does not require every import to repeat. No fabricated coordinates. |
| M4 · Compare | Reproduce the relevant V3 GB transformations for an apples-to-apples control. Materialise the property counts separately from names. Benchmark typed PostgreSQL and a bounded DuckDB/Parquet trial. | [Experiment report](08-performance.md) includes cold and warm costs, count parity, identical sorted outputs or enumerated defects. Record the engine decision. |
| M5 · Improve | Apply [matching rules](06-matching.md) separately. Add spatial fallback, conservative decisions, optional 8/12 name trial and eligibility checks. | Golden cases pass. One explicit report per logic change. Ranking-only changes leave the property join untouched. |
| M6 · Verify | Implement metric queries, regional closure, same-release comparison, source-removal checks, field-level evidence and withheld evaluation. | [Verification gates](09-verification.md) run automatically. With no independent truth, prefill stays disabled. |
| M7 · Operate | Create versioned projections, policies, indexes, read-only access, [publication and rollback](10-release.md), backups and health checks. | Concurrent-read and failed-publish drills, restart and a full A → B → A rehearsal in isolation. |
| M8 · National candidate | Run the selected implementation on compatible permitted full releases. Repeat from scratch and from cache. Produce a review bundle. | Counts, unresolved cases, speed, hardware, hashes, licences, caveats and operational owner recorded. National release remains pending if required evidence is unavailable. |
| M9 · Handover | Review [consumer behaviour](11-consumers.md), update install docs, archive the ledger and demonstrate recovery to another engineer. | Independent rebuild and runbook walkthrough. Changes to customer-facing systems or live releases require separate authority. |

## What can run in parallel

After M1, adapter work and fixture creation can run alongside the isolated V3 benchmark. Once the interfaces stabilise in M2, build verification and publication against synthetic results while testing national joins. Keep the scoring and spatial changes out of the performance-control branch. National files are optional for engineering development, essential for claiming national results.

## Completion levels

- **Engineering complete** means M0–M7 and documentation pass against controlled fixtures and the available reference subset. List missing comparative evidence explicitly.
- **National candidate** means M8 has real evidence, compatible sources, traceable decisions and the declared accuracy mode. Never label a regional build national.
- **Operationally ready** means a reviewer has reproduced the release and witnessed the M9 recovery checks. Publication is a separate recorded action.

If the old national database is lost, preserve the manifests, run paired experiments on the same newly frozen inputs and label the comparison a reconstruction. Do not spend days trying to reproduce a missing database before writing a fixture.
