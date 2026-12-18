# M0 · Preserved V3 baseline

Issue: [M0 #15](https://github.com/jamiethompson/postcod.es/issues/15). Date: 18 December 2026. Owner: Ada; independent review tracked by the lead.

M0 supplies a repeatable, unpublished **synthetic V3 baseline**. It does not repair the production V3 runtime or migration history. The original [handover revision 1](../handover/r1/README.md) remains unchanged. The next implementation step is M1, subject to the shared C0 contract gate; a separate V3 repair would need its own migration-state design and review.

## Identity and preservation

The runtime reference is `42a12f7adfa1141664b3cd34dc2ec313d816ae8e`; the implementation worktree started at `cbe6b6095b7821b44f2573bd124fd55c3516cba1` on `develop/v4-15-baseline`. The lead rechecked remote `main` at the pinned reference and PR #2 open/unmerged; neither is adopted implicitly. There is no runtime drift between these revisions: the intervening change preserves and reviews the handover. The lab always clones the local repository and checks out the full reference hash before applying diagnostic changes. [Environment evidence](evidence/environment.json) records the execution-start snapshot of harness file digests; [artifact manifest](evidence/artifact-manifest.json) binds the exported receipts and export-time source snapshot to their bytes. The database run executes `run.py` and `cli_probe.py`; the independently run alias benchmark and exporter are also inventoried, and their metadata may differ between these two snapshots. The lead binds this working-tree evidence to the delivery commit.

The user's pre-existing workflow diff remains outside this branch. Its preserved private copy has SHA-256 `25dbd6b0ff5d846a48212c2644e45d315b0cbb59cd7ce4af736ba95184241b88`. The fully repaired disposable workflow has SHA-256 `a9ce1a2c317bbe6bd9bd9bd7273e38e6f972efcfd52cfc182b1bfed7f0fa01ff`, equal to the user's untouched workflow bytes. [Incremental diagnostic diffs](evidence/repair-3.patch) reproduce its nine SQL expression changes (two geometry tests, six aggregate expressions and one JSONB argument). The preserved Git diff has different header/context bytes from the generated lab diff, so their patch hashes are intentionally distinct. No original source data, original handover document, tracked V3 SQL file or production runtime file changed.

## Executable findings

The original **59 root unittest checks** and **7 identifier tests** passed separately before additions. Final checks pass **74 root unittest tests** (59 existing, ten harness and five alias checks) and **7 identifier tests**, with [validation receipts](evidence/validation.json). They did not establish SQL executability. The [real CLI transcript](evidence/commands.jsonl), [migration states](evidence/migration-cases.json), [repair cases](evidence/repair-cases.json) and [full smoke receipt](evidence/jsonb-receipt.json) establish the following in disposable PostgreSQL:

| Case | Observed result |
|---|---|
| Pristine `pipeline db migrate` on an empty database | Exit 1: duplicate `schema_migration_pkey`, version `0019`. Both migration bodies have already committed; the ledger has one `0019`. |
| Retry after that failure | Exit 0, zero migrations, both schema changes present. This is partial execution, not atomic failure recovery. |
| Expansion-only history followed by pristine migration discovery | Exit 0, zero migrations; `street_type` absent and staged names remain non-nullable. |
| USRN-only history followed by pristine migration discovery | Exit 0, zero migrations; expansion geometry, family view and geometry index absent. |
| Fresh renamed temporary copy | 19 migrations, then zero on repeat; SQL hashes unchanged. Only the disposable USRN filename becomes `0020`. |
| Pristine smoke after temporary migration preparation | Pass `0b_stage_normalisation`: `could not determine data type of parameter $10`. |
| Geometry casts only | Pass `5_gb_spatial_fallback`: syntax error at `FILTER`. |
| Geometry and aggregate syntax repairs | Pass `5_gb_spatial_fallback`: `could not determine data type of parameter $2`. |
| Geometry, aggregate and JSONB parameter repairs | Seven imports, nine input rows, ten checkpoints, three V3 hashes; verification succeeds. |

This records a historical defect rather than choosing a production migration repair. Never renumber the original migration files or manufacture ledger entries from these results. Existing installations require actual-schema inspection; the same ledger key can describe different schema states. The [temporary migration receipt](evidence/migration-copy.json) includes all 19 byte hashes, including the existing gap at `0016`.

The smoke produces **two final rows**, `Downing Street` (USRN 1000001, high, probability 0.7600) and `DOWNING STREET` (null USRN, medium, 0.2400), for the synthetic fixture record at `SW1A 1AA`; `multi_street` is true. This case split conflicts with the V3 canonical street-name intent and is preserved as a defect, not corrected in M0. The subdivision is null because the smoke supplies `subdivision_code` while V3 reads `ctry25cd`. The fixture is not postal truth, a coverage denominator or a geometry-quality test. Pass 5 inserts zero rows on this fixture, but PostgreSQL still parses and types its problematic statements. Publication count remains zero.

## Timing and equality

One instrumented warm-up is excluded from statistics, followed by **five fresh-database trials per arm**, alternating control/timed order. These are application-cold rebuilds with an uncontrolled OS cache, on one machine without an exclusive load reservation. [Raw CLI samples](evidence/cli-timings.json), [raw node samples](evidence/node-timings.json) and [median/range summaries](evidence/timing-summary.json) retain failures and measurements. UTC timestamps accompany monotonic nanosecond durations. No duration is inferred by subtracting V3 transaction-start checkpoints.

The opt-in probe wraps source ingests, each stage source adapter, every build pass, verification and commits inside the child process. CLI measurements include startup and commit. Node measurements are nested and must not be summed; commit samples are separate. Driver CPU excludes child CPU; probe CPU includes Python work in that child and excludes database-server CPU. Peak RAM, scratch space, thermal/swap state, power mode, WAL and spill remain unmeasured. These tiny timings provide a harness baseline, not a national speed claim or engine-selection result.

All ten measured trials match the fully repaired reference across final rows, every public API field, candidate evidence, promotion lineage, final-source contributions and final-candidate links. Equality keeps case, nulls, numeric strings, probabilities, source digests and nested array ordering. It excludes only execution identities: generated run/version/row IDs and timestamps; ingest UUIDs are represented by their source content digest. The unmodified V3 verification receipts are also retained, but their API hashes vary between fresh databases because they include generated dataset versions. Semantic digests are a separate, versioned-by-harness comparison, not V4 release identities.

The lead separately reproduced the handover's Python-only alias lookup experiment: [receipt](evidence/alias-benchmark.json), [script](../../../../scripts/v4_baseline/alias_benchmark.py). It checks exact mapped tuples for two 100,000-row synthetic populations over five paired trials. Mapping/input preparation is outside the timer. Local medians are approximately 2.83× faster for Open Names and 1.99× for ONSPD with precompiled alias candidates. Load was uncontrolled, including concurrent lab activity. This is not a SQL, adapter-validation or national benchmark, and it changes no production code.

## Inputs, limits and continuation

The [smoke inventory](evidence/smoke-inputs.json) verifies all seven file sizes and SHA-256 hashes, with nine CSV rows. The lead's separate read-only [national integrity receipt](evidence/national-integrity.json) verifies **18 existing members, 26,760,151,616 bytes**, matching all manifest sizes and full SHA-256 hashes with stable file metadata during reading. No national rows were parsed or processed. This upgrades the earlier review's sizes-only evidence without rewriting that historical review. File identity does not establish reuse rights, compatibility, source freshness, coverage or accuracy.

National processing, rights/attribution review, representative regional measurements, V4 parity, national performance, independent truth, operational recovery and live activation remain unrun. Prefill remains disabled. No shared PostgreSQL service, shared/production database, dataset download or publication was used.

Two exploratory full runs preceded the final evidence run; both stopped their owned servers successfully. A safety-hardening retry failed before DDL because passing an empty libpq service name requests a nonexistent service; its cleanup also exited zero. The corrected harness removes inherited `PG*` values around synchronous driver connections and restores them afterwards. The final run uses that corrected path. Setup also found that the default Python 3.15 venv bootstrap failed; the supported run uses Python 3.14 with a separate environment. The default PostgreSQL 14 tools did not match installed PostGIS, so the lab explicitly selected PostgreSQL 18.2/PostGIS 3.6.2.

See the [runbook](runbook.md) for reproduction and the [delivery ledger](../delivery-plan.md) for the next milestone. M0's evidence is engineering preservation and regression evidence; it does not make pristine V3 runnable without the recorded lab repairs.

## Review correction

Quinn identified a P2 evidence-export defect: applying path redaction to serialized JSON consumed a quote escape in the PostGIS version field and made 13 exported JSON receipts invalid. The exporter now parses JSON and JSONL first, recursively redacts decoded string values and keys, and serializes valid documents; plaintext uses a separate path. A quoted PostGIS round-trip regression covers nested paths, keys, quoted strings, numeric/null/boolean values and JSONL, while another test parses every committed machine-readable receipt. All allowlisted lab receipts were regenerated from the retained private originals and their decoded values checked against the intended redaction. The original execution-start fingerprints, national integrity receipt and independent alias receipt were preserved. The current artifact manifest records the corrected exporter hash at export time; it legitimately differs from the pre-run fingerprint. Database execution and its raw timings were not repeated or altered for this serialization repair.
