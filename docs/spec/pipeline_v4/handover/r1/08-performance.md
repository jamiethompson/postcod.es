# 08 · Make long builds exceptional

[Start](README.md) · [Baseline](01-v3-baseline.md) · [Graph](02-architecture.md) · [Verification](09-verification.md) · [Record results](14-evidence.md)

**Question to answer.** How long does it take a developer to change the street ranking, verify it against the same national evidence and inspect the result? Report that separately from downloading source files, first import, national refresh, publishing and interactive lookups.

## Evidence from February

[PR 4](https://github.com/jamiethompson/postcod.es/pull/4) describes a long-running 43-million-row linked-identifier import. [The merged work](https://github.com/jamiethompson/postcod.es/commit/e479dba12c3d033948b5401877ef0a5b10b4017a) identifies pass 0b staging, pass 4 property joins and spills to disk. No dependable national elapsed time was recovered. Existing work already includes streaming, batches, indexes, analysed relations, unlogged tables, set-based transformations and increased memory for individual passes. Measure what remains.

The [frozen inventory](13-inventory.md) totals 26.76 GB. NSUL and LIDS contribute 18.11 GB, roughly 68% of source bytes. This says nothing about the proportion of elapsed time. The following are investigation priorities.

| Order | Observed behaviour on the pinned revision | Change and proof |
|---|---|---|
| 1 | [Stage cleanup](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L960-L978) discards staging on a fresh build. [Pass 4](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L3042-L3129) recomputes the property join. | Cache typed source partitions and U separately, checkpoint each. Assert zero national source parses and zero U joins after a ranking-only change. |
| 2 | [Raw ingestion](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/ingest/workflows.py#L167-L245) batches JSONB payloads with `executemany`. Identical raw ingests already have a no-op path. | Preserve original files, file digests and row keys. Stream required columns in validated chunks using [PostgreSQL COPY](https://www.postgresql.org/docs/current/populate.html). Quarantine invalid rows explicitly. Test throughput from file to indexed, analysed table. |
| 3 | [Open UPRN](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L1797-L1869) takes 2.26 GB, sorts and deduplicates. No subsequent matching stage reads `stage.uprn_point`. | Make this source optional in V4 only. Compare all result fields and inspect remaining property-ID lineage. Retain the archived original for replay when permitted. |
| 4 | [Validation](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L649-L742) scans for required keys and repeatedly constructs alias lists. | Compile per-schema field candidates once. For uniform CSV validate the header and row widths. For mixed shapes accumulate observed keys during streaming and preserve row-level checks. Never reject a valid source on the first sparse record. |
| 5 | [LIDS staging](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L1890-L2003) re-infers roles from text after the file identity is lost. | Route by validated input role. Use typed IDs and narrow distinct pairs. Inspect sort and hash spills. Verify orientation and duplicate treatment on each file. |
| 6 | [Pass 5](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L3131-L3269) already uses `ST_DWithin` and excludes high-confidence rows. It can include terminated codes and Irish Grid points. | Benchmark an indexed shortlist on comparable inputs. Precompute name quality per distinct label. Separately measure the effect of [r1 eligibility](06-matching.md). Count input points, segment hits, exclusions, distance work and output. |
| 7 | [Pass 8](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L4030-L4196) clears `multi_street` on every row then rewrites matched rows. | Derive the flag while building the projection. Build release indexes after bulk loading. Verify search plans, read-only access and both JSON and relational counts. |

### A measured small improvement

In an isolated Python experiment on the pinned workflow, calculating each alias list once per field map gave these medians. Inputs were 100,000 synthetic rows per source, five alternating timed runs per variant. Reads and writes were replaced with in-memory iterators and batch collectors. Ordered output tuples matched. No database, disk import or network time is included.

| Python stage | V3 | Alias cache | Ratio |
|---|---:|---:|---:|
| OS Open Names | 3.835 s | 1.353 s | 2.83× |
| ONSPD | 1.245 s | 0.605 s | 2.06× |

To reproduce the comparison, call `_populate_stage_open_names` with 60,000 postcode, 30,000 road and 10,000 village records and vary `NAME1` casing on every eleventh row. For `_populate_stage_onspd` use valid GB coordinates and a termination on every third row. Prebuild input dictionaries before timing. Substitute the validated iterators, final duplicate-count query and `_schema_insert_rows`, retaining real mapping and canonicalisation. Compare complete tuples outside the timed section. Change only `_field_name_candidates`, with a fresh per-schema cache keyed by logical field. Verify mixed aliases and reloading a different mapping. Do not extrapolate this ratio to a national build.

## Two-engine experiment

Use one permitted input lock, machine, filesystem and semantic contract. Begin with a fixture, then a geographically complete slice, then national runs. Freeze a comparison mode with identical source exclusions, joins, ordering, scoring and eligible population. A coverage or rule change belongs in a separate run.

| Arm | Implementation |
|---|---|
| V3 control | [Reference procedure](01-v3-baseline.md), with any minimal repairs recorded. Establish a reproducible baseline or document why it is unavailable. |
| A · Typed PostgreSQL | One bulk load per partition, schema checks, deduplicated links, narrow set-based joins, materialised support, indexes on actual access paths and `ANALYZE`. Logged authoritative state. Only disposable, recoverable scratch may be unlogged. |
| B · DuckDB and Parquet | Stream the same selected fields into immutable [Parquet files](https://duckdb.org/docs/stable/data/parquet/overview). Specify column types and encodings, include row locations, push projections and filters down, aggregate U and N locally. Include all export, index, verification and transfer costs back into PostgreSQL. Same PostGIS step and read model as A. |

Measure the common I/U/N subset independently of the complete engine path. Limit DuckDB threads and memory, specify an isolated temporary directory and enforce free space limits. Pin the package version and any extensions. Verify an offline replay. Start with one heavy job, then compare two concurrent independent partitions under a fixed total budget. A PostgreSQL `work_mem` setting may be used multiple times in one query across workers. Do not set a large global value based on one test.

**Proposed decision rule.** Prefer A if equivalent. Adopt B for the demonstrated stages if its median national cold time or peak disk improves by at least 20%, the other measure and routine refresh regress by no more than 10%, all semantic and provenance checks pass, and installation and recovery are repeatable on the target Mac. If B wins only a synthetic test, keep A as the default. Record an exception with measured costs before choosing differently.

## Measurement protocol

1. Record actual Mac model, CPU, RAM, free space, SSD location, power mode, operating system, database and extension versions, config, installed package lock, data digests, concurrent jobs and thermal or swap pressure. Estimate peak working space from a scaled pilot including archives, temporary files, indexes, WAL, exports, working and rollback releases. Stop before the configured reserve is breached.
2. Use a monotonic process timer around each reader, stage, commit and verification. Record wall timestamps with [clock_timestamp()](https://www.postgresql.org/docs/current/functions-datetime.html). V3's `now()` checkpoint is a transaction-start value. Subtracting adjacent checkpoints can attribute work to the wrong stage.
3. Capture input/output rows and bytes, rejects, distinct keys, CPU, process and database memory separately, peak disk, temp bytes, WAL, cache hits and misses. Save `EXPLAIN (ANALYZE, BUFFERS, WAL, SETTINGS, FORMAT JSON)` for representative queries only in a disposable copy. It executes the statement. Inspect estimated versus actual cardinality, repeated loops, external sorts, hash batches and index use. Profile separately from the timed run.
4. Run one untimed warm-up for steady-state tests. Alternate A/B order. Run at least three complete trials per reported scenario, five for shorter ones. Report median and range, all failures and any cold-cache caveats. A fresh work directory is application-cold even if the OS still caches the source. Do not flush shared OS caches.
5. Verify the same keys and outputs after each run. Compare a cached refresh with a clean build of that exact target. Record raw measurements using [14](14-evidence.md).

| Scenario | Exact endpoint | Aspirational target from planning |
|---|---|---:|
| First national build | Local downloaded files to verified, indexed candidate including conversion | Under 30 minutes |
| Routine update | One new compatible input partition, including dependency refresh and checks | Under 5 minutes |
| Ranking only | Reuse E/S, rank and verify the new ranked artefact. Report full projection/verification time separately. | Under 60 seconds |
| Regional loop | Prepared, complete LN slice to verified regional artefact | Under 15 seconds |
| No change | Trusted catalogue and lock to no-work plan, excluding full byte audit | Under 2 seconds |

The targets are unvalidated. Also record time from process start to a publishable candidate for **each** scenario so an apparent gain cannot hide work moved elsewhere. No timing target overrides correctness, licensing or durability.
