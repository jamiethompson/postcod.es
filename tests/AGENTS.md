# tests/AGENTS.md

## Scope
Test strategy and expectations for this repository.

## Critical Rule
Any behavior change in pipeline logic must include matching test updates and documentation updates in the same workstream.

## Expectations
- Apply root `AGENTS.md` section 10 to V4 busy-path tests and reviewer briefs.
- Where growth is unclear, compare operation/database-call counts at two sizes; vary files and rows independently when relevant, including skewed groups.
- Compare output and complete provenance on the same source identities before/after an optimization. Keep permission, integrity, missing/extra-row and recovery checks intact.
- Small-fixture correctness and a complete file roster do not establish national throughput or bounded memory; state the limits of every result.
- deterministic outputs for identical inputs
- schema validation tests for mapped required fields
- provenance/immutability contract tests
- probability normalization correctness tests
- fixture-based tests only (no live network dependencies)

## Navigation
- test root: `tests/`
- core docs for expected behavior: `docs/spec/pipeline_v3/`
- architecture references: `docs/architecture/`
