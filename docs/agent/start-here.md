# Agent Start Here

## Objective
Produce deterministic, replayable postcode/street outputs from open-source ingests with strict provenance.

The application is entirely preproduction. V3 has never served production users. V4 work does not require a live V3 migration or live-user compatibility rollout; use the [V4 delivery boundary](../spec/pipeline_v4/README.md) for current scope.

Check the [GitHub collaboration guidance](../../AGENTS.md#github-discussions-issues-and-pull-requests)
and follow the discussion, issue and review links in your assignment.

Before any V4 developer or review assignment, read [Working at national scale](scale.md)
and root `AGENTS.md` section 10. Include the actual workload, repeated work and
memory assumptions in the brief, including when replacing another agent.

For V4, use the [codebase map](codebase-map.md#v4) to find the rule and test
you are changing. Apply the [developer readability check](../../AGENTS.md#11-keep-v4-understandable-and-navigable-for-human-developers)
in the brief and review.

## V3 workflow
1. Read V3 spec docs:
   - `docs/architecture/README.md`
   - `docs/architecture/relationships-overview.md`
   - `docs/architecture/datasets/README.md`
   - `docs/architecture/stages/README.md`
   - `docs/spec/pipeline_v3/spec.md`
   - `docs/spec/pipeline_v3/data_model.md`
   - `docs/spec/pipeline_v3/canonicalisation.md`
2. Validate local runtime assumptions:
   - DB migrations applied
   - Manifest source names and schema mappings align with actual raw payload fields
3. Run in this sequence:
   - `pipeline db migrate`
   - `pipeline ingest source --manifest <source_manifest.json>` (repeat by source)
   - `pipeline bundle create --manifest <bundle_manifest.json>`
   - `pipeline build run --bundle-id <bundle_id> [--rebuild|--resume]`
   - `pipeline build verify --build-run-id <build_run_id>`
   - `pipeline build publish --build-run-id <build_run_id> --actor <name>`

## V3 contracts
- Raw layer is immutable.
- `derived.postcode_street_candidates` is append-only evidence.
- Pass 3 promotion is insert-only with lineage links.
- Probability normalization is exact by formula and stored with deterministic residual correction.

## When Unsure
- Prefer explicit failure over implicit behavior.
- Capture unknowns in docs + validation.
- Keep all time and ordering deterministic.
- Keep documentation in step with any behavior change in the same workstream.
