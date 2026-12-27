# Developer documentation

**[New to postcod.es? Start with the developer wiki](https://github.com/jamiethompson/postcod.es/wiki)**

Follow one postcode through the build, then use the reference below for the
exact rules and tests that apply to this checkout.

## Repository reference

Start with [Understanding V4](v4-guide.md) for the plain-English explanation of
the pipeline, street decisions, counts and recovery. Alex maintains that guide
for technical readers without specialist data-pipeline knowledge.

The detailed docs below support agent onboarding and precise implementation.

## Read Order
1. `docs/agent/start-here.md`
2. `docs/architecture/README.md`
3. [Codebase map for V4 and V3](agent/codebase-map.md)
4. `docs/agent/runbook.md`
5. `docs/spec/pipeline_v3/spec.md`
6. `docs/spec/pipeline_v3/data_model.md`
7. `docs/spec/pipeline_v3/canonicalisation.md`

## Sections
- National workload and required scale review: [Working at national scale](agent/scale.md)
- V4 contracts, baseline evidence and isolated M1 infrastructure: [V4](spec/pipeline_v4/README.md)
- Agent docs: `docs/agent/`
- Architecture deep-dive: `docs/architecture/`
- V3 authoritative spec: `docs/spec/pipeline_v3/`
- Source acquisition and licensing context: `docs/spec/data_sources.md`
- Legacy phase docs (historical reference):
  - `docs/spec/phase_1/`
  - `docs/spec/phase_2-open-names/`

## Rule
When behavior changes, update both code and the relevant doc in this tree in the same PR.
Never use absolute local filesystem paths in docs.
