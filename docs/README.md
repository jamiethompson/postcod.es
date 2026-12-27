# Developer documentation

**[New to postcod.es? Start with the developer wiki](https://github.com/jamiethompson/postcod.es/wiki)**

Follow one postcode through the build, then use the reference below for the
exact rules and tests that apply to this checkout.

## V4 reading order

1. Read [Understanding V4](v4-guide.md) offline to see how we count properties,
   choose street names and recover a failed build.
2. Use the [V4 code map](agent/codebase-map.md#v4) to find the rule, the code
   that applies it and a test you can run.
3. Check the [V4 overview](spec/pipeline_v4/README.md) for current coverage,
   detailed contracts, acceptance evidence and remaining limits.

For the review process, see [working at national scale](agent/scale.md) and
[the GitHub contributor directory](agent/github.md). The
[agent instructions](agent/start-here.md) cover setup and handoffs.

## V3 reference

V3 never ran in production. We keep this implementation for comparison with V4.

1. [Architecture](architecture/README.md) and [V3 code map](agent/codebase-map.md#v3)
2. [V3 runbook](agent/runbook.md)
3. [Pipeline specification](spec/pipeline_v3/spec.md)
4. [Data model](spec/pipeline_v3/data_model.md)
5. [Canonicalisation rules](spec/pipeline_v3/canonicalisation.md)

## Other references

- [Source acquisition and licensing](spec/data_sources.md)
- Historical phase notes in `docs/spec/phase_1/` and `docs/spec/phase_2-open-names/`

## Rule
When behavior changes, update both code and the relevant doc in this tree in the same PR.
Never use absolute local filesystem paths in docs.
