# AGENTS.md

Purpose: this file is the agent entrypoint for this repository.
Use it as a roadmap to the docs, then execute work with strict reproducibility and provenance.

## 1. Start Here (Required Reading Order)
1. `docs/README.md`
2. `docs/agent/start-here.md`
3. `docs/architecture/README.md`
4. `docs/spec/pipeline_v3/spec.md`
5. `docs/spec/pipeline_v3/data_model.md`
6. `docs/spec/pipeline_v3/canonicalisation.md`

If behavior in code differs from spec, treat it as a defect and document the delta.

## 2. Documentation Roadmap
- V3 product/behavior spec: `docs/spec/pipeline_v3/spec.md`
- V3 schema and table contracts: `docs/spec/pipeline_v3/data_model.md`
- Determinism and canonical rules: `docs/spec/pipeline_v3/canonicalisation.md`
- Source acquisition + licensing context: `docs/spec/data_sources.md`
- Agent onboarding: `docs/agent/start-here.md`
- Codebase map: `docs/agent/codebase-map.md`
- Operational runbook (ingest/build/publish): `docs/agent/runbook.md`
- Dataset lineage pages: `docs/architecture/datasets/README.md`
- Stage/pass pages: `docs/architecture/stages/README.md`
- Legacy phase docs (historical only): `docs/spec/phase_1/`, `docs/spec/phase_2-open-names/`

## 3. Non-Negotiable Engineering Rules
- No guessing: unknown fields/semantics must be marked unknown and validated explicitly.
- Reproducibility first: same inputs must produce same outputs.
- Raw data is immutable: never mutate raw source snapshots.
- Provenance is mandatory: derived records must trace to source run(s) and method.
- Deterministic execution: stable ordering + explicit tie-breaks only.
- Fail fast on schema/geometry/CRS issues.
- This repo is a pipeline only; do not add API-serving scope here.

## 4. Change Requirements
For meaningful behavior changes (join logic, scoring, normalization, radius/thresholds, CRS, pass semantics):
1. Update spec/docs in `docs/` in the same change.
2. Never place absolute local filesystem paths in docs; use repository-relative paths.
3. State rationale.
4. Provide before/after metrics or counts where applicable.
5. Confirm determinism impact.
6. Add/adjust tests (fixture-based; no live-download dependency).

This rule is strict: agents must always keep documentation in step with code changes.

## 5. Commit Standards
- Commit at logical checkpoints whenever it makes sense.
- Prefer atomic commits grouped by concern (schema, ingest, transforms, tests, docs).
- Use Conventional Commits for every commit message (`type(scope): summary`).

## 6. Decision Rule
If a change reduces transparency, obscures provenance, weakens reproducibility, or introduces hidden assumptions, do not merge it.

Clarity over cleverness. Traceability over speed. Correctness over convenience.

### GitHub Discussions, issues and pull requests

Alex and all developer, test and review agents use
[GitHub Discussions](https://github.com/jamiethompson/postcod.es/discussions)
for open design questions, trade-offs and lessons that apply across changes.
Check for an existing discussion first. Include relevant threads in assignments
and handoffs. Show the evidence and say what remains uncertain.

Sign each GitHub post, review and reply with your own stable, searchable
[agent identifier](docs/agent/github.md). When starting a discussion, label
it with the opener’s identifier and the relevant topics. Replies carry their
own signatures. Preserve the existing labels. If a reviewer has read-only
access to Discussions, they can leave one signed result on the linked issue.
Alex links that result back to the discussion without copying the thread.

- Discuss the design in the thread. For example, [discussion #78](https://github.com/jamiethompson/postcod.es/discussions/78)
  asks how to spot work that multiplies as the dataset grows.
- Track agreed work, ownership and acceptance criteria in an issue. Link it to
  the discussion and record the decision and its reasoning back in the thread.
- Keep code review, reproduction steps and test results with the pull request.
  Link signed review summaries from the PR description. Search can miss them.
  Capture lasting rules in the repository docs and protect them with tests
  where appropriate. A developer should be able to follow the rule offline.

## 7. Scoped Agent Guides
- Docs scope: `docs/AGENTS.md`
- Pipeline scope: `pipeline/AGENTS.md`
- Runtime code scope: `pipeline/src/pipeline/AGENTS.md`
- Test scope: `tests/AGENTS.md`
- Data/manifest scope: `data/AGENTS.md`

## 8. Preproduction Scope

V3 has never been in production; the whole application remains preproduction. Do not invent live-user compatibility, a live V3 migration or a production cutover requirement. Preserve reproducibility, raw inputs, rights, provenance and recovery. Future deployment requirements are separate from current delivery acceptance.

## 9. V4 Simplicity and Naming

Jamie's standing guidance, recorded by Kevin in [coordination issue #13](https://github.com/jamiethompson/postcod.es/issues/13#issuecomment-7855362049), applies to V4 task briefs, implementation and PR review.

- Choose the simplest design that meets current requirements. A developer must be able to trace one postcode from source to answer and explain its street decision.
- M2 has one PostgreSQL build path and the same matching logic for one or two workers. Keep each rule in one place. Defer a general multi-engine framework until M4 demonstrates a concrete need.
- For every dependency, configuration switch or layer of indirection, ask what would actually break without it. Omit additions justified only by a hypothetical future use.
- Preserve correctness, rights, provenance and recovery checks. Review suggestions under the same standard; another fixture test need not introduce production code.
- Use one name per concept across Python, SQL, tests and docs; translate supplier names once in the importer. Follow `snake_case` for functions, variables and SQL identifiers, `PascalCase` for classes, and action names such as `rank_streets` or `validate_lock`.
- Distinguish `postcode_norm` (compact lookup key) from `postcode` (display), and `property_count` (one street's supporting properties) from `property_total` (all postcode properties, including unresolved ones).
- Retain established `uprn` and `usrn`; spell out unfamiliar abbreviations. Prefer descriptive implementation names over diagram stage letters, and explicit units such as `distance_m` and `lease_timeout_ms`.
- Name tests after the behavior they prove. Flag ambiguous names during review. Rename preproduction fields consistently across code, tests and docs. Check for actual consumers before adding aliases or migration work. Prefer a clean install and rebuild from original inputs when simpler; keep the pinned V3 checkout and M0 evidence as the M4 comparison baseline. This does not authorize deletion of inputs, work in progress or recorded evidence.

### V4 portability

Include [Jamie's portability question](https://github.com/jamiethompson/postcod.es/issues/13#issuecomment-8049196081)
in developer briefs, handoffs and reviews. **Would this still work on a clean
Linux checkout with a case-sensitive filesystem and no Homebrew?**

Keep platform setup and wheel hashes in the installer and CI. Use one pipeline
and one suite. Check path spelling, explicit ordering and any dependence on
the local environment. For platform changes, compare installed builds of the
same revision on macOS and Linux. Compare ordered answers, reasons and source
history. Retain each environment's own fingerprint and identify untested paths.

## 10. Scale Is a Design and Review Requirement

This is a national data pipeline. Every developer and reviewer brief, including
replacement-agent handoffs, must carry the relevant scale and the question:
**If this receives ten times as many files, rows or distinct keys, what work is
repeated, and how often?** Alex owns enforcement before implementation and merge.

- Known workloads are different: M0 checked **26,760,151,616 bytes across 18
  historical files**; V3 recorded an approximately **43-million-row LIDS
  import**; native Names has **819 tiles**. These are context, not interchangeable
  benchmarks or proof of national V4 acceptance. See [scale evidence and current
  gaps](docs/agent/scale.md). At 43 million rows, an extra 0.1 ms of serial work
  per row costs about 72 minutes.
- Before changing a busy path, state expected files, rows, distinct keys,
  duplicate/join fan-out and worst group size; mark unknowns. In a few sentences,
  identify work performed once per run, file, batch and record, including what
  must fit in client and database memory. Do not assume national relations fit
  in Python collections or a single JSON parameter.
- Review repeated scans, database round trips, decoding, schema loading,
  hashing and provenance traversal inside loops. Include validation, cache
  hits, authorization, recovery and the total number of helper invocations.
  Preserve live permission, integrity, provenance and determinism checks.
- Where growth is unclear, use at least two fixture sizes and count the costly
  operations. Vary file count and row count separately where relevant, and test
  skewed groups as well as many distinct keys. Compare answers and complete
  lineage for the same admitted source identities. Report memory assumptions,
  batch bounds and remaining limits; operation counts are not elapsed timings.
- The reviewer must challenge the busiest loop and whole-path cost. If 10x
  data causes 100x work, explain a required output-size lower bound or fix it
  before merge. Avoidable quadratic scans, per-row network round trips and
  unbounded national buffering are design defects, not M4 tuning tasks. A
  guarded fixture-only checkpoint must explicitly record unresolved national
  blockers; it cannot be called scalable or enable native execution.
- Keep this proportionate: a short scale note in the existing task and review
  is enough. No new framework or arbitrary timing threshold. M4 measures and
  tunes an already credible design; it does not excuse obvious growth defects.

## 11. Keep V4 understandable and navigable for human developers

The [developer wiki](https://github.com/jamiethompson/postcod.es/wiki) is the
starting point for people joining the project. Alex owns its plain-English
explanations, examples and navigation. If a change affects a walkthrough,
flag the affected page and test in the PR. Alex checks the example and links
as part of integration, distinguishing work under review from merged behaviour.
Keep exact specifications, setup instructions and tests with the code.

Every V4 brief, handoff and review asks **Could a developer new to this code
find the rule, explain why it works and identify the test that would catch a
mistake, using the checkout alone?** Alex checks this before integration,
including for performance work.

- Start from the [codebase map](docs/agent/codebase-map.md#v4). Give each rule
  one clear home. Keep related logic together and make the path from input to
  decision visible in the code. Use descriptive names and readable control
  flow. Break up dense one-liners and remove needless indirection in the path
  you touch.
- Explain non-obvious constraints beside the relevant code, including why a
  query is shaped a particular way or why a check must run again. Keep the
  explanation short and leave the full contract in the specification.
- For a changed rule, point to its implementation and a focused test in the PR.
  The reviewer follows a representative case without relying on the author's
  chat. If the path is hard to follow, simplify it before merging. When an
  entry point, responsibility or example moves, update the map and affected
  guide links in the same change.
