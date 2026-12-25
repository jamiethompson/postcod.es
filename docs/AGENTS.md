# docs/AGENTS.md

## Scope
Documentation standards and navigation for everything under `docs/`.

## Critical Rule
Any code behavior change must update relevant docs in the same change set. Documentation is not optional follow-up work.

## Path Rule
Never use absolute local filesystem paths in docs. Use repository-relative paths only.

## Navigation
- Docs index: `docs/README.md`
- Architecture map: `docs/architecture/README.md`
- V3 spec authority: `docs/spec/pipeline_v3/`
- Source acquisition details: `docs/spec/data_sources.md`

## Update Expectations
When editing docs:
- keep links valid and cross-linked
- update related index pages if new docs are added
- keep wording deterministic and implementation-aligned

## Human-readable V4 guide

Alex, the lead developer, personally owns `docs/v4-guide.md`. Its audience is a
technical reader with mid-level development skills, without assumed specialist
knowledge of address datasets or data pipelines. Explain unfamiliar concepts in
plain English and use concrete examples where they make a rule easier to assess.

Implementation PRs should identify changes affecting the guide's explanation,
examples, operating model or limitations. Alex writes or reviews those updates
before integration. Keep exact contracts and test receipts in their existing
technical documents; the guide explains the current system and must distinguish
implemented behavior from work still in progress. Do not turn it into a commit
diary or silently edit the preserved handover to match new behavior.
