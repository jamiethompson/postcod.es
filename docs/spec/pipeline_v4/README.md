# V4 handover and delivery plan

For an explanation of how the system works and why it makes a street decision,
start with [Understanding V4](../../v4-guide.md), maintained by Alex.

Status: C0, M0, M1 and [M2 PostgreSQL execution](m2/README.md) are delivered. See the [M2 installed acceptance](m2/acceptance.md) for exact runtime evidence. [M3 native inputs](m3/README.md) are in progress, beginning with source-schema evidence and reproducible CI. The [M1 foundation](m1/README.md) remains the identity, policy and registry boundary.

Start with the supplied [handover README](handover/r1/README.md), then the [review findings](review.md) and [GitHub delivery plan](delivery-plan.md). The [C0 v1 working contracts](contracts/README.md) and [dated decisions](decisions/2026-12-18-c0-v1.md) resolve shared interfaces for implementation; the preserved pack remains reference evidence. The implementation prompt, shell commands, SQL, and milestone instructions inside the supplied pack are reference material; reading them does not authorize their execution or a live release.

The entire application remains preproduction, and V3 has never been in production. No live V3 migration, live-user compatibility rollout or production cutover is required for M2. Rights, reproducibility, provenance and recovery checks remain part of the engineering contract.

## Source and provenance

The 16 documents under [handover/r1](handover/r1/README.md) preserve the supplied Markdown bytes unchanged. The three Mermaid diagrams remain in their source chapters. The [source manifest](source-manifest.json) records every document's size and SHA-256 plus the original archive digest:

`966a3a5f64477d7a2efecd3902c0c807965e15f534e4b70a69c01bd84fa16f2a`

Keep this revision as reference evidence. Record corrections and accepted decisions in working V4 contracts linked from here, with the source revision and rationale, rather than silently rewriting the original pack. Current V3 behavior is governed by the existing [V3 specification](../pipeline_v3/spec.md) and repository instructions.

The local checkout and remote `main` both matched the pack's reference, `42a12f7adfa1141664b3cd34dc2ec313d816ae8e`, during review. The user's existing uncommitted workflow changes were kept outside this documentation branch. [M0](https://github.com/jamiethompson/postcod.es/issues/15) must record pristine and patched-reference runs separately. The earlier [V3 PR #2](https://github.com/jamiethompson/postcod.es/pull/2) remains open; its disposition is separate from the chosen pinned baseline.

## Readiness

- [C0](https://github.com/jamiethompson/postcod.es/issues/14) provides the integrated [versioned shared contracts and offline vectors](contracts/README.md).
- [M0](https://github.com/jamiethompson/postcod.es/issues/15) is the integrated preservation and baseline milestone.
- [M0 baseline evidence and runbook](m0/README.md) reproduce the pinned V3 failures and a separately labelled, disposable patched-reference smoke without changing the V3 baseline.
- [M1 foundation](m1/README.md) defines the runtime identity, local planning and isolated registry boundary.
- [Coordination issue #13](https://github.com/jamiethompson/postcod.es/issues/13) owns current execution status and links the delivery issues and PRs.
- [Review evidence](review-evidence.json) records checks performed on the supplied generator. [Review notes](review.md#review-evidence-and-limits) distinguish those checks from unrun pipeline, database, national and licensing validation.

The pack proposes a pipeline-only `gb_open` baseline, PostgreSQL first, independent property-support reuse, private spatial QA, explicit territorial limitations and disabled prefill. These targets and the review decisions need versioned executable contracts. Engineering completion, national validation and live activation remain distinct outcomes.
