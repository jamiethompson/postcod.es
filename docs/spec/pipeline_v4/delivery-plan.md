# V4 GitHub delivery plan

The [coordination issue](https://github.com/jamiethompson/postcod.es/issues/13) is the execution ledger. This document records the initial decomposition of [handover revision 1](handover/r1/00-delivery.md) and the [review findings](review.md). C0, M0, M1 and the [M2 golden slice](m2/README.md) are delivered. The [M1 implementation boundary](m1/README.md) describes the underlying foundation; GitHub issues retain current execution status and exact validation revisions. The remaining rows are milestone targets, not claims of completed functionality.

## Backlog

| Stage | Delivery issue | Owner | Review | Dependencies / completion gate |
|---|---|---|---|---|
| C0 | [Resolve shared contracts](https://github.com/jamiethompson/postcod.es/issues/14) | Morgan | Quinn, Pip | Before shared M1 contracts freeze; independent of M0 execution |
| M0 | [Preserve and reproduce V3](https://github.com/jamiethompson/postcod.es/issues/15) | Ada | Quinn | First execution milestone; preserve local work and baseline failures |
| M1a | [Policy, identity and cache planning](https://github.com/jamiethompson/postcod.es/issues/16) | Ada | Morgan, Quinn | C0 and M0 |
| M1b | [Registry, migrations and CLI](https://github.com/jamiethompson/postcod.es/issues/17) | Grace | Quinn, Morgan | C0 and M0; final wiring to M1a interfaces |
| M2 | [PostgreSQL golden vertical slice](https://github.com/jamiethompson/postcod.es/issues/18) | Alex / Ada / Grace | Quinn, Morgan | M1a and M1b |
| M3 | [Native adapters and territories](https://github.com/jamiethompson/postcod.es/issues/19) | Alex / Grace / Ada | Quinn, Pip, Morgan | M2; source-specific audit #36; installed CLI CI #37 |
| M4 | [Parity and engine experiment](https://github.com/jamiethompson/postcod.es/issues/20) | Ada | Morgan, Quinn | M0, M2, relevant M3 adapters |
| M5 | [Matching and private spatial QA](https://github.com/jamiethompson/postcod.es/issues/21) | Grace | Quinn, Morgan | C0, M2–M4; keep rule changes separate from control |
| M6 | [Verification and eligibility](https://github.com/jamiethompson/postcod.es/issues/22) | Quinn | Morgan | Start against M2; final evidence after M3/M5 integration |
| M7 | [Publication and recovery in the lab](https://github.com/jamiethompson/postcod.es/issues/23) | Ada | Morgan, Quinn | Start fixtures after M2; completion requires M6 |
| M8 | [Unpublished national candidate](https://github.com/jamiethompson/postcod.es/issues/24) | Lead / Ada | Quinn, Morgan | M3–M7, complete compatible inputs and reviewed grants |
| M9 | [Consumer and recovery handover](https://github.com/jamiethompson/postcod.es/issues/25) | Pip | Morgan / independent operator | Engineering handover after M7; national handover requires M8 |

Each issue contains its own scope and acceptance checklist. These are milestone delivery issues, not a requirement to bundle an entire milestone into one PR. Split into bounded child issues/PRs when interfaces and file ownership are concrete, retaining the milestone's acceptance gate. Missing national inputs, rights or independent truth do not block unrelated synthetic-fixture engineering work.

## Allocation and feedback

The lead schedules at most three active sub-agents. C0 and M0 can be investigated independently. After contracts freeze, Ada and Grace can own disjoint infrastructure work while Quinn builds independent acceptance tests. Morgan takes a review slot for critical contracts and changes; Pip supports documentation and source-evidence inventory. Record actual owner, reviewer, model/effort, base/specification revision, branch and file scope in each assignment.

Future implementation defaults are Sol 6.1/high for Ada, Grace and Quinn; Astra 6/xhigh for Morgan; Luna 6/high for Pip. Check runtime availability when assigning work. The lead retains final coordination and integration responsibility.

Use `develop/v4-<issue-number>-<slug>` branches and isolated worktrees for concurrent writers. Isolate disposable test databases too: shared staging or migration state can invalidate parallel evidence. One developer owns each file/interface during an assignment. Integrate overlapping work sequentially.

Draft PRs link their issue and explain behavior, rationale, edge cases, synchronized documentation and exact test evidence. Findings identify agent role, severity, location, expected/observed result and reproduction. Developers address findings; reviewers verify fixes; the lead checks the integrated result. Record changed requirements in issue history and versioned specifications, then repeat affected validation.

Agents use the same connected GitHub account. Names in issue/PR text represent logical roles. Agent review comments provide independently generated findings but do not satisfy a required approval from a different GitHub user. Respect repository merge rules.

## Evidence and completion

Track `Ready → In progress → Tests/review → Integration checks → Done`, with explicit blocked/rework states. Close an issue only when its acceptance criteria and integrated checks pass. Bind evidence to the tested commit and input identity. Do not convert an unrun test, a historical claim, a file-count check or a source-text assertion into a database correctness result.

Use the [evidence ledger](handover/r1/14-evidence.md) during implementation. Record fixture, database and national evidence separately; include before/after counts and timings where applicable, deterministic output hashes, lineage, remaining unknowns and the first unfinished step. Independent accuracy evidence is required before prefill eligibility. Preserve raw data and provenance, and keep operational/service work within the repository's pipeline boundary.

This planning change does not authorize purchases, vendor messages, production migration or live activation. The eventual default delivery remains a verified candidate and isolated recovery evidence, with the achieved completion level stated explicitly.
