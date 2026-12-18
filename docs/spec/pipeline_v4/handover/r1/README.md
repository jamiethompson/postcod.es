# postcod.es V4

**Engineering handover · 18 December 2026 · Revision 1**

Build an affordable postcode lookup that can suggest a credible street, explain why and leave the house number to the user. A checkout must still work when there is no street to suggest.

This is the implementation plan. The reviewed code is [V3 at 42a12f7](https://github.com/jamiethompson/postcod.es/tree/42a12f7adfa1141664b3cd34dc2ec313d816ae8e). The V4 modules, commands, tests, speed and coverage described here are deliverables. They have yet to be built or measured. All documents can be read offline. You need the repository to implement them and separately acquired data for a national run.

## Paste this into Codex

> Implement postcod.es V4 in the existing jamiethompson/postcod.es pipeline repository using this pack. Read README.md, then 00-delivery.md and the repository instructions. Check the current branch against the pinned reference. Preserve local work and keep V3 available for comparison. Begin with M0. Work through the milestones in order, using small reviewable changes, tests and linked documentation. Exercise the real CLI against disposable databases. Continue with synthetic fixtures wherever national inputs or permissions are missing. Record what was tested and what remains blocked. The default output is a verified, unpublished candidate with a rollback rehearsal. Do not buy data, contact vendors, push changes or switch a live release without authority. Return evidence against the completion checklist.

## First hour

1. Extract the entire folder beside the checkout. Work in the checkout. Review its applicable `AGENTS.md` files and the [delivery sequence](00-delivery.md). If the branch moved, write a drift note before using any historic patch.
2. Follow the [baseline](01-v3-baseline.md). Capture the checkout, migration state and test results. Do not run a historical migration on a valuable database.
3. Make the first test executable from [the synthetic acceptance pack](12-fixtures.md). It should fail for a missing V4 feature. Get a single postcode through to both projections, then prove repeatability and negative cases.
4. Keep [the evidence ledger](14-evidence.md) with the implementation. An unrun check is unrun. The handover is self-contained without the old ChatGPT thread or Jamie's laptop.

## Where to go

| Read | Use it to |
|---|---|
| [00 · Delivery](00-delivery.md) | Sequence changes, owners, reviews and exit tests |
| [01 · Reproduce V3](01-v3-baseline.md) | Pin the reference, check migrations, test and recover prior inputs |
| [02 · Architecture](02-architecture.md) | Implement the reusable build graph and invalidation rules |
| [03 · Rights](03-rights.md) | Decide which inputs may influence each build and produce acknowledgements |
| [04 · Source adapters](04-sources.md) | Obtain, inspect and validate each feed |
| [05 · Data model](05-model.md) | Implement manifests, keys, lineage, outputs and compatibility |
| [06 · Street matching](06-matching.md) | Resolve street names, aggregate properties, rank and abstain |
| [07 · Territories](07-territories.md) | Handle Northern Ireland, the Crown Dependencies and exceptions |
| [08 · Performance](08-performance.md) | Measure real bottlenecks and choose the processing engine |
| [09 · Verification](09-verification.md) | Test parity, measure coverage and accuracy, and block unsafe releases |
| [10 · Release](10-release.md) | Use the proposed CLI, rehearse publication, roll back and recover |
| [11 · Consumer contract](11-consumers.md) | Integrate the published data into an API or form safely |
| [12 · Fixtures](12-fixtures.md) | Turn concrete input rows and expected answers into executable tests |
| [13 · Historic inventory](13-inventory.md) | Recognise the exact source files and audit the historic denominator |
| [14 · Evidence ledger](14-evidence.md) | Hand the work to another developer or reviewer at any milestone |

## Reading routes

- **First implementation session** · [Delivery](00-delivery.md), [baseline](01-v3-baseline.md), [model](05-model.md), [fixture](12-fixtures.md).
- **Engineering review** · [Dependency graph](02-architecture.md), [matching](06-matching.md), [benchmarks](08-performance.md), [verification](09-verification.md).
- **Product and data review** · [Rights](03-rights.md), [sources](04-sources.md), [territories](07-territories.md), [consumer decisions](11-consumers.md).
- **Operations** · [Release runbook](10-release.md), [historic inputs](13-inventory.md), [evidence ledger](14-evidence.md).

## Vocabulary

| Term | Meaning in this project |
|---|---|
| UK, GB and BT | The UK includes Northern Ireland. GB here means England, Scotland and Wales. BT is the Northern Ireland postcode area. The Crown Dependencies are handled separately. |
| Unit, sector, district, area | For `LN1 1NL`, the full unit is `LN1 1NL`, sector `LN1 1`, district `LN1`, area `LN`. Only the full code identifies the lookup key. |
| ONSPD / NSUL | Office for National Statistics Postcode Directory / National Statistics UPRN Lookup. One gives directory status, the other links properties to postcodes. |
| UPRN / USRN | Unique Property Reference Number / Unique Street Reference Number. A property link can exist without a named postal street. |
| OS / LIDS | Ordnance Survey / OS Open Linked Identifiers. Numbered relationship files connect separate identifier systems. |
| TOID / GUID | Topographic Identifier / globally unique identifier. A whole road, a MasterMap segment and an Open Roads segment have different identities. |
| PAF / PPD | Royal Mail Postcode Address File / HM Land Registry Price Paid Data. Neither is a default commercial input. |
| OGL / ODbL | Open Government Licence / Open Database Licence. Different obligations apply to their reuse. |
| CRS / BNG | Coordinate reference system / British National Grid. A valid number in the wrong grid can put a point in the wrong country. |

## Decisions and boundaries

| Decision | Starting position |
|---|---|
| Delivery | Build alongside V3. Retain Python, PostgreSQL, PostGIS and a stable read model. Benchmark two ways of doing the heavy joins. |
| Product | The first release is a data pipeline with postcode and ranked street projections. The separate service, client widget, billing and domain work have their own boundary. |
| Coverage | Commercial open profile `gb_open`. GB directory and street suggestions, Crown Dependency directory status, explicit BT limitation. No house-level deliverability claim. |
| Data | Retain permitted originals, provenance and attribution. Exclude ambiguous or restricted sources from predictions, including indirect ranking. |
| Trust | A valid postcode can return zero streets. A user's choice beats a suggestion. Prefill starts off. Test precision independently before enabling it. |
| Economics | No dependency on a paid per-lookup feed in the baseline. Compare commercial options separately. |

These are proposed implementation defaults for the brief. Performance aspirations, quality thresholds, optional data trials and commercial expansion require evidence before promotion. Changes belong in a dated decision record. The current repository governs V3 behaviour. For V4 the rights policy can veto any source, the model defines names, the matching chapter defines calculations and verification defines release eligibility. Resolve a conflict explicitly and update the affected documents together.

**Definition of done.** A second developer can rebuild deterministically from declared inputs, inspect any prediction, rerank without reloading unchanged national data, measure the result, publish both projections in one transaction in a sandbox and restore the previous release. A successful local build, national validation and permission to go live are three separate milestones.
