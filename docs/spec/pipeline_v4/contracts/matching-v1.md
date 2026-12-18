# Matching, conflict states and denominators · v1

Resolves C3/C6. Source: [matching r1](../handover/r1/06-matching.md), [golden fixtures](../handover/r1/12-fixtures.md) and [verification](../handover/r1/09-verification.md). Applies to R after validated D/U/N/E; it does not turn absent or forbidden evidence into a vote.

## Retained counts and evidence classes

U deduplicates `(uprn,postcode_norm)` and `(uprn,usrn)` before joining, retaining all distinct lawful source-record parents. `property_total` is the count of distinct UPRNs associated with that postcode in the selected snapshot **before** excluding missing/uncertain/unnamed links. A property with competing postcodes enters each postcode's total and neither named support. This is a per-postcode completeness denominator, not a globally additive count. Never remove an unresolved property to make completeness appear perfect. Historical property assignments remain traceable in U; D/E prevent them from becoming current votes.

An eligible vote requires exactly one supported current postcode lifetime, one distinct current USRN, permitted temporally aligned links and an unambiguous eligible display name. Repeated edges or names from the same chain add zero votes. Each property can support at most one displayed candidate per postcode. Equivalent names on distinct USRNs merge by union of UPRNs; retain every USRN and set public `usrn=null`. The identity ambiguity survives the merge.

`named_property_total` is the sum of displayed property counts (eligible, unique votes); `unresolved_property_total = property_total - named_property_total`, including route-only names and missing links. For site tier, named property total is zero even if U contains unresolved properties. `frequency_score` is property count or independent site count at scale 4, with one selected tier per postcode. `share_denominator` is the sum of scores in that displayed tier, **never property_total**. It must be positive for a nonempty list. These counts remain available in private decision evidence; the compact public JSON does not expose UPRNs or per-property votes.

Compute shares as `divmod(10000 * score, sum(scores))`, then allocate residual units by descending remainder followed by final rank. Rank by score descending, normalized name key UTF-8 bytes ascending, public USRN numerically ascending nulls last, then full candidate ID. All displayed candidates have positive scores; integer score arithmetic precedes decimal output. Shares sum exactly to `1.0000`; an empty group has an empty array, no denominator division.

## Exhaustive v1 uncertainty classes

Every ineligible link records all applicable internal codes. For reconciliation assign one primary code by this table's order (topmost wins). Unknown codes fail E's enum validation until a versioned decision adds them. Materiality is evaluated for the postcode's current lifetime and only from **permitted** evidence; excluded/restricted data cannot influence ambiguity or ranking.

| Internal code and condition | Class | Vote and effect when another choice survives |
|---|---|---|
| `multiple_current_postcodes`: >1 distinct contemporary postcode for a property | Contradiction, material | Remove that property from all named support; ambiguous/offer |
| `multiple_current_usrns`: >1 distinct contemporary USRN for a property, even if names coincide | Contradiction, material | Remove its vote; ambiguous/offer |
| `conflicting_names`: credible non-equivalent names for one USRN without explicit alias relation | Contradiction, material | Withhold that USRN's votes; ambiguous/offer |
| `temporal_uncertain`: unknown observation interval, missing required history or inability to align to a reused lifetime | Unresolved identity, material | Withhold affected votes; ambiguous/offer; never prefill |
| `temporal_mismatch`: evidence demonstrably outside current lifetime | Excluded stale evidence, not a current contradiction | Withhold affected votes; suggested/offer if another single clear choice remains; completeness blocks prefill |
| `no_current_street_link`: property exists, no eligible current relationship | Missing evidence, nonmaterial | No vote; single surviving choice stays suggested/offer; completeness blocks prefill |
| `no_eligible_name`: eligible USRN exists but no permitted name or only route/placeholder labels | Missing evidence, nonmaterial | No vote; same as above |
| `eligible`: exactly one eligible property/street/name chain | Supported | One vote |

Additional postcode-level facts (not alternative per-property vote codes):

| Code | Exact effect |
|---|---|
| `no_property` | property_total=0; empty property tier; no contradiction inferred |
| `multiple_display_names` | >1 displayed name; ambiguous/offer regardless of score gap |
| `multiple_ids` | One name merged from distinct USRNs; material identity ambiguity; ambiguous/offer |
| `independent_contradiction` | Approved O has a date-valid independently evidenced incompatible name at this postcode; retain property tier, mark ambiguous/offer, never add O votes to property scores |
| `alias_equivalent` | Explicit source-backed alias/translation; one identity, no contradiction, choose configured display language |
| `evidence_incomplete` | Regional/source dependency closure incomplete; withhold street output (unavailable/manual), not a normal no-match |

A lower-tier observation is contradictory only when its permitted evidence establishes an additional incompatible street identity or disputes the visible identity. A different spelling without established equivalence is unresolved, not an automatic new street or refutation; record `temporal_uncertain` when temporal identity is unknown, otherwise `conflicting_names` when the same street identity has credible competing names. No inferred contradiction may arise from a disabled optional input. Two addresses can legitimately use different streets; “contradiction” here means automatic single-choice selection is unsafe, not that one observation is false.

## Decision precedence

Apply these rows in order. “Material” means one of the material table classes or postcode facts; missing evidence alone is not material. Preserve all secondary private reasons; public reason arrays are sorted and deduplicated.

| Condition | State / decision | Public reason codes |
|---|---|---|
| Directory terminated | not_applicable / manual, no streets | `retired` |
| Evidence-backed non-geographic | not_applicable / manual, no streets | `non_geographic` |
| Evidence-backed confirmed streetless | not_applicable / manual, no streets | `no_named_street` |
| Status-only territory or disabled applicable street path | unavailable / manual, no streets | `status_only` |
| Incomplete evidence closure | unavailable / manual, no streets | `incomplete_coverage` |
| No displayed candidate | insufficient / manual | `insufficient_evidence`; add `conflicting_evidence` for material contradictions and `review_required` for temporal uncertainty |
| >1 display name, or any material conflict with >=1 choice | ambiguous / offer | `multiple_streets` if >1; `conflicting_evidence` for contradictions; `multiple_ids` for merged IDs; `review_required` for unresolved temporal/identity issues |
| Exactly one choice, no material conflict | suggested / offer (prefill only below) | Empty unless incomplete property support, then `insufficient_evidence` |

`multi_street` means visible choice count >1; it may be false while state is ambiguous. `street_enrichment_available` is true for an active key with an enabled, complete and applicable matching path, including insufficient. Confidence is medium for property rows and low for site rows; only a certified prefill winner may become high. Neither share nor the state's English name is a confidence probability.

Prefill is disabled in v1 defaults. A later enabled release requires one property-backed visible identity, >=3 supporting properties, `property_count=property_total`, no missing/uncertain/conflicting identity or temporal evidence, and the exact valid stratum certificate under [identity](identity-v1.md). It remains `offer` without that certificate even for complete support and share 1.0000. An expired/mismatched enabled certificate fails R with `calibration_invalid`; it must not silently change the same node's answers to offer mode. Build a new disabled-policy candidate instead.

## Exact fixture consequences

The original invented fixture retains 12 directory rows, 11 active, 8 active GB, 4 active GB with choices, 8 street rows, 3 multi-street keys and zero prefills. U retains 26 distinct property/postcode pairs and 25 property/street pairs. National coverage is not measured.

| Case | property_total / named total / unresolved | Ranked scores and shares | Result |
|---|---|---|---|
| AA original | 14 / 14 / 0 | West Parade 13 → .9286; Park Street 1 → .0714 | ambiguous, offer; both medium |
| AA property 1 gains another current USRN | 14 / 13 / 1 | West Parade 12 → **.9231**; Park Street 1 → **.0769** | ambiguous, offer; `conflicting_evidence,multiple_streets`; both medium |
| AB unchanged | 3 / 3 / 0 | St Peter's Road 3 → 1.0000 | suggested, offer, medium; no certificate |
| AB one missing relationship | 3 / 2 / 1 | St Peter's Road 2 → 1.0000 | suggested, offer, medium; `insufficient_evidence` |
| AB one conflicting current USRN | 3 / 2 / 1 | St Peter's Road 2 → 1.0000 | ambiguous, offer, medium; `conflicting_evidence` |
| AB one unresolved lifetime | 3 / 2 / 1 | St Peter's Road 2 → 1.0000 | ambiguous, offer, medium; `review_required` |
| AJ stable tie | 2 / 2 / 0 | Park Street 1 → .5000; West Parade 1 → .5000 | ambiguous, offer |
| AN three-way tie | 3 / 3 / 0 | Park Street → .3334; St Peter's Road → .3333; West Parade → .3333 | ambiguous, offer |

Adding the conflicting edge increases U's distinct property/street pairs from 25 to 26, leaves the 26 property/postcode pairs and both projection row counts unchanged, and reduces named AA support from 14 to 13. Removing an edge, adding an ambiguity and changing a rank are separate fixtures. M2/M5 assert counts, codes, states, confidence and shares separately.

## Optional site-only fields

Decision: `property_count=0` for every site-only row, `independent_site_count` equals the deduplicated eligible site count, `frequency_score=independent_site_count` and evidence_class site. Property rows have `independent_site_count=0`, even when sites corroborate them. Add non-null `independent_site_count bigint` to the V4 detail contract and retain it in full evidence; omit it from compact consumer elements unless a future version requests it. No site is invented as a UPRN and the tiers never sum their scores. A site-only share of 1.0000 is low-confidence offer only. The O node and these zero defaults exist with observations disabled. Enabling observations requires separately reviewed source/field/purpose grants, independence/deduplication schema, permitted test evidence, a config change and a new release; C0 grants none of these.
