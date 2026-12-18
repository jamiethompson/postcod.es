# 06 · From a postcode to a street decision

[Start](README.md) · [Model](05-model.md) · [Worked tests](12-fixtures.md) · [Quality gates](09-verification.md)

**Default rule set `r1`** is a proposed conservative starting point. Freeze it for comparison. Keep V3-compatible calculations separate in the performance control. Capture every rejected path with a reason, including postcodes that never acquire a candidate.

## 1. Validate and route

Accept ASCII letters and digits with optional ordinary spaces. Trim, compact and uppercase for comparison. Reject control characters, unexpected punctuation, non-ASCII lookalikes and inputs longer than 32 bytes before normalising. Use the same documented bound in the client and service. The following anchored grammar is an input filter for standard postcodes plus the historic exception. Use full-string matching and ASCII mode after compacting.

```text
(?:GIR0AA|(?:[A-PR-UWYZ][0-9][0-9A-HJKPSTUW]?|[A-PR-UWYZ][A-HK-Y][0-9][0-9ABEHMNPRVWXY]?)[0-9][ABD-HJLNP-UW-Z]{2})
```

For a standard supported code, a missing row yields `unknown` only when the directory scope is complete. A syntactically plausible BT code yields `unsupported` without consulting any directory. Maintain a documented exception table for valid special and historical formats found in each authorised release. Check explicit special cases before rejecting an imported historical code. Malformed user input yields `invalid_format`. Never silently autocorrect a code to another allocation. A future CIKMOV correction flow may offer a clearly identified alternative for confirmation.

Build D once from the [source rules](04-sources.md). Match postal evidence to the correct active lifetime. Discard stale matches after termination and reuse. Require a reliable snapshot date or interval. A source predating a new allocation cannot support it. Quarantine overlapping active histories. Missing release history means uncertain temporal alignment. Flag and withhold prefill for the affected case.

## 2. Build the property evidence independently

```mermaid
flowchart TD
    A["NSUL postcode and UPRN"] --> U["Distinct property assignments"]
    B["LIDS 11 UPRN and USRN"] --> U
    U --> C["Count properties by postcode and USRN"]
    D["LIDS 10 whole road"] --> N["USRN name candidates"]
    E["Open Names and Open Roads"] --> N
    F["LIDS 8 and 12 segments"] --> N
    G["Approved street registers"] --> N
    C --> M["Resolve display streets"]
    N --> M
    M --> R["Rank, offer or abstain"]
```

For U, deduplicate property/postcode and property/USRN pairs before joining. Keep separate links to every contributing source record. For a single snapshot, a property with several competing current postcodes is unresolved until reviewed. The same applies to several distinct current street IDs per property. A legitimate second address requires separate evidence. Never count one UPRN twice to favour a winner.

Reference query for a single pinned snapshot with validated non-null keys. In production bind the relevant input partition explicitly. The example uses logical views pre-scoped to approved current inputs.

```sql
WITH pc AS (
  SELECT DISTINCT uprn, postcode_norm FROM property_postcode
), st AS (
  SELECT DISTINCT uprn, usrn FROM property_street
), one_pc AS (
  SELECT uprn, min(postcode_norm) AS postcode_norm
  FROM pc GROUP BY uprn HAVING count(*) = 1
), one_st AS (
  SELECT uprn, min(usrn) AS usrn
  FROM st GROUP BY uprn HAVING count(*) = 1
)
SELECT p.postcode_norm, s.usrn, count(*) AS property_count
FROM one_pc p JOIN one_st s USING (uprn)
GROUP BY p.postcode_norm, s.usrn
ORDER BY p.postcode_norm, s.usrn;
```

Also materialise the total distinct UPRNs associated with each postcode **before** discarding uncertain links, missing USRNs and unnamed streets. This is `property_total`. Persist the rejection class per unresolved property. A property assigned to two postcodes enters both uncertainty totals and neither support count. The join must not depend on the current spelling or availability of a street name.

## 3. Resolve street names

1. Load the USRN identity and any documented metadata. An identifier can exist without a name. Honour known closure and validity intervals. The LIDS relationship can point at historical or provisional records. Record the source limitations even if an exact link is found.
2. Join LIDS 10 by USRN to the **whole-road** TOID. Match Open Roads `road_name_toid` or a validated matching whole-road identifier on the relevant Open Names road feature. Keep both ID namespaces. A road carrying only a postcode **district** supplies no full-postcode observation.
3. For the paired pilot, use LIDS 8 to collect segment TOIDs and LIDS 12 to translate them to the compatible Open Roads GUIDs. Compare all plausible names. Many segments on a single street still count as one chain of evidence. Paths 10 and 8/12 share lineage. Count each property only once.
4. Test direct USRN/name observations from permitted registers. Require an exact identifier, eligible date and plausible road label. Reject work descriptions and temporary diversions. Never join every High Street in the country by text.
5. Preserve all source spellings and languages. Prefer the original official name in the selected display language, then its available alternative, then a stable byte-order tie-break. Associate translations only with explicit source relationships. Resolve equal keys to a deterministic display spelling using documented authority, language preference then source key. For an implementation needing a display tie-break on equivalent names, prefer a permitted authority-supplied name, then whole-road Open Names, Open Roads, then corroborating observations. Use explicit language preferences per build and byte order of the stable source IDs as a final tie-break. Different credible names on one USRN without an explicit alias relationship remain a conflict. If another property under the postcode still supplies a displayable name, retain it for manual selection with the conflict flag. Abstain on that link and surface it for review.
6. For comparisons apply Unicode NFKC, uppercase, standardise apostrophes and whitespace and use a versioned suffix-only alias table. Keep diacritics. Expand `ST` only as a terminal street suffix with context, never at the start of `St Peter's Road`. Preserve the source spelling in the response. A fuzzy text match is a review lead. It cannot independently merge streets.

Flag obvious route labels such as `A390`, `B1249`, `A 12` and `A1(M)`, numeric placeholders and “unnamed road”. Exclude them from displayed street choices in r1. Withhold a suggestion where only these are known. Trace this intentional difference from the V3 fallback.

## 4. Assemble and decide

Group evidence by full postcode and resolved street identity. Collapse a repeated name on several corroborated segments. For identical normalised display names on distinct USRNs, show the name once, retain the contributing USRNs internally, set public `usrn` to null and flag `multiple_ids`. Use the union of distinct UPRNs. Suppress automatic selection where identities remain ambiguous.

| Priority | Evidence | r1 treatment |
|---|---|---|
| 1 | At least one named property-supported street | Rank only these streets by distinct eligible UPRNs. Preserve conflicting lower-tier evidence for review. |
| 2 | No named property result, independently permitted direct full-postcode observations | Pilot only. Count distinct independent sites after origin and date deduplication. A single eligible observation can support an offer, never a prefill. |
| 3 | Only a plausible nearby road | Internal QA only in r1. Keep the distance and reason for exclusion. |
| 4 | Nothing defensible | Empty list and manual entry. Never fabricate a street from the place name. |

Within the highest supported tier, `frequency_score` is the integer property or independent-site count at scale 4. Rank by descending raw score, then normalised name in UTF-8 byte order, USRN ascending with nulls last and stable candidate ID. Build the candidate ID from the canonical array of postcode, evidence class, sorted contributing USRNs and selected name key. A tie-break makes display order deterministic. It never resolves a substantive ambiguity.

Normalise shares using integer arithmetic. For each positive score compute `divmod(10000 × score, sum(scores))`. Allocate remaining single units by descending remainder, then rank. Divide the final integers by 10,000 at scale four. No negative values, no zero-total groups. This differs from V3's rank-one residual correction. A sole weak observation can have share `1.0000` and still be unsuitable for prefill.

| Condition in precedence order | `street_state` | `decision` |
|---|---|---|
| Terminated, known non-geographic or confirmed streetless | `not_applicable` | `manual` |
| Status-only territory or capability disabled | `unavailable` | `manual` |
| Eligible with no displayable candidate | `insufficient` | `manual` |
| Several display names, or material unresolved conflict with a visible choice | `ambiguous` | `offer` |
| Exactly one choice without a material conflict | `suggested` | `offer` unless the gate below passes |

Use `evidence_class=property` for property-supported rows and `evidence_class=site` for approved site observations. Set `confidence=low` for site-only choices and `medium` for property choices. Set `high` only for the certified prefill winner. This coarse policy is intentionally distinct from the share. Set `multi_street` from the visible list before serialisation. `street_enrichment_available` is true only for an active key with an enabled, applicable matching path, including `insufficient`.

**Prefill starts disabled.** Proposed r1 eligibility requires one displayed property-backed street, at least three supporting properties, `property_count = property_total`, clear identity and temporal evidence, no independent contradiction and the [validated stratum certificate](09-verification.md). Certification may only enable that eligible subset. Any change in prediction inputs, rule set or approved scope invalidates the certificate until re-evaluated. A rare alternative street remains selectable. The user always has an override.

## 5. Spatial fallback S

V3 used a 150 metre radius. Retain it as a benchmark parameter and instrument how often it actually helps. Use the [territorial exclusions](07-territories.md), active GB keys with no supported name, valid GB coordinates and a matching CRS. Index the road geometry with GiST. [ST_DWithin](https://postgis.net/docs/ST_DWithin.html) in EPSG:27700 is the radius filter. Calculate exact distance only for survivors. Preclassify segment names once. Compare plausible names by distance to the closest segment of each name, then stable segment ID. Keep the nearest competitor, map vintage and reason codes.

A road outside the search envelope is irrelevant. A single nearest segment can still be a motorway behind a house. Preserve suggestions from S privately until an independently tested policy explicitly permits display. Do not use PPD to break ties. Any future individual-property geometry trial must show incremental correct results against the same benchmark before adding Open UPRN back into the core.

## 6. Place and post town

Use Open Names settlement fields for `place`. Never populate `post_town` by nearest town, district majority or a postcode prefix. [NRS explains the routing difference](https://www.nrscotland.gov.uk/publications/geography-alternate-localities-information-note/). The [EH14 5 example](https://postcodeaddressfile.co.uk/wp-content/uploads/2023/02/postcode-town-specification.pdf) spans multiple post towns. In the base profile leave both postal fields null. A future verified full-postcode mapping needs effective dates, conflict rejection, provenance and an independent licence decision.
