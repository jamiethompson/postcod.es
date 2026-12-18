# Release capabilities and resolution · v1

Resolves C2/C4. Source: [consumer contract](../handover/r1/11-consumers.md), [territories](../handover/r1/07-territories.md) and [publication](../handover/r1/10-release.md#4-physical-publication). This specifies data and a pure resolution decision; implementing HTTP, sessions, billing or caches remains outside this repository.

## Immutable capability descriptor

Every candidate has a `v4.capabilities/1` object, hashed by the [identity contract](identity-v1.md). Required fields are:

| Field | Shape and meaning |
|---|---|
| `schema`, `contract_digest`, `policy_digest`, `routing_digest` | Schema literal and full content digests |
| `profile` | `fixture`, `gb_open` or `v3_control` |
| `as_of` | Valid calendar date, matching the lock |
| `scope` | `{kind: national|region|fixture, selection_digest: digest, closure_digest: digest|null}` |
| `domains` | Ordered unique records below, sorted by `domain` |
| `prefill` | `{enabled: boolean, calibration_digest: digest|null}`; false requires null |
| `production_scope_eligible` | True only for `gb_open` national, all required permitted coverage complete; this alone never authorizes activation |

Each domain record has exactly `domain`, `territories` (sorted unique tokens), `directory` (`supported|denied|disabled`), `directory_completeness` (`complete|incomplete|unavailable`), `absence_claims` (boolean), `street_mode` (`property|status_only|disabled`), `evidence_completeness` (`complete|incomplete|unavailable`), `coverage_evidence_digest` (digest or null), `reason_codes` (sorted unique public codes). Completeness requires a verified full roster, accepted/excluded/rejected reconciliation, source coverage evidence and no unresolved routing incident. File presence or a count alone is insufficient. `absence_claims=true` requires supported complete directory, national scope and retained coverage evidence; fixture and region always use false. Street evidence completeness is independent of directory completeness. Denied/disabled domains have unavailable completeness, no absence claims and no population counts. A full `gb_open` descriptor must contain every domain below; it cannot simply omit an inconvenient territory.

| Domain, evaluated in order | Selection independent of directory membership | `gb_open` target |
|---|---|---|
| `BT` | Plausible compact code whose parsed area is BT | Denied; no directory or street capability; territory NIR is routing context only |
| `SPECIAL` | Explicit active syntax routing entry, including GIR0AA | Directory supported only with permitted complete roster evidence; status only |
| `GY` | Parsed area GY | GG directory status only |
| `IM` | Parsed area IM | IM directory status only |
| `JE` | Parsed area JE | JE directory status only |
| `STANDARD` | Remaining grammar-valid code | GB directory lookup; ENG/WLS/SCT matching from a **found row's** verified country |

These domains form a syntactic decision partition, not an allocation database. `STANDARD` does not assert that a code exists or infer England, Wales or Scotland from an outward area. A complete permitted directory can answer `unknown` for a plausible nonexistent code in that domain. Otherwise absence is `incomplete` or `unavailable`. The source's country is authoritative only after membership is found and routing validated. SPECIAL completeness must be evidenced separately; no list of factual postal exceptions is inferred here.

Fixture tests that exercise a complete-directory absence use an explicit **in-memory capability oracle** with national-complete flags; those oracle objects are never eligible candidate locks or production grants. A real fixture release stays lab-only and cannot make public absence claims. M2 must distinguish oracle resolution tests from fixture publication tests.

## Mutable published state

`v4.active-state/1` is a registry state, not an input to release identity. Fields: `schema`, `environment`, `generation` (monotonic integer), `availability` (`available|unavailable`), `active_release_id` (digest or null), `dataset_version` (text or null), `capability_digest` (digest or null), `verification_receipt_id` (digest or null), `effective_policy_digest` (current evaluated policy digest), `health` (`healthy|failed|unknown`), `eligibility` (`eligible|ineligible|unknown`), `reason_codes` (sorted unique), `revocation_receipt_id` (digest or null). Available requires all release references, healthy and eligible. Unavailable has null release/version/capability/verification references and empty data views. Operational event times and actor are retained in append-only activation history, outside semantic release identity.

The active state's current policy evaluation may deny a release whose immutable derivation policy was previously allowed. The latest check must validate its entire influence closure and purpose/territory against current grants. Unknown health/eligibility fails closed. These facts cannot be decided by reading the old release policy alone.

Publish `api_v4.postcode_lookup`, `api_v4.postcode_street_lookup`, `api_v4.release_capability`, `api_v4.release_status` and `api_v4.notices` as one atomic set. The last three are explicit column views over the capability, singleton active-state and notice contracts; capability/notices include the full release ID and dataset version after sealing. A single transaction changes every view, the pointer and activation history after locks/rechecks. The same transaction validates labels, contract, row hashes, unique suffix mapping, current grants and compare-and-switch expectation. No view points at an unverified or revoked release. An interruption rolls back the whole set. See [revocation](rights-lifecycle-v1.md) for the empty unavailable set.

A single SQL statement uses one snapshot. Multiple dependent reads require a read-only repeatable-read transaction or a still-authorised explicit version pin. Independent read-committed statements may straddle an activation and are not a consistency proof. Consumers read metadata even for absent keys. This parameterized, read-only example is a target for M2/M7; `$1` is an already validated, non-BT compact key and `$2` its public syntactic domain:

```sql
SELECT a.availability, a.active_release_id, a.dataset_version,
       a.health, a.eligibility, a.effective_policy_digest,
       c.directory, c.directory_completeness, c.absence_claims,
       c.street_mode, c.evidence_completeness,
       p.postcode, p.status, p.territory, p.street_state, p.decision,
       p.streets_json, p.reason_codes
FROM api_v4.release_status AS a
LEFT JOIN api_v4.release_capability AS c
  ON c.release_id = a.active_release_id AND c.domain = $2
LEFT JOIN api_v4.postcode_lookup AS p
  ON p.dataset_version = a.dataset_version AND p.postcode_norm = $1;
```

M1 must expose these named columns; the status view has exactly one row for the database's configured serving environment. An unavailable state still yields a row of safe status metadata and null postcode details. A healthy supported domain missing its required capability row is a contract failure (`unavailable`), never `unknown`. Detail rows ordered by rank must exactly reproduce `streets_json` for the same version.

## Resolver precedence and closed result shape

Normalize only after rejecting non-text input, UTF-8 byte length over 32, control characters, punctuation and non-ASCII lookalikes. Only ASCII letters, digits and U+0020 spaces are permitted. Trim/remove spaces, uppercase, apply full-match ASCII grammar from [r1 matching](../handover/r1/06-matching.md#1-validate-and-route), or an explicitly active syntax exception. Never autocorrect. Apply the following first matching rule:

| Order | Condition | `result` / public reasons |
|---|---|---|
| 1 | Invalid characters, length or grammar | `invalid_format` / `invalid_format`; no directory or release read |
| 2 | Plausible BT | `unsupported` / `unsupported_territory`; no directory, release, history or count read, regardless of whether a release exists |
| 3 | No available healthy eligible active state, policy check failed, corrupt/mismatched metadata | `unavailable` / `lookup_unavailable` |
| 4 | Routed domain denied or deliberately disabled | `unsupported` / `unsupported_territory`; no membership query |
| 5 | Supported directory itself unavailable | `unavailable` / `lookup_unavailable`; no absence claim |
| 6 | Found authorized directory row | `available`; `status=active|terminated`, persisted decision and fields; terminated has no streets |
| 7 | No row and supported complete directory with `absence_claims=true` | `unknown` / `not_in_release` |
| 8 | No row and incomplete directory or absence claims disabled (including fixture/region) | `incomplete` / `incomplete_coverage` |

An incomplete candidate must not return a definitive empty street decision as complete evidence. A found row may retain supported directory status in a lab/regional read, but incomplete matching closure forces `street_state=unavailable`, `decision=manual`, `streets=[]`, `street_enrichment_available=false`, reason `incomplete_coverage`. It cannot be promoted as a national candidate. Status-only islands are `available` with directory status, empty streets, state unavailable, reason `status_only`; they are not `unsupported`.

The pure result envelope has exactly `schema="v4.resolution/1"`, `result`, `postcode` (display or null), `directory_status` (`active|terminated` or null), `territory` (verified token or null), `street_state` (enum or null), `decision="manual|offer|prefill"`, `streets` (ordered public elements), `reason_codes` (sorted unique), `dataset_version` (text or null). For every non-available result, postcode/status/territory/street_state are null, decision manual and streets empty. `dataset_version` is null for invalid, unsupported and unavailable; for unknown/incomplete it is the available version. The BT response therefore contains no status, country, key echo, counts, provenance, timing from membership or dataset version. Present/absent BT oracle cases must produce byte-identical result envelopes and zero membership queries. Do not distinguish malformed imported records through this resolver; they are build failures.
