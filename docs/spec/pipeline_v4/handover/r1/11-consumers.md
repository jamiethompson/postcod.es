# 11 · What a consumer can rely on

[Start](README.md) · [Schema](05-model.md) · [Matching](06-matching.md) · [Operate](10-release.md)

The repository's responsibility ends with immutable, tested projections, notices and coverage metadata. Supply a read-only example and contract tests. A separate service can implement HTTP, client libraries, a checkout widget, metering and billing once the data is ready. The February papers proposed different URL structures. There is no assumption of a live router or a committed price list.

## Resolver semantics

Run the [format and territory rules](06-matching.md) first. Resolve compact input by a parameterised equality lookup using the unique index on `postcode_norm`. Expose a display postcode with one space. Read the street array from the same row. Only a complete, healthy supported dataset can answer that a plausible code is absent.

| Result | What to tell a user | Behaviour |
|---|---|---|
| `invalid_format` | Check the postcode format. | No lookup. Offer corrections separately. |
| `unsupported` | This area is outside the available lookup. | Do not imply whether the code exists. Permit manual entry. |
| `unknown` | We couldn't find this code in this release. | Allow new builds and recent allocations to proceed manually. |
| `terminated` | This postcode has been retired. | Show status and prompt for the current postcode. Never infer a successor from proximity. |
| `active` with `manual` | We recognise the postcode. Enter the street if applicable. | Retain confirmed fields and leave street empty. |
| `active` with `offer` | Select or type a street. | Respect ranking without auto-selecting. |
| `active` with `prefill` | Suggested street. | Fill only an untouched field and allow edits. Never fill a flat or house number. |
| Service failure | Lookup is unavailable. | Fail visibly and gracefully. Never map a timeout to an invalid postcode. |

`invalid_format`, `unknown` and `unsupported` are resolver states. No phantom directory rows exist for them. Return a generic manual response with `streets=[]` and omit unavailable details. Avoid attaching official status to a partial observation. Regional and synthetic builds cannot support public absence claims.

## Read example

The following is a proposed compact payload using [fictional golden records](12-fixtures.md). The sample version is illustrative. The outside field `streets` contains the materialised `streets_json` elements. JSON exports represent `usrn` as a decimal string or null and `support_share` as a fixed four-place string. Never order an array by its serialised text.

```json
{
  "postcode": "LN1 1AA",
  "status": "active",
  "territory": "ENG",
  "country_iso2": "GB",
  "subdivision_code": "GB-ENG",
  "place": null,
  "post_town": null,
  "locality": null,
  "lat": null,
  "lon": null,
  "street_enrichment_available": true,
  "multi_street": true,
  "street_state": "ambiguous",
  "decision": "offer",
  "reason_codes": ["multiple_streets"],
  "streets": [
    {"rank": 1, "name": "West Parade", "usrn": "101", "confidence": "medium", "support_share": "0.9286"},
    {"rank": 2, "name": "Park Street", "usrn": "102", "confidence": "medium", "support_share": "0.0714"}
  ],
  "dataset_version": "v4_0123456789abcdef01234567",
  "notices": "/attribution/v4_0123456789abcdef01234567"
}
```

Private evidence records should explain that 13 of 14 distinct supported properties back West Parade in this test. This cannot tell which property the person intends. Never present the share as a percentage chance of correct delivery. Do not expose raw addresses, internal IDs, original files, evidence JSON, property-level votes or QA records in this compact payload.

### Reason codes

Use a versioned dictionary with meanings and tests. Keep public reasons separate from detailed diagnostics. Emit sorted, unique stable codes. Unknown reason codes must not break clients.

| Public reason | Use |
|---|---|
| `multiple_streets`, `conflicting_evidence`, `multiple_ids` | Distinct choices, contradictory evidence or merged identities |
| `insufficient_evidence`, `no_named_street` | Unknown street or confirmed streetless case respectively |
| `status_only`, `unsupported_territory` | Directory-only capability or no supported directory |
| `retired`, `non_geographic` | No current postal street suggestion |
| `review_required` | An otherwise plausible choice is ineligible for automatic selection |

Use `reason_codes=[]` for uncomplicated supported choices. An internal `no_property`, `no_link` or `no_name` can appear externally as `insufficient_evidence`. Never emit diagnostic differences for covered versus uncovered BT keys. Include the release-specific licence notices in every integration, even where a paid plan hides product branding.

## Test the boundary

- Use a single read-only request pinned to one version. A test query is `SELECT postcode, status, decision, streets_json, dataset_version FROM api_v4.postcode_lookup WHERE postcode_norm = $1`. Use the driver's bind syntax. Confirm an index appears in the representative national query plan.
- Verify that filtering `api_v4.postcode_street_lookup` on the same key and version, ordered by `rank`, yields exactly the compact elements. Confirm that inactive keys have no rows. Test concurrent cutover with a version pin.
- Key caches by contract, dataset version, locale, permitted scope and compact input. Never share restricted results across entitlements. On revocation remove relevant cached values and block their recreation.
- If developing the future service, start with a versioned postcode endpoint plus coverage, status and attribution. Select a single route contract before building SDKs. The historic 100-input batch was a design goal. Define ordering, charging, failure semantics and abuse controls separately.
- The [PHP](https://github.com/jamiethompson/cikmov-php) and [JavaScript](https://github.com/jamiethompson/cikmov-js) CIKMOV libraries are prior work on corrections. An example such as `EC1A IAL` can suggest `EC1A 1AL` for confirmation. Never conflate a proposed correction with validation.
- Reverse lookup, polygons, full-text search, post-town enrichment, full delivery-point validation, subscriptions and production deployment are outside the core build. No collection of checkout addresses for future training is assumed. Keep manual entry usable.
