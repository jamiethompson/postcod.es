# 07 · Northern Ireland, the Crown Dependencies and special cases

[Start](README.md) · [Rights](03-rights.md) · [Sources](04-sources.md) · [Data model](05-model.md) · [Matching](06-matching.md)

**Ship postcode status separately from street suggestions.** In `gb_open`, a valid Jersey postcode can be recognised even when we have no defensible street. A well-formed Belfast postcode gets `unsupported`. A checkout should accept manual entry in both cases.

## 1. Route before joining

The [ONS licence](https://www.ons.gov.uk/methodology/geography/licences) requires separate commercial permission for BT data in ONS postcode products. Prefer the [ONSPD multi-CSV distribution](https://www.data.gov.uk/dataset/acd8f655-875d-4ea0-87da-75a255e9ad8b/ons-postcode-directory-november-2026) and omit the BT member when selecting files. If a supplier delivers a mixed file, observe the agreed acquisition and filtering terms. Keep any restricted originals in a permitted, separate location. Do not create BT rows, keys, counts of live codes or derived facts in commercial artefacts.

1. Resolve the release-specific country field, postcode and termination date using the [source adapters](04-sources.md). Enforce the BT exclusion on every feed, including names, supplementary records and cache restores. Reject rows flagged by **either** the BT prefix **or** the NI country code. A disagreement is an import incident. Store only permitted diagnostics.
2. Parse the area from `postcode_norm` using postcode grammar. Cross-check the country mapping below. Geography for GB addresses near a national border comes from the directory record. An outward area can cross a border.
3. Quarantine unknown country values and inconsistent island pairs. Count them and review before release. V3's [default to GB](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L1021-L1042) would silently route them into the wrong matcher.
4. Check `status` and the permitted capability independently for each postcode. Only eligible active records reach the street matcher. Persist a territory capability summary with each release so consumers can explain unsupported requests without probing another dataset.

| Directory country and area | `territory` | `country_iso2` | `subdivision_code` | `gb_open` capability |
| --- | --- | --- | --- | --- |
| E92000001 | ENG | GB | GB-ENG | Status and GB matching |
| W92000004 | WLS | GB | GB-WLS | Status and GB matching |
| S92000003 | SCT | GB | GB-SCT | Status and GB matching |
| N92000002 or BT | NIR | GB | GB-NIR | Route only, no directory import |
| L93000001 and JE | JE | JE | null | Status |
| L93000001 and GY | GG | GG | null | Status |
| M83000003 and IM | IM | IM | null | Status |

Use the [ONSPD guide](https://www.ons.gov.uk/file?uri=/aboutus/transparencyandgovernance/freedomofinformationfoi/ukpostcodesandcorrespondinglocalauthorityfebruary2025/onspduserguidefeb2025.pdf) sections 10–11 and record specification, checked against the chosen release. `GY` identifies the postal area. Preserve `GG` for the Bailiwick of Guernsey. Do not assign individual islands from the prefix alone.

## 2. Geometry and postal exceptions

- For ONSPD, latitude `99.999999` denotes missing coordinates. Its accompanying longitude is zero. Null both coordinates, preserve a reason and skip geometry creation. A longitude of zero with a genuine latitude is possible. Never replace a missing position with a parish or town centre.
- Treat blank grid references, incomplete pairs, invalid ranges and positional quality 9 as unavailable. For the initial GB fallback, exclude quality 5 (imputed), 6 (sector mean), 8 (historical) and unrecognised quality. A usable point still requires the [matching safeguards](06-matching.md). Missing geometry alone does not defeat a permitted property-to-street link.
- A future licensed NI import must read the coordinate system declared by **each** supplier. ONS NI grid references use the Irish National Grid. Assigning British National Grid SRID 27700 to those numbers is invalid. Use a known control point, test axis order and verify the transformed distance in metres before enabling spatial joins. Apply the same tests independently to any island data.
- Retain the explicit `GIR 0AA` syntax exception and look up its status in the pinned directory. Route recognised exceptions outside the standard territorial matcher via `SPECIAL`. Avoid inferring a street for a known non-geographic destination or PO box. ONS can locate it at the sorting office. A large-user flag alone cannot prove the address is a PO box. Keep geographic `place` and postal `post_town` independent. Leave each null without its own permitted evidence.

The initial production profile routes known, authorised special directory records to `SPECIAL` with street state `not_applicable`. Use `GBR`, `JEY`, `GGY` and `IMN` as the corresponding ISO alpha-3 identifiers where there is a verified country. A future NI capability would need its own rights-aware profile.

## 3. Experiments outside the initial release

Run each trial in an isolated location after checking its permitted purpose. Use synthetic fixtures while rights remain unresolved. Record source, release, capture date, licence, upstream ownership, record key and reason for any exclusion. Restrict retained fields to the approved purpose. One establishment or land sale can support one dated observation. Multiple entries for one site add no independent support. Even a verified street observation cannot establish the complete population of valid postcodes.

| Area | Practical investigation | Route to wider coverage |
| --- | --- | --- |
| BT | [OSNI Streetnames](https://www.data.gov.uk/dataset/c3bf256d-0a2b-4e69-8ea0-2059e323ba58/osni-open-data-gazetteer-streetnames3) supplies names and Irish Grid coordinates. Test spelling against permitted site observations from [approved food establishments](https://www.data.gov.uk/dataset/05664953-b813-4262-9479-bbdf72304b1c/approved-food-establishments-in-northern-ireland) or [RQIA](https://www.opendatani.gov.uk/@the-regulation-and-quality-improvement-authority/rqia-regulated-services). Search all address lines. A nearby street proves no postcode assignment. | The [Central Postcode Directory](https://www.nisra.gov.uk/support/geography/central-postcode-directory) provides active and terminated codes and average positions. Compare [OS NI Postcodes](https://docs.os.uk/osngd/data-structure/administrative-and-statistical-units/ni-postcodes) for points. Seek [LPS reseller terms](https://www.finance-ni.gov.uk/articles/osni-commercial-development) for status and [Pointer](https://www.nidirect.gov.uk/articles/pointer) for addresses separately. |
| JE | The [Jersey defibrillator register](https://opendata.gov.je/dataset/locations-of-automated-external-defibrillators-aed/resource/81d6234c-72d4-471a-8207-e85a555d280b) pairs `Street name` and `POST CODE`. Its data dates to 2018. Restrict it to historical checks, accounting for reuse of codes. | [Jersey Corporate Address File](https://cafv3.digimap.je/docs/home) offers licensed address and road searches. Confirm permission to derive and serve results. |
| GY | Use synthetic road aliases and accented names until permitted observations are available. Confirm coverage separately for Guernsey, Alderney, Sark and Herm. | The [Guernsey CAF search](https://cafv3.gov.gg/docs/quickstart) supports `postCode` and `active=true` terms. [Digimap's separate centroid product](https://digimapci.com/products-and-services/data/postcodes-2/) covers Channel Island points and counts only. |
| IM | Inspect [Manx land transactions](https://iom-web.matrix.squiz.cloud/about-the-government/government/open-data/economy/land-transactions) for complete postcode and street pairs after checking [third-party exclusions](https://iom-web.matrix.squiz.cloud/about-this-site/open-government-licence). Record transaction dates and measure historic bias. | Price the combined routes below first. Verify coverage of named premises with no thoroughfare. |

[OS Islands Address](https://docs.os.uk/osngd/data-structure/address/islands-address) covers all four areas. The [usual OS exploration licence](https://docs.os.uk/osngd/getting-started/os-ngd-fundamentals/terminology-and-access) excludes it. [Royal Mail Part PAF](https://www.poweredbypaf.com/wp-content/uploads/2025/10/Full-and-Part-PAF-Table-2025.pdf) includes streets and post towns. Neither route is approved here. Any agreement needs a separate restricted profile with enforceable customer entitlements, expiry, reporting and rollback rules. Keep the open build independently reproducible.

### Vendor enquiry draft

> We are evaluating a postcode lookup service for free and paying business customers. For BT, JE, GY and IM, please confirm coverage and freshness for current and terminated postcodes, named streets, post towns and coordinates. Which licence allows us to precompute a reduced index, rank several street names and serve them through a multi-customer API and checkout autocomplete? Can customers retain selected values? Please identify upstream permissions, territory exclusions, test rights, caching limits, minimum fees, billable events including failed and repeat queries, reporting, attribution, update arrangements and deletion requirements at termination. Please price postcode status separately from address enrichment.

## 4. Acceptance checks and coverage

Use these cases alongside [verification](09-verification.md). No external calls belong in fixture tests.

| Case | Required result |
| --- | --- |
| Active JE, GY or IM with ONS sentinel pair | Correct territory, null coordinates, `street_state=unavailable`, `decision=manual`, no candidates |
| Supported terminated postcode with an old street | `terminated`, no current suggestion |
| Plausible BT present or absent in an isolated fixture | Identical `unsupported` response, no membership leak |
| Malformed input versus plausible code absent in a complete supported area | `invalid_format` versus `unknown` |
| Poisoned input with BT attached to an English country code or a JE code mapped to IM | Exclude, report conflict and block publication pending resolution |
| Known sorting-office point with a nearby road | No spatial suggestion |
| Future licensed input disabled, expired or restored into the open profile | No restricted facts or influence on ranking, including through cached joins |

For each territory and release, reconcile physical rows, duplicate keys and distinct `postcode_norm` values split by status. Report street coverage as distinct active keys with a suggestion divided by **all** distinct active keys in that territory. Break out status-only areas. For BT the denominator is unavailable. Distinguish unsupported coverage from a measured zero.

The November 2026 project check found 3,299 GY, 3,211 JE and 4,583 IM live directory rows, totalling 11,093. Recount using the release's blank termination field and check uniqueness before comparing. The older [island research targets](https://github.com/jamiethompson/crown-dependencies-onspd/pull/12#issuecomment-3918045201) included terminated rows. Use neither historical figure as a fixed [release gate](10-release.md).
