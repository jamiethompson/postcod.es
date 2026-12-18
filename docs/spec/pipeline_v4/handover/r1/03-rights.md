# 03 · Commercial data policy

[Start](README.md) · [Adapters](04-sources.md) · [Territories](07-territories.md) · [Verification](09-verification.md)

**Product assumption.** A proprietary index powers free and paid third-party lookups and checkout suggestions. Customers may retain selected values. The company wants to avoid publishing the combined index or incurring an unpriced fee per query. An open-source code licence says nothing about the rights to distribute data.

This is an engineering policy for that use case. Review each delivery and any contract before relying on it. The cited terms are leads for that review. No new rights, purchases or supplier commitments come with this handover.

## Allow by purpose, field, release and territory

Use `allow`, `review`, `qa_only` and `deny`. Only an explicit, in-date `allow` can enter a production derivation. Unspecified fields, purposes and releases default to `review`. A reviewer may approve a maintained product family with a release check for unchanged terms. Fail closed on change. A row in this table alone is insufficient evidence of a grant.

| Proposed disposition for `gb_open` | Source and permitted design |
|---|---|
| Allow after release checks | [ONS postcode products and UPRN lookups](https://www.ons.gov.uk/methodology/geography/licences). Directory status in supported territories, GB geography and NSUL property links. Exclude BT data from commercial ONS postcode use. Record OS, Royal Mail, ONS and applicable GeoPlace credits. |
| Allow after release checks | [OS OpenData](https://www.ordnancesurvey.co.uk/products/open-data) products named in [04](04-sources.md), supplied under OGL. Select only open relationships and attributes. A shared identifier gives no entitlement to paid MasterMap data. |
| Optional pilot | [Street Manager open API](https://www.gov.uk/guidance/find-and-use-roadworks-data) in England. [Terms](https://department-for-transport-streetmanager.github.io/street-manager-docs/terms) distinguish the open API from other exports. Require the original feed, event identity, date and grant. |
| Review separately | [OSNI open street gazetteer](https://www.data.gov.uk/dataset/c3bf256d-0a2b-4e69-8ea0-2059e323ba58/osni-open-data-gazetteer-streetnames3). It can check names and positions within approved terms. It does not establish which BT codes exist. |
| QA only, isolated | [OpenStreetMap](https://www.openstreetmap.org/copyright). No values or dependent decisions from this path in the commercial build. |
| Hold for evidence | [Overture Places](https://docs.overturemaps.org/guides/places/), including UK business addresses, [Companies House](https://www.gov.uk/government/publications/companies-house-accreditation-to-information-fair-traders-scheme/public-task-copyright-and-crown-copyright), England/Wales and Scottish EPC address fields. No commercial matching, labels, backfill or tie-breaking pending a field-level review. |
| Deny in this profile | [Land Registry Price Paid Data address fields](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads). Restrictions include third-party address data. Disable the V3 pass 5 PPD tie-break and pass 7, including their cached effects. No customer address mining. |
| Requires separate agreement | BT records in ONS postcode products, commercial island address files, PAF, AddressBase, OS premium collections and paid lookup APIs. Review scopes per customer. See [07](07-territories.md). |

### Provenance can be more important than the final string

The [Open Government Licence](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/) permits commercial reuse within its scope. It excludes third-party rights the supplier cannot license. [ONS describes](https://www.ons.gov.uk/aboutus/transparencyandgovernance/freedomofinformationfoi/inclusionofpostcodesintheonsudandnsulproducts) the filtering of AddressBase-derived property postcodes against Code-Point Open. A Royal Mail acknowledgement can coexist with valid open reuse.

Overture Maps Foundation is a collaborative publisher. Its [Addresses](https://docs.overturemaps.org/guides/addresses/) and Places products differ. The December 2026 Addresses list does not cover GB, Northern Ireland or the Crown Dependencies. Places supplies points of interest with optional address fields, supplier-specific [licences](https://docs.overturemaps.org/attribution/) and status. The existence score for a business cannot certify a postcode. Upstream use of PAF by BrightQuery for UK entries remains **unknown**. Ask who supplied each address field, whether they verified or extracted it, and what permits reuse in a separate paid postcode index. Apply the answer only to the documented partitions.

Royal Mail distinguishes [cleansing from extraction](https://www.poweredbypaf.com/glossary/). [Part PAF](https://www.poweredbypaf.com/wp-content/uploads/2025/10/Full-and-Part-PAF-Table-2025.pdf) includes streets and post towns without premise numbers. Removing a house number cannot settle reuse rights. The same facts can also be derived independently from permitted inputs.

### Why OSM stays separate

OSM can expose roads, alternative spellings, buildings, entrances and addresses where mapped. Gaps and local practices vary. Charging for a service is compatible with ODbL. Public use of a substantial derivative database may require offering the affected database or qualifying changes or reconstruction material under share-alike terms. Software and independent databases have different treatment. Read [ODbL sections 4.3–4.6](https://opendatacommons.org/licenses/odbl/1-0/index.html), [OSMF comparisons](https://osmfoundation.org/wiki/Licence/Licence_and_Legal_FAQ) and [geocoding guidance](https://osmfoundation.org/wiki/Licence/Community_Guidelines/Geocoding_-_Guideline).

Use a separate QA workspace and credentials. Discrepancies may prompt independent research. A production correction requires separate permitted evidence and review. Do not feed OSM-derived edits, deletions, confidence labels, ranking weights, threshold tuning, candidate eligibility or suppression into the proprietary index. A table boundary alone proves nothing about independence. An independently downloadable ODbL edition would be a separate product decision with its own attribution and release process.

## Secondary evidence queue

Work on one source at a time after the gap report identifies a need. Store one observation per site and period. Discard personal names, contact details, house numbers and irrelevant address lines after permitted parsing. Respect suppression flags. Do not retain restricted original bytes without authority.

| Candidate | Test and failure mode |
|---|---|
| [Food Standards Agency](https://ratings.food.gov.uk/open-data) and [terms](https://ratings.food.gov.uk/terms-and-conditions) | Parse address lines 1–4 with postcode. Check third-party rights and closures. Businesses overrepresent high streets. |
| [DVSA MOT centres](https://www.data.gov.uk/dataset/87de9bf8-b936-44ff-89c4-f69f8f9bb9c1/mot-test-centres) and [public chargepoints](https://plugcharging.co.uk/open-data) | Target industrial and roadside sites. Do not promote an estate, parking entrance or connector name to a street. |
| [NHS ODS](https://digital.nhs.uk/services/organisation-data-service), [CQC](https://www.cqc.org.uk/about-us/transparency/using-cqc-data) and [Scottish GP sites](https://www.opendata.nhs.scot/dataset/gp-practice-contact-details-and-list-sizes) | Count a shared surgery once across services. Keep an independent review partition. |
| [Scottish gritting data](https://data.spatialhub.scot/dataset/gritting_routes-is) | Inspect distribution terms and explicit USRN/name pairs. Seasonal selection and repeated segments distort counts. |

Measure new correct answers, losses, disagreement, freshness, maintenance and cost. Deduplicate common origins. Never convert a count of businesses to a count of newly resolved postcodes.

## Implement the gate

- Version a policy record containing source and release scope, authorised columns and roles, territory, acquisition, retention, derivation, ranking, evaluation, public lookup, client retention and export permissions, exact terms URI and digest, copyright years, notice text, expiry or review date, reviewer and evidence ID. Do not grant unlimited bulk export by implication.
- Evaluate at intake, node reuse, dependency closure, verification, activation and restore. For each returned attribute retain the grant IDs of all influencing inputs. Include losers used in rankings, disagreements, reference dictionaries and models. Restrict both reads and writes in QA. A denied dependency fails a candidate even if its values disappear at projection.
- Generate a release notice from the exact product acknowledgements. [ONS](https://www.ons.gov.uk/methodology/geography/licences) provides separate postcode and UPRN wording. Use actual years and rightsholders. Keep accessible notices for paid and free integrations. Test that no required wording vanished during deduplication.
- Revoke or expire a grant by blocking affected builds and service access, finding every dependent release, disabling invalid rollback targets, removing access to affected caches and rebuilding from eligible sources. Retain only lawful audit metadata. Open a recorded incident if a prior release was exposed.

## Economic constraint

The historic Starter proposal was £5 per 5,000 calls. At the reviewed [solution-provider tariff](https://www.poweredbypaf.com/pricing-solutions-provider/) of £1.69 per 100 Part PAF transactions, 5,000 billable transactions would cost £84.50 before supply costs and VAT. This is a sensitivity example. A call need not be a billable transaction. Check the [current agreement](https://www.poweredbypaf.com/about-paf-licencing/), block rules per end user, minimums, reporting, caching and onward rights. Never assume area pricing and transaction licensing can be combined. No paid fallback runs on the free tier by accident.
