# M3 native source audit

Audit date: 19 December 2026. Owner: Pip. Independent reviewer: Quinn.
Related: [prerequisite #36](https://github.com/jamiethompson/postcod.es/issues/36),
[Kevin's M3 review](https://github.com/jamiethompson/postcod.es/issues/19#issuecomment-7866848822),
[M3](README.md), [preserved inventory](../handover/r1/13-inventory.md).

This audit establishes downloadable source formats for synthetic native-format
fixtures and adapters. It is not an ingestion run, a national coverage
certificate, a new source grant or a release approval. The application remains
preproduction. The M0 original files and evidence are unchanged.

## Method and permission boundary

Historical manifests identify the inputs actually used in February 2026, which
include older releases. [M0](../m0/evidence/national-integrity.json) already
verified the full original member digests. This audit reads only their CSV
headers, ZIP central directories, small version/header documents and SQLite
schema/GeoPackage metadata. A combined local Open Names file is distinguished
from its original native tiles.

Current OS product/version and download listings were fetched from the official
Downloads API. HTTP byte ranges inspected LIDS and Open Names metadata and
headers; the large CSV archives were not downloaded. The initial API redirect
ignored Range, so the helper resolves the redirect first, then requires an exact
206/Content-Range response. Temporary redirect URLs are never persisted.
Current ONS item metadata identified the dated CSV collections. Only seven
explicit non-BT ONSPD area-member headers, all eleven GB NSUL member headers and
their public guides were read. Neither the BT member nor the mixed UK ONSPD CSV
was opened. Central-directory filenames are package metadata, not postcode
records or counts of live codes.

The [ONS licence page](https://www.ons.gov.uk/methodology/geography/licences)
permits the relevant non-BT postcode/UPRN information under OGL with its required
credits; it expressly treats commercial BT use separately. Current OS package
licence notices and their hashes are retained with the schema reports. This
bounded inspection does not replace the V4 grant checks for actual acquisition,
retention, derivation or publication. No source records are committed. Bounded permitted OS record samples were
also inspected in memory: Quinn checked 32 LIDS records per role, and Pip
checked the first Open Names tile record. Only structural observations, never
record values or identifiers, are retained. See the [independent acceptance
record](acceptance.md).

Current GeoPackage SQLite metadata could not be read from a sparse file holding
only its first 4 MiB: required schema pages lie outside that prefix. For these
open products only, Alex approved temporary full archive acquisition under #36.
The archive's publisher MD5, byte count and a new SHA-256 are verified; the
GeoPackage is extracted and hashed, queried read-only for metadata only, then
both temporary copies are deleted. No feature table scan or national build is
performed. Open Roads needed a second full transfer after the first inspection failed to
decode its Windows-1252 licence text as UTF-8 before writing the report; both
attempts cleaned their own temporary files, and the final report records the
total transferred bytes. MD5 here checks the publisher's transfer checksum; SHA-256 supplies
the retained content identity.

Evidence files are under [source-audit-evidence](source-audit-evidence/README.md).
Raw headers include their exact byte digest, BOM and line ending; JSON arrays
preserve column order. Complete archive integrity is proved only where the
whole archive was checked. A ranged header inspection does not prove that every
row in the source is valid or that the full archive matches its published hash.

## Comparison and implementation gates

“Unchanged” below applies only to the inspected schema property. It never means
that source values, releases or national outputs are unchanged. Source grants,
per-record validation and complete selected-member reconciliation remain
mandatory in implementation.

| Source | February input / actual evidence | Current publisher delivery | Comparison | Adapter gate |
| --- | --- | --- | --- | --- |
| ONSPD | November 2025; national CSV header, 53 columns | November 2026 CSV collection, item `c30935856807445cb57da840abf54b29`; seven non-BT area headers, 55 columns | **Changed:** annual geography fields including `ctry25cd` → `ctry26cd`; appended `oac21ind`, `imd25ind`. Core postcode/date/coordinate/quality names unchanged. | **GO, pinned 2026 schema:** independently reviewed. Support this family with selected-member rights and per-record validation. |
| NSUL | July 2025, AddressBase epoch 119; all eleven regional files, 29 columns | September 2026, epoch 128, item `03c840334eb3496a97574abe1f86af10`; all eleven headers, 29 columns | **Changed:** filename gains epoch; many historical lower-case geography names become upper case; geography vintages advance. `UPRN`, `PCDS`, `GRIDGB1E`, `GRIDGB1N`, `OA21CD`, `NPARK16CD` retain their spelling. Member region roster unchanged. | **GO, pinned epoch 128 schema and member roster:** independently reviewed. Blank postcodes and conflicting assignments still require explicit handling. |
| OS Open Linked Identifiers | February 2026 role 10/11 CSVs plus version JSON; local alias `lids_2026_02` | December 2026, product epoch 57; role 11 derives from AddressBase epoch 132 | **Unchanged:** both exact eight-column header byte streams. **Changed:** release/source epochs and data identities. Delivered key is `CORRELATION_ID`, not the guide's `RELATIONSHIP_ID`. | **GO, pinned December roles 10/11:** independently reviewed. Check direction against version JSON and correlation-key structure; currentness is separate. |
| OS Open Names | Local alias `opname_gb_202602`; original archive contains January 2026 tile timestamps and an unchanged 2015 header document; combined CSV is a local transformation | Product API version `2026-10`; CSV ZIP with 819 data tiles and separate header | **Unchanged:** 34-column header and tile-name roster. **Unverified:** authoritative historical publisher version, because the old archive has no version JSON and the local alias is not proof. | **GO, pinned October native tiles:** independently reviewed, including first-record BOM/headerless shape. Historical release remains unverified; no combined-file compatibility layer required. |
| OS Open USRN | February 2026 GeoPackage/version JSON | December 2026 GeoPackage/version JSON | **Unchanged:** layer/columns, `GEOMETRY` declaration, CRS 27700, optional Z/M declaration. **Changed:** version and file bytes. Guide's conceptual MultiLineString does not equal the package's declared type. | **GO, pinned December declared schema:** independently reviewed; actual row geometry families remain unverified and require validation. No native street name/status fields exist. |
| OS Open Roads | Local alias `oproad_gb_202510`; original package `last_change`/ZIP timestamps October 2025 | Product API version `2026-10`; GeoPackage | **Unchanged:** all three layers, geometry declarations and column definitions match the historical package; 22 road-link columns, no direct USRN or postcode. **Changed:** version and file bytes. | **GO, pinned October declared road-link schema:** independently reviewed; validate actual feature geometry and preserve whole-road versus segment identities. |

The current OS API metadata gives explicit product versions. ONS's dated item
and guide identify its release; a catalogue update date is not the source epoch.
No latest pointer, hosted feature service, NSPL or ONSUD is silently substituted.

## ONSPD CSV contract

Evidence: [historical schema](source-audit-evidence/historical-schema.json),
[current item](source-audit-evidence/ONSPD-current-item.json),
[current roster](source-audit-evidence/ONSPD-current-roster.json),
[current headers and guide hashes](source-audit-evidence/ONSPD-current-schema.json).
The current ODT guide's SHA-256 is
`77916b88ae9966c0cef41379e3e7edafc2240849a490397defa42791432c74b6`;
Annex A is the record specification. The downloadable header was checked directly,
not inferred from the hosted table mentioned by the handover.

| Native 2026 field | Adapter meaning and fixture obligation |
| --- | --- |
| `pcd7`, `pcd8`, `pcds` | Three presentations of one unit postcode; compare normalised keys. Preserve `postcode_norm` versus display `postcode`. Do not invent `pcd`/`pcd2` aliases. |
| `dointr`, `doterm` | Calendar-valid `YYYYMM`, representing the most recent occurrence. Blank termination means live. Test missing termination column, invalid month, reversed dates and re-use; fail/quarantine explicitly. |
| `ctry26cd` | Country code. `E92000001`, `W92000004`, `S92000003` map to ENG/WLS/SCT; blank is unknown. The guide distinguishes `N92000002`, `L93000001`, `M83000003`. Enforce both BT-prefix and NI-country exclusion before source payload retention. Apply C0 island/special rules; no default to GB. |
| `east1m`, `north1m` | Paired metre coordinates; GB uses British National Grid, NI uses Irish National Grid. Islands may be blank. No point from half a pair or unconfirmed territory. |
| `gridind` | Quality codes 1–6, 8, 9. Code 9 means unavailable; 5 imputed, 6 sector mean, 8 historic. C0's spatial gate remains stricter than mere coordinate presence. Unknown quality is explicit. |
| `usrtypind` | `0` small user, `1` large user; neither alone proves a PO box. |
| `lat`, `long` | WGS84 decimal degrees. Guide's unavailable pair is latitude `99.999999`, longitude `0.000000`, including islands and missing-grid rows. Null the pair with a reason; zero longitude alone is valid. |

The exact 55-name header is pinned in evidence. Compared with November 2025,
`cty`, `ced`, `lad`, `wd`, `parncp`, `ctry`, `rgn`, `sicbl`, `bua`, `cal` and
`icb` columns change their year suffix; `oac21ind` and `imd25ind` are added.
Treat this as a new current schema, with an explicit regression showing that the
old header is rejected by the current reader. Backwards compatibility has no
current consumer.

The seven inspected area headers (AB, CF, EH, GY, IM, JE, LN) are byte-identical:
SHA-256 `c43089d8d029f3a630bb4fc694219dbb65919268f11727c36e07506da82e1b9d`.
This is a schema sample, not proof that all permitted area files are internally
valid. An actual ingest must validate every selected member against its lock and
expected header. Restricted and optional selections require their own decisions.

## NSUL CSV contract

Evidence: [historical schema](source-audit-evidence/historical-schema.json),
[current item](source-audit-evidence/NSUL-current-item.json),
[full current roster](source-audit-evidence/NSUL-current-roster.json),
[eleven current headers and guide hashes](source-audit-evidence/NSUL-current-schema.json).
The current guide ODT SHA-256 is
`bfd5605fec12dc937ab04152a1434afa4d982f82a1ae2f8abf5999d5ed56ae4a`.
Annex A specifies records; Annex B specifies member names.

Current native data members are `Data/NSUL_E128_SEP_2026_<region>.csv` for exactly
`EE, EM, LN, NE, NW, SC, SE, SW, WA, WM, YH`. Their 29-column raw header digest is
`0599c37e9099d92522ae18fa400ef57071031d23c1f766a6b5f83a847b72697b` for every member.
Current headers carry a UTF-8 BOM and CRLF; historical NSUL headers have no
BOM and use mixed case for geography columns. The archive's lookup documents
are not additional input data members.

`UPRN` is a positive decimal identifier (guide range up to 999999999999),
`PCDS` is the display-form postcode or blank. Blank means not present in the
underlying Code-Point Open vintage; it is not an invalid postcode nor permission
to manufacture one. Retain the appropriate explicit missing-data state and
counts. `CTRY26CD` is available as territory evidence; `GRIDGB1E`/`GRIDGB1N` are
not silently made mandatory for the property-to-postcode join.

The July 2025 guide identifies AddressBase epoch 119, OS release 12 June 2025,
and Code-Point Open November 2024. September 2026 identifies epoch 128,
OS release 25 June 2026, and Code-Point Open May 2026. These three dates describe
different things. Do not infer a single source date from the ZIP filename.

Fixtures must prove the complete selected member roster, member-plus-logical-row
identity (row 1 exists in each member), missing/duplicate/unexpected members,
blank postcode handling, cross-member exact duplicates and conflicting UPRN
assignments, stable ordering, restart and content mutation detection. Duplicate
relationships may contribute provenance, never additional property support.

## LIDS roles 10 and 11 contract

Evidence: [historical metadata](source-audit-evidence/historical-native-metadata.json),
[current listing](source-audit-evidence/LIDS-downloads.json),
[role 10](source-audit-evidence/LIDS-lids-2026-12_csv_Road-TOID-Street-USRN-10-schema.json),
[role 11](source-audit-evidence/LIDS-lids-2026-12_csv_BLPU-UPRN-Street-USRN-11-schema.json).
Both eight-column CSV headers are UTF-8 BOM followed by the same CRLF line:

```text
CORRELATION_ID,IDENTIFIER_1,VERSION_NUMBER_1,VERSION_DATE_1,IDENTIFIER_2,VERSION_NUMBER_2,VERSION_DATE_2,CONFIDENCE
```

Raw header SHA-256, old and current:
`7d5112be480e0e400ca26c99406b4291a185eb45ccd7577b61b7cf331c2e5415`.
The [general attributes guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/linked-identifier-data-csv-attributes)
currently calls the key `RELATIONSHIP_ID`; the delivered key is authoritative for
this adapter. Translate it once to the project's chosen descriptive name.
Do not require a nonexistent field or accept both by speculative aliasing.

| Member stem | Identifier 1 | Identifier 2 | Current version evidence |
| --- | --- | --- | --- |
| `Road_TOID_Street_USRN_10` | Whole-road TOID | USRN | Product epoch 57; both sources OS MasterMap Highways Network – Roads, December 2026; feature types Road and Street |
| `BLPU_UPRN_Street_USRN_11` | UPRN | USRN | Product epoch 57; both sources AddressBase Premium epoch 132, December 2026; feature types BLPU and Street |

The [role 10 guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/road_toid_street_usrn_10)
and [role 11 guide](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/blpu_uprn_street_usrn_11)
define confidence as version alignment, not matching probability. Both roles
pin the literal `Version information is correct`; the other values in the
general guide are not automatically admitted for these two roles. Role 11 may
include live, provisional and historic BLPUs; it does not independently certify
current postcode membership.

Quinn's independent bounded samples confirm correlation keys shaped as
`Road_<identifier_1>_Street_<identifier_2>_10` and
`BLPU_<identifier_1>_Street_<identifier_2>_11`. Use these plus declared role/version
metadata to detect numeric identifier reversal. VERSION_DATE values in the
sample are 14-digit calendar datetimes, not ISO strings; blank version numbers
are legitimate. Do not require exactly eight USRN digits: the current samples
include shorter decimal identifiers. Test role/key mismatch, reversed numeric
identifiers, malformed dates and duplicate pairs without support inflation.

## Open Names CSV tile contract

Evidence: [current product version](source-audit-evidence/OpenNames-product.json),
[header and complete roster](source-audit-evidence/OpenNames-opname_csv_gb-schema.json),
[bounded tile shape](source-audit-evidence/OpenNames-current-tile-shape.json),
[historical native header](source-audit-evidence/historical-native-metadata.json).

The current `2026-10` delivery uses `Data/<tile>.csv` and
`Doc/OS_Open_Names_Header.csv`. There are 819 data tiles. The header is 34 columns;
the source evidence contains their exact names/order. It includes `ID`,
`NAMES_URI`, `NAME1`, `NAME1_LANG`, `NAME2`, `NAME2_LANG`, `TYPE`, `LOCAL_TYPE`,
`GEOMETRY_X`, `GEOMETRY_Y`, `POSTCODE_DISTRICT`, `COUNTRY` and
`RELATED_SPATIAL_OBJECT`, plus geographic context fields. There is no `postcode`
or `usrn` column.

The inspected tile begins with UTF-8 BOM and a data record, not the header;
its first record has 34 fields. The separate native header also has a UTF-8 BOM and CRLF. Strip a
BOM once per member, apply the pinned separate header and preserve the first
record. The historical combined CSV already prepends the header: that local
transformation is not the native distribution contract.

For `LOCAL_TYPE=Postcode`, the full postcode is the relevant name value; for
roads, `POSTCODE_DISTRICT` is an outward district. Keep these fields distinct.
Exclude BT from either postcode-bearing location before retaining values. Keep
supplier IDs, road TOIDs and road segment GUIDs separate. `RELATED_SPATIAL_OBJECT`
is the linkage field, not an invented direct USRN. Preserve names and language
tags; synthetic fixtures need apostrophes, non-ASCII text, quoted commas, blank
optional fields and logical records spanning physical lines. Validate points
and declared GB metre semantics separately from names.

The historical native tile has a January 2026 ZIP timestamp, while the manifest
calls its combined derivative `opname_gb_202602`. No retained publisher-version
receipt proves a February publication; that historical version label remains
unverified. The native header/roster comparison is still directly evidenced. Open Roads
also has no retained historical publisher-version receipt; its October 2025
manifest label agrees with original package timestamps, but this is weaker
release evidence than a publisher sidecar. Both old-file content identities
remain pinned by M0.

## GeoPackage contracts

Both readers must use a GeoPackage-aware geometry decoder and validate SQLite
schema, selected layer, primary feature key, geometry column and declared SRS.
The original feature key is provenance within the exact member snapshot, not a
cross-release identity. A required metadata row that is absent, duplicate or
contradictory fails intake. Metadata bounds describe the publisher package, not
a completeness proof or permission to infer territory.

### OS Open USRN

[Current full-file metadata evidence](source-audit-evidence/OpenUSRN-current-gpkg-schema.json)
confirms layer `openUSRN`, geometry column `geometry`, SRS 27700, geometry type
`GEOMETRY`, Z=2/M=2 (optional). Columns in order are `id INTEGER` (primary key),
`geometry GEOMETRY`, `usrn INTEGER`, `street_type TEXT(35)`. This matches the
historical declarations. There is no native `street_name` or `street_status`.

The [feature guide](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-usrn/os-open-usrn-technical-specification/feature-type/os-open-usrn)
describes aggregated MultiLineString geometry and a nonpersistent `id`.
Do not reject the actual package merely because its metadata declares the
broader `GEOMETRY`; validate each consumed geometry against the supported line
family and explicit dimensional policy. A table declaration does not prove that
all its rows have a particular WKB type. Geometry row-family inspection remains
outside this metadata-only audit; implement and test rejection explicitly.

### OS Open Roads

[Current full-file metadata evidence](source-audit-evidence/OpenRoads-current-gpkg-schema.json)
confirms the same three layers and column definitions as the historical package.
`road_link` has `fid` as feature key, `geometry` as LineString/SRS 27700, segment `id`,
whole-road `road_name_toid`, `name_1`, `name_1_lang`, `name_2`, `name_2_lang`, and
`road_classification_number`. No direct postcode or USRN exists. `road_node` and `motorway_junction` are
separate Point layers; they must not be silently imported as road links. All
three declare SRS 27700 and Z=0/M=0. The road-link schema has exactly 22 columns
listed in the evidence. The current
[publisher field mapping](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/geopackage-overview/roadlink)
also contains no such fields. Preserve unnamed segments and never promote route
numbers to verified names or use a segment GUID as a whole-road TOID.

## Remaining limits and acceptance

- Quinn independently reviewed all six pinned source-contract gates; see the
  [acceptance record](acceptance.md#independent-six-source-audit-review--19-december-2026)
  for exact evidence, independently repeated checks and remaining limits. These
  gates permit implementation with invented fixtures, not real-data admission.
- Historical publisher-version identity for Open Names is unverified, despite
  directly available native schema bytes. No compatibility feature depends on
  filling this gap.
- Header/metadata validation is not an audit of every source record. Native
  adapters must fail safely on later malformed rows, duplicate keys, geometry
  inconsistencies, territory/grant disagreements and changing input bytes.
- The audit does not prove completeness of a restricted ONS collection or allow
  BT retention. Any real acquisition needs a selected-member rights decision.
- No row or national archive is added to Git. No original input was rewritten.
  The current grants, reproducibility, provenance and recovery gates continue to
  apply. Native fixtures may use invented records only within these verified
  formats, labelled synthetic and pinned to this audit.
