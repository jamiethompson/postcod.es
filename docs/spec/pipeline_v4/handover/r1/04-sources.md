# 04 · Acquire and validate the GB inputs

[Start](README.md) · [Rights](03-rights.md) · [Data model](05-model.md) · [Matching](06-matching.md) · [Territories](07-territories.md) · [Frozen inventory](13-inventory.md)

**Goal.** Turn one pinned release of each permitted source into deterministic, typed inputs. A developer must be able to reproduce the build with the network disconnected once the source files and dependencies are available. Start with synthetic fixtures. The national datasets are external prerequisites.

## 1. Decide what to fetch

Use the [frozen inventory](13-inventory.md) for historical comparisons. For a fresh `gb_open` build, select dated releases from the following list. The cadences are discovery hints as of 18 December 2026. Verify the actual coverage date, release ID and corrections before each refresh.

| Source and discovery link | Preferred delivery | Role | Refresh guide |
| --- | --- | --- | --- |
| [ONS Postcode Directory, November 2026 example](https://www.data.gov.uk/dataset/acd8f655-875d-4ea0-87da-75a255e9ad8b/ons-postcode-directory-november-2026) | ONSPD CSV, one complete set | Directory and dates, permitted territories only | Quarterly |
| [National Statistics UPRN Lookup, September 2026 example](https://www.data.gov.uk/dataset/2845832d-4bd5-4bfd-ac38-ef97da42c256/national-statistics-uprn-lookup-september-2026-epoch-128) | NSUL CSV, all GB parts for one epoch | Property to postcode | Quarterly |
| [OS Open Linked Identifiers](https://www.ordnancesurvey.co.uk/products/os-open-linked-identifiers) | `LIDS` CSV plus version JSON | 10 and 11 in baseline, 8 and 12 together in the pilot | Six weeks |
| [OS Open USRN](https://www.ordnancesurvey.co.uk/products/os-open-usrn) | `OpenUSRN` GeoPackage | Street identifiers and types | Monthly |
| [OS Open Names](https://www.ordnancesurvey.co.uk/products/os-open-names) | `OpenNames` CSV tiles plus headers | Road names and geographic place | Quarterly |
| [OS Open Roads](https://www.ordnancesurvey.co.uk/products/os-open-roads) | `OpenRoads` GeoPackage | Road names and geometry | Six months |
| [OS Open UPRN](https://www.ordnancesurvey.co.uk/products/os-open-uprn) | `OpenUPRN` CSV | Optional point experiment or V3 replay | Six weeks |
| [Code-Point Open](https://www.ordnancesurvey.co.uk/products/code-point-open) | GB postcode points | Optional check on current codes and coordinates | Quarterly |

Use the ONS directory for current and terminated codes. A point release can help investigate missing links. It supplies no street assignment. Keep `OS Open UPRN` out of routine matching until a tested consumer uses its coordinates. The property identifiers required for the main join already come from NSUL and LIDS.

## 2. Fetch once and freeze

1. Apply the [rights policy](03-rights.md) **before acquisition**. Use only permitted resources. Prefer distributions already split by area and skip BT. Where a publisher supplies a mixed archive, follow the approved intake and retention policy. If permission to handle that archive is unresolved, use a cleared extract or fixtures. No purchases, new accounts, requests to providers or changes to upstream records are required by this chapter.
2. On the [ONS Open Geography Portal](https://geoportal.statistics.gov.uk/), locate the release by exact product name, coverage and date. Verify publisher, version suffix and epoch. Choose the file download with its user guide. Save the item ID and release metadata. A paginated map service, a latest pointer, NSPL and ONSUD each need separate handling. Never substitute one silently.
3. For OS, list each product's [available downloads](https://docs.os.uk/os-apis/accessing-os-apis/os-downloads-api/technical-specification/download-an-opendata-product). Select GB coverage and the recorded format. Resolve every required file from that listing and record the version metadata. This read-only example lists files without downloading the national archive.

   ```bash
   curl --fail --silent --show-error --location --retry 3 \
     'https://api.os.uk/downloads/v1/products/LIDS/downloads?area=GB&format=CSV'
   ```

4. Process sources sequentially for the reference run. Fetch to private temporary storage, check HTTP status, actual file format, completeness, publisher checksum when supplied, and disk space before extraction. Reject unsafe paths, symlinks, duplicate members and excessive decompressed size. Preserve originals read-only where allowed. Compute SHA-256 and byte counts for the archive and every selected member. Exclude temporary signed URLs and credentials from logs and manifests.
5. Pin source, role, version, coverage date, retrieval UTC, stable origin, licence evidence, archive and member identities, parser revision, encoding, header mapping, layer and CRS where relevant. Store paths relative to the configured data root. Track file identity **and** original record position. Row 1 occurs in every part. For a GeoPackage preserve the layer and original feature key within that snapshot. The [data model](05-model.md) defines persistence.
6. Replays verify the pinned files and run offline. Unexpected bytes for a known version require a new reviewed manifest. A missing historical file makes that comparison unavailable. Keep work moving with fixtures and label any new-release comparison separately.

## 3. Define the reader contracts

Field names below describe specific documented formats and mappings used in `pipeline/config/source_schema.yaml`. Inspect the delivered headers and guide. Approve an explicit adapter per format and release family. Compute alias lists once per schema. Fail a required input on missing or ambiguous fields, duplicate canonical column names, incompatible types or undeclared CRS. Report extra columns and review changes before accepting a new schema.

Read CSV with its documented encoding and quoting. Handle any byte order mark once. Count logical records, including those spanning lines. Preserve source text, leading zeroes, apostrophes, accents and language tags. Read identifiers as text first. Validate decimal UPRNs and USRNs before converting to 64-bit integers. Preserve original forms for traceability. Keep TOIDs and GUIDs in separate text namespaces. Distinguish an absent field, a blank cell and an invalid value.

### ONSPD

| Source | Normalised handling |
| --- | --- |
| `pcds` | Derive `postcode_norm` and display form. Check any `pcd` and `pcd2` equivalents agree. Quarantine discrepancies. |
| `dointr`, `doterm` | Parse valid year-month values per guide. Blank termination means `active`, a valid termination means `terminated`. Reject malformed dates or reversal. Require the termination column. |
| Country field | V3 maps `ctry25cd`. The 2026 hosted delivery used `ctry26cd`. Confirm the downloaded CSV independently. Require the approved country field for its vintage. |
| `east1m`, `north1m` or documented `oseast1m`, `osnrth1m` | Treat as a pair. Assign British National Grid only to confirmed GB points. Preserve grid quality where available. |
| `lat`, `long` | Apply the release's missing-value rules, including latitude `99.999999`. Remove invalid pairs. Longitude zero alone is valid. |
| Positional quality and user type | Map documented columns such as `osgrdind` and `usertype` to the release's code list. Retain the raw codes. |

Route `E92000001 → ENG`, `W92000004 → WLS`, `S92000003 → SCT`. Exclude any BT prefix **or** `N92000002` before commercial staging. Route island and special cases through [territory rules](07-territories.md). An unknown country never defaults to GB. Reconcile duplicate normalised keys and historical reuse before assigning current street evidence.

The [ONS guide, pages 32–33 and 43–44](https://www.ons.gov.uk/file?uri=%2Faboutus%2Ftransparencyandgovernance%2Ffreedomofinformationfoi%2Fukpostcodesandcorrespondinglocalauthorityfebruary2025%2Fonspduserguidefeb2025.pdf) illustrates coordinate handling. Under that code list, quality 5 is imputed, 6 a sector mean, 8 historic and 9 missing. Exclude these and unknown quality from automatic spatial fallback by default. Check the chosen release's definitions.

### NSUL

Read each expected part once. V3 uses `UPRN` and `PCDS`. Check the release guide for both. Project only required columns plus provenance. Keep distinct valid property and postcode pairs with links to their source records. Report conflicting current postcodes for a property separately. Exclude unresolved conflicts from automatic support. [ONS removes postcodes missing from Code-Point Open](https://www.ons.gov.uk/aboutus/transparencyandgovernance/freedomofinformationfoi/inclusionofpostcodesintheonsudandnsulproducts). A blank postcode is an expected gap. Record the AddressBase epoch and underlying postcode vintage when known.

### LIDS

Dispatch by the declared [relationship file](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/product-structure). Validate [columns and direction](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/linked-identifier-data-csv-attributes) against the file role. Preserve `RELATIONSHIP_ID`, available version numbers and dates, and `CONFIDENCE`. The confidence value describes version alignment.

| File stem | `IDENTIFIER_1` | `IDENTIFIER_2` | Constraint |
| --- | --- | --- | --- |
| [BLPU_UPRN_Street_USRN_11](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/blpu_uprn_street_usrn_11) | Property UPRN | Street USRN | Includes provisional and historical properties. Require current corroboration. |
| [Road_TOID_Street_USRN_10](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/road_toid_street_usrn_10) | Whole road TOID | Street USRN | Uses shared road segments. |
| [RoadLink_TOID_Street_USRN_8](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/roadlink_toid_street_usrn_8) | MasterMap segment TOID | Street USRN | Streets lacking matched segments are absent. |
| [ORRoadLink_GUID_RoadLink_TOID_12](https://docs.os.uk/os-downloads/products/buildings-and-infrastructure-portfolio/os-open-linked-identifiers/os-open-linked-identifiers-technical-specification/orroadlink_guid_roadlink_toid_12) | Open Roads segment GUID | MasterMap segment TOID | Join 8's first column to 12's second, then 12's first to Open Roads `id`. |

Report join rates and duplicate edges by role. A swapped pair of numeric columns can pass numeric validation. Check known fixtures and the overlap with the corresponding identifier tables. Relationships 8 and 10 share underlying evidence. Count each property once per candidate.

### OS Open Names

Read the [delivered header](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-getting-started-guide/obtaining-os-open-names-data) and CSV data tiles in deterministic relative-path order. Test for header rows explicitly. Avoid losing the first feature of each headerless tile. For V3 replay, preserve the original combined CSV and row order.

- Route by [feature type](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-names/os-open-names-technical-specification/feature-type/namedplace). Keep `ID`, `TYPE`, `LOCAL_TYPE`, `NAME1`, `NAME2`, language fields, `RELATED_SPATIAL_OBJECT`, `POSTCODE_DISTRICT` and point coordinates.
- For postcode features use `NAME1` for the full postcode and check against `ID`. Keep `POPULATED_PLACE`, district, county or unitary authority, region, country and their available URI/type fields. Keep place distinct from postal town.
- Whole roads can carry a road TOID in `ID`. A road section can carry a transient feature key. Validate its parent reference before joining. A district alone cannot establish a full postcode. Keep unrelated feature families outside street evidence.

### GeoPackages and optional enrichment

Inspect each local package with `ogrinfo -ro -so "$GPKG" "$LAYER"` using the manifest values. Read geometry with a GeoPackage-aware driver. Check the declared geometry column, type, EPSG code, bounds and empty geometries before conversion. Use EPSG:27700 for GB metre distances. Reject a mislabelled CRS. Record any justified transformation and software versions.

- [Open USRN](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-usrn/os-open-usrn-technical-specification/feature-type/os-open-usrn) used layer `openUSRN` in V3. Read `usrn` and `street_type`. Its geometry is MultiLineString. Ignore the transient integer `id`. Street name and status are optional extensions.
- [Open Roads](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/geopackage-overview/roadlink) used `road_link`. Read `id`, `road_name_toid`, `name_1`, `name_2`, both language fields, road classification number and line geometry. The [segment GUID can change](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/feature-types/roadlink). Check compatibility with relationship 12 each release. Preserve unnamed segments separately. Expect no direct postcode or USRN field.
- [Open UPRN](https://docs.os.uk/os-downloads/products/addresses-and-names-portfolio/os-open-uprn/os-open-uprn-technical-specification/feature-type/os-open-uprn) supplies `UPRN`, `X_COORDINATE` and `Y_COORDINATE` in the GB grid. Its geographic coordinates use ETRS89.
- For an approved England pilot, use [Street Manager open API events](https://www.gov.uk/guidance/find-and-use-roadworks-data) under the [specific commercial exception](https://department-for-transport-streetmanager.github.io/street-manager-docs/terms) and [catalogue terms](https://findtransportdata.dft.gov.uk/dataset/roadworks-service-api-street-manager). Keep event key, date, `usrn` and `street_name`. Collapse repeated works by street and name. Leave disabled without a permitted snapshot.

## 4. Hand over to matching

For each file reconcile input rows against accepted, rejected and deliberately excluded rows. Reconcile accepted rows separately against distinct outputs and duplicate contributions. Emit counts of missing keys, geometry failures, conflicts and unmatched identifiers. Fail an empty mandatory source, schema mismatch, absent required part or unexplained reconciliation difference. Restrict any diagnostics to data permitted by policy.

Capture the [ONS acknowledgements](https://www.ons.gov.uk/methodology/geography/licences) for ONS, OS and Royal Mail, adding GeoPlace for UPRN products. Preserve the [OS OpenData](https://www.ordnancesurvey.co.uk/products/open-data) product notices, applicable years and licence links. Bind these to the actual selected releases. Run the [rights check](03-rights.md) before [matching](06-matching.md) and again before publication.
