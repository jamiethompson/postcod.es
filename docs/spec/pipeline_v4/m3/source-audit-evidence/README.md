# Source audit evidence

These files support the [19 December 2026 native source audit](../source-audit.md).
[capture-manifest.json](capture-manifest.json) pins every retained evidence file
and records its local capture-file creation time in UTC.
They contain metadata, headers, mappings and digests only. No original source
record or national archive is committed. The reviewer records independent
checks in [M3 acceptance](../acceptance.md).

## Evidence groups

- `historical-schema.json`: original manifest identity, actual header bytes and
  read-only GeoPackage schema for the six historical sources. Full member
  SHA-256 values are explicitly labelled as inherited from the independently
  verified [M0 record](../../m0/evidence/national-integrity.json); this audit did
  not repeat that 26.8 GB read.
- `historical-*-roster.json`: original ZIP member names, sizes and CRCs. A CRC is
  archive metadata, not a new whole-file verification.
- `historical-native-metadata.json`: original sidecars/header text and ZIP
  timestamps. A ZIP timestamp is not an authoritative release identifier.
- `<OS-product>-product.json` and `*-downloads.json`: exact official product and
  download-list responses. The product response supplies the release version;
  an archive's generic filename does not.
- `LIDS-*-schema.json`, `OpenNames-opname_csv_gb-schema.json`: ranged archive
  directory, selected native headers and small version/licence documents.
  `range_reads` records byte intervals and SHA-256 of each returned interval.
  Signed redirects are excluded. These are not complete archive checksums.
- `OpenNames-current-tile-shape.json`: sanitized sample shape/BOM/headerless
  observations. It deliberately contains no source row or identifier.
- `ONSPD-current-*` and `NSUL-current-*`: official dated ArcGIS item metadata,
  central-directory roster, explicitly selected permitted headers, and dated
  guide hashes. No BT member or national mixed ONSPD CSV was opened.
- `OpenUSRN-current-gpkg-schema.json` and `OpenRoads-current-gpkg-schema.json`:
  complete temporary OS archive checksums and metadata-only SQL output. The
  archive and extracted member are deleted after inspection.
- The earlier `OpenUSRN-...-schema.json` / `OpenRoads-...-schema.json` prefix
  reports document why limited ranges could not supply their SQLite metadata.
  Their `schema_error` is an incomplete sparse inspection, not evidence that
  the publisher's intact GeoPackage is corrupt.
- `publisher-guides.json`: URLs attempted for body-digest capture. Direct
  requests failed; guide semantics were read through the browser tool.
  No raw-body hash is claimed for these mutable web pages. Dated ONS embedded
  guide hashes and OS delivered metadata hashes are recorded separately.

## Reproduction

The preserved source data stay outside Git. All reads must use permitted copies;
this evidence is not a grant to acquire or retain additional records.

The historical capture uses Python's `zipfile.ZipFile.infolist()`, a bounded
binary `readline(65536)` for each manifest CSV, and `sqlite3.connect()` with
`mode=ro&immutable=1` for GeoPackages. The only SQL is:

```sql
SELECT * FROM gpkg_contents;
SELECT * FROM gpkg_geometry_columns;
SELECT * FROM gpkg_spatial_ref_sys;
PRAGMA table_info("<declared layer>");
```

For CSV, hash the exact header bytes including BOM and CRLF before decoding with
`utf-8-sig`, then parse through `csv.reader`. Do not confuse this header digest
with the full source digest in M0. For an ODT guide, inspect `content.xml` inside
the ZIP and retain the guide's original byte hash; no address records are needed.

The retained [archive helper](inspect_archive_metadata.py) reproduces the two
OS CSV inspections from the pinned listing JSON files. It resolves the official
stable download URL privately and requires exact HTTP range responses. It
retains only archive/header/metadata output. Execute explicitly after reviewing
current terms and the requested release:

```sh
python3 docs/spec/pipeline_v4/m3/source-audit-evidence/inspect_archive_metadata.py --output-dir audit-replay/csv
```

Both helpers require an explicit fresh `--output-dir`, refuse an existing path
before making any network request, and create report files exclusively. Choose a
new directory for every attempt, including after an interrupted run. Listing
inputs are still read from this pinned capture directory; replay reports go only
to the separate destination. Neither helper modifies these captures or
`capture-manifest.json`. Keep replay output outside Git and compare it explicitly;
retrieval dates and timings can legitimately differ.

Do not silently replace pinned evidence when a mutable URL now resolves to a
later release. Compare the current official listing first. The range helper
requires the pinned archive length; full archive identity remains unverified
for range-only reports even when all requested intervals match.

The [GeoPackage helper](inspect_geopackage_metadata.py) is a separate explicit
operation because metadata pages required the complete compressed file. It
requires at least 6 GB temporary free space, verifies publisher MD5/length,
computes SHA-256, extracts only the package and small documents to its own
TemporaryDirectory, and executes the metadata SQL above. It does not query
feature tables. A Windows-1252 metadata licence file is decoded separately from
the GeoPackage's encoding; no source CSV encoding is inferred from it.

```sh
python3 docs/spec/pipeline_v4/m3/source-audit-evidence/inspect_geopackage_metadata.py OpenUSRN --output-dir audit-replay/open-usrn
python3 docs/spec/pipeline_v4/m3/source-audit-evidence/inspect_geopackage_metadata.py OpenRoads --output-dir audit-replay/open-roads
```

This is a one-off evidence collector, not a general ingestion framework or
production adapter. Source adapters must validate complete locked inputs and
perform their own typed, rights-aware intake and reconciliation. The audit
scripts are not run in CI and no live download is part of fixture acceptance.
