# Native Open USRN and Open Roads GeoPackage readers

Every decoded point must fall within the inclusive supported [OS national-grid
delivery extent](https://github.com/OrdnanceSurvey/OS-British-National-Grids):
easting 0–700000 m and northing 0–1300000 m. The check uses decoded geometry
bounds even when no wrapper envelope is present. It rejects impossible delivery
values without treating numerical bounds as country/land containment or the
mathematical projection's full domain.

Owner: Grace. Delivery: [issue #45](https://github.com/jamiethompson/postcod.es/issues/45).
Contracts: [source audit](source-audit.md),
[Open USRN package metadata](source-audit-evidence/OpenUSRN-current-gpkg-schema.json),
[Open Roads package metadata](source-audit-evidence/OpenRoads-current-gpkg-schema.json).
Implementation: `pipeline/src/pipeline/v4/adapters/native_geopackage.py`.

These are standalone bounded decoders. They do not acquire data, grant rights,
authenticate a release, establish national compatibility or admit registry rows.
Native intake integration, source identity reconciliation and independent
acceptance remain separate gates. No original feature records were scanned or
copied to develop these readers; all test features are invented.

## Exact source declarations

| Source | Supported member / selected layer | Native feature key | Declared geometry |
| --- | --- | --- | --- |
| Open USRN, December 2026 | `osopenusrn_202612.gpkg` / `openUSRN` | `id INTEGER` | `GEOMETRY`, SRS 27700, optional Z/M (`2/2`) |
| Open Roads, October 2026 | `Data/oproad_gb.gpkg` / `road_link` | `fid INTEGER` | `LINESTRING`, SRS 27700, no Z/M (`0/0`) |

The current exact ordered column names, declared types, nullability, defaults,
primary key and absence of hidden columns are checked against the audit. Open
USRN has four columns; road links have 22. The complete contents/geometry metadata
roster is required. Open Roads also declares `road_node` and `motorway_junction`
as Point layers; their table and geometry declarations are checked, but their
feature rows are not consumed as road links. Unexpected, missing or duplicated
metadata and replacement views or virtual feature tables fail.

The consumed EPSG:27700 row must have the audited authority, authority identifier
and exact British National Grid WKT definition. A different definition carrying
the same numeric label fails. This intentionally does not accept equivalent WKT
spellings or reproject another CRS. Unconsumed SRS rows do not influence decoding.
Container headers must identify standard GeoPackage 1.2.0, 1.3.0 or 1.4.0. The
metadata audit did not capture the current files' container header version, so
this is an explicit implementation limit, not an observation of their version.

Open USRN's release descriptor preserves both its December publication and the
December OS MasterMap Highways Network source publication recorded by the audited
version sidecar. Open Roads' October publication comes from the captured product
listing; a local filename or SQLite modification timestamp is not substituted.
The caller must bind these declarations to the actual archive/member and evidence
bytes in its lock before native admission.

## Geometry decoding and limits

The reader handles the standard GeoPackage wrapper: magic/version, flag bits,
byte order, embedded SRS and optional finite ordered XY envelope. Its WKB body is
then decoded by the existing PostGIS dependency. The wrapper's byte order and
WKB's byte order are independent. Extended/reserved/empty headers and unsupported
envelopes fail. [OGC GeoPackage encoding specification](https://www.geopackage.org/spec140/index.html#_geometry_encoding)

PostGIS validates each batch with `ST_GeomFromWKB` and `ST_IsValid`, checks dimension,
family, non-emptiness, every coordinate's finiteness, envelope containment and
WKB length after re-encoding. The length check rejects otherwise ignored trailing
bytes. `ST_IsValid` uses its flags form to avoid source-coordinate notices.
Typed geometry is EWKB encoded explicitly in little-endian order with SRID 27700.
[PostGIS WKB decoding](https://postgis.net/docs/ST_GeomFromWKB.html),
[validity checks](https://postgis.net/docs/ST_IsValid.html),
[binary serialization](https://postgis.net/docs/ST_AsBinary.html).

Accepted actual bodies are **2D LineString for Open Roads** and **2D LineString or
MultiLineString for Open USRN**. The latter's broad `GEOMETRY` declaration and
optional Z/M flags are retained exactly; neither proves the actual families or
dimensions in the current source. Z, M, points, polygons, collections, curves,
empty or malformed bodies fail explicitly. No dimensions are silently discarded.
Null geometry is refused even though the package column permits SQL NULL.

## Values and provenance

`read_rows(path, product=..., member=..., layer=..., release=..., connection=...)`
yields `(logical_row_number, native_cells, typed_cells)` in ascending original
integer feature-key order. Numbering starts at one. `typed_cells.feature_id`
preserves that original key as text, and `layer` identifies its feature table;
the caller must attach the immutable member identity. The key is provenance
within one snapshot, not a cross-release identity. Repeated USRNs or road GUIDs
remain distinct feature evidence rather than being silently deduplicated.

Native cells retain their original SQLite values, including geometry **bytes**
and finite REAL values. This differs from CSV strings. A later registry JSON
encoding must preserve those types explicitly; it must not silently stringify or
round them. Canonical EWKB is separate from the original blob. The complete
original native cells remain available for tracing a derived field.

Open USRN requires a positive signed-64-bit USRN and one of the five documented
street-type texts. Street type stays descriptive text; the decoder does not
invent a street name/status or substitute M2's numeric fixture field. The
[publisher's feature attributes](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-usrn/os-open-usrn-technical-specification/feature-type/os-open-usrn)
and [street-type values](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-usrn/os-open-usrn-technical-specification/street-type)
are distinct from the broad nullable SQLite declarations.

For Roads, `segment_id` is the original GUID, admitted in unbraced or paired-brace
form. `whole_road_toid` comes only from `road_name_toid`; `numbered_road_toid`
retains the separate optional road-number relationship. The two names and their
language tokens are kept separately. Missing names remain explicit nulls, even
when a route number is present; route numbers never become verified display
names. No postcode or USRN is manufactured. These meanings follow the
[publisher's RoadLink attributes](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/feature-types/roadlink)
and [GeoPackage field mapping](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/geopackage-overview/roadlink).

Unconsumed Roads classifications, node references and length/unit cells retain
their native values without claiming their full semantic domain was validated.
The decoder checks their declared storage kinds and rejects non-finite numbers,
invalid Boolean storage, oversized text and NUL characters. It does not infer
name quality, travel topology, currentness or territory from geometry or bounds.

## Bounded execution and verification

SQLite opens a standalone file with read-only/immutable URI options, query-only
mode and untrusted schema. Sidecar journal/WAL/shared-memory files and symlinks
are refused. A 2 MiB page-cache target, disabled memory mapping and a 1 MiB encoded
row limit bound the supported source shape. No full-file `read_bytes`, feature
count, integrity scan or whole-table collection occurs in the reader. Immutable
mode assumes the caller has actually protected the input from concurrent writes;
byte verification and mutation detection remain admission responsibilities.
[SQLite URI options](https://www.sqlite.org/uri.html).

At most 32 source rows are fetched and validated per batch, with one PostGIS
geometry query per batch. Metadata queries are bounded separately. There is no
per-feature database round trip and no new dependency or configurable batch
framework. Text cells are capped at 4096 UTF-8 bytes. These are supported-shape
limits, not assertions about maximum feature sizes in the unscanned publisher
packages. The caller owns the PostGIS connection; exhausting or explicitly
closing the iterator closes the SQLite connection. Empty feature tables yield no
rows and do not establish completeness.

`tests/test_v4_native_geopackage.py` passes **11 tests plus 81 subtests**, with
zero failures/skips, using CPython 3.15.0, SQLite 3.54.1 and an owned PostgreSQL
18/PostGIS 3.6 cluster. The cases cover captured declarations, ordering, retained
native types, binary endianness, geometry/CRS/envelope failures, missing names,
source immutability, resource closure, and 32-row batches stopping before a later
malformed feature. The observed focused run took 0.91 seconds; that is test-suite
time, not a throughput or memory benchmark.

```sh
V4_TEST_POSTGRES_BIN=<owned-postgresql-bin-directory> python -m pytest tests/test_v4_native_geopackage.py -q
```

These checks do not establish installed native CLI execution, national geometry
family distributions, lossless registry JSON encoding, whole-source completeness,
source mutation detection, durable restart or measured database/WAL/disk budgets.
Those claims require separate integration evidence. V3 and M2 fixture identities
and behavior remain unchanged.
