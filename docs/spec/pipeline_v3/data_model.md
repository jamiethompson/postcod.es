# Pipeline V3 Data Model

Preproduction comparison boundary: V3 has never been in production. Its pinned checkout and M0 evidence remain the M4 comparison baseline. The [V4 M2 workstream](../pipeline_v4/m2/README.md) adds isolated PostgreSQL fixture execution to the M1 foundation. The V3 behavior, tables, defaults and canonical rules described here are unchanged; V4 identities must never be substituted for V3 hashes.

## Meta Layer

### `meta.ingest_run`
Tracks ingest runs by source and release.

### `meta.ingest_run_file`
Child rows for multi-file ingest provenance.

### `meta.build_bundle`
Deterministic source selection envelope by profile.

### `meta.build_bundle_source`
Source-to-ingest-run links for each bundle.

Bundle rule:
- most sources have exactly one ingest run per bundle
- `ppd` may have multiple ingest runs (baseline + yearly/monthly updates)
- bundle sources must match the selected profile exactly (no extra source names)

### `meta.build_run`
Execution record for a bundle build.

### `meta.build_pass_checkpoint`
Per-pass completion checkpoints.

### `meta.canonical_hash`
Deterministic object hashes per build run.

### `meta.dataset_publication`
Published dataset pointer log.

## Raw and Stage Layers

- `raw.*` holds immutable source snapshots for the active build cache.
- `raw.*` tables are `UNLOGGED` for ingest speed and are rebuildable from archived source files + `meta.ingest_run_file`.
- `stage.*` holds typed, normalised rows that build passes consume.
- `stage.*` is treated as transient workspace and is truncated at Pass `0b` start.

Open Names stage contracts:
- Road stage includes linkage and geometry support:
  - `toid`, `related_toid`, `feature_toid`
  - `postcode_norm`, `postcode_district_norm`
  - `geom_bng` (`Point`, SRID 27700)
- Open Roads stage includes geometry support:
  - `geom_bng` (`LineString`, SRID 27700)
- Non-road Open Names feature family tables:
  - `stage.open_names_transport_network`
  - `stage.open_names_populated_place`
  - `stage.open_names_landcover`
  - `stage.open_names_landform`
  - `stage.open_names_hydrography`
  - `stage.open_names_other`
- Union analysis view:
  - `stage.v_open_names_features_all`

## Core Layer

- `core.postcodes`
- `core.postcodes_meta`
- `core.streets_usrn`

### `core.postcodes` key columns

- canonical postcode identity and geo/admin context:
  - `postcode`, `status`, `lat`, `lon`, `easting`, `northing`
  - `country_iso2`, `country_iso3`, `subdivision_code`
  - Open Names place/admin enrichment fields:
    - `place`, `place_type`, `place_toid`
    - `region_name`, `region_toid`
    - `county_unitary_name`, `county_unitary_toid`, `county_unitary_type`
    - `district_borough_name`, `district_borough_toid`, `district_borough_type`

### `core.streets_usrn` key columns

- canonical street identity and naming:
  - `usrn`, `street_name`, `street_name_casefolded`
- USRN metadata from Open USRN, normalised at stage:
  - `street_type`, `street_status`
- provenance:
  - `usrn_run_id`

## Derived Layer

### `derived.postcode_street_candidates`
Append-only evidence table.

Required contract:
- insert-only table
- no update/delete of evidence rows
- candidate rows include `source_name`, `ingest_run_id`, `produced_build_run_id`

### `derived.postcode_street_candidate_lineage`
Promotion lineage mapping parent evidence rows to child evidence rows.

### `derived.postcode_streets_final`
One row per final postcode-street record.

### `derived.postcode_streets_final_candidate`
Relational link from final record to all contributing candidate rows.

### `derived.postcode_streets_final_source`
Relational source summary by final record.

## Internal Layer

### `internal.unit_index`
Disambiguation-only table. Never exposed to API reader role.

## API Projection Layer

- `api.postcode_street_lookup__<dataset_version>`
- `api.postcode_lookup__<dataset_version>`
- stable views: `api.postcode_street_lookup`, `api.postcode_lookup`

## Cross-links
- Architecture relationships: [`../../architecture/relationships-overview.md`](../../architecture/relationships-overview.md)
- Dataset lineage pages: [`../../architecture/datasets/README.md`](../../architecture/datasets/README.md)
- Stage/pass pages: [`../../architecture/stages/README.md`](../../architecture/stages/README.md)
