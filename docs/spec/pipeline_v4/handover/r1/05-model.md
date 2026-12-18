# 05 · Data and interface contracts

[Start](README.md) · [Graph](02-architecture.md) · [Matching](06-matching.md) · [Fixtures](12-fixtures.md) · [Consumer](11-consumers.md)

The following names are V4 implementation targets. Keep the three physical concerns distinct. A **source release** identifies publisher inputs, a **run** records one attempt and a **release** identifies reproducible outputs. One release may have many attempts.

## Input lock

Use the same JSON shape for the requested specification and resolved lock. In the request, file checksums, byte counts and record counts can be marked pending. Resolution must fill them from authorised local bytes. Keep explicit role order or deterministic sorting by source, role and member. A publisher digest, when available, must agree with the downloaded object. Never replace a declared digest on mismatch. The runtime accepts resolved locks only.

Store reviewed source specifications under `data/manifests/v4/` and generate a resolved JSON lock per build. Keep large private artefacts under a configured data root. Reject absolute paths, traversal, symlinks escaping the root, credentials, duplicate JSON keys, invalid timestamps and unrecognised schema versions. A resolver can produce a new lock. A replay cannot silently replace it.

This is a **shape example** for one tiny generated file. The digest and byte count stand for values computed at generation. It is deliberately incomplete and cannot satisfy a full profile.

```json
{
  "schema": 1,
  "profile": "fixture",
  "as_of": "2026-11-30",
  "scope": {"kind": "fixture", "id": "golden-1"},
  "policy": "fixture-only-v1",
  "inputs": [{
    "source": "nsul",
    "release": "synthetic-1",
    "coverage_date": "2026-11-01",
    "retrieved_utc": "2026-12-18T00:00:00Z",
    "origin": "fixture://golden-1/nsul",
    "adapter": "fixture-csv-v1",
    "grant_id": "fixture-local",
    "files": [{
      "role": "part01",
      "member": "part01.csv",
      "format": "csv",
      "encoding": "utf-8",
      "header": ["UPRN", "PCDS"],
      "bytes": 0,
      "sha256": "REPLACE_AT_GENERATION",
      "records": 14,
      "layer": null,
      "crs": null
    }]
  }]
}
```

The synthetic adapter has a fixed schema and test-only grant supplied by the test harness. For real runs pin the adapter, role map, metadata, grant revision and policy in a separate resolved configuration referenced by digest in the lock. The generated lock must contain real lowercase 64-character SHA-256 values and exact sizes. Store an optional archive reference and its independent checksum per member. Include mapping and parser digests, grant revisions and selected layer, language, coverage and source role. Require unique `(source, release, role, member, layer)` including null layers. Pin the complete file roster before import. A missing regional part is a failure even if every available file parses.

- `fixture` is always synthetic and sandbox-only. The generator in [12](12-fixtures.md) produces the complete lock.
- `gb_open` requires permitted ONSPD parts, NSUL, Open USRN, LIDS 10 and 11, Open Names and Open Roads. Keep island status capability explicit. Scope `national` means complete supported coverage. Scope `region` is permanently unpublishable to production.
- `lids_8_12` is a paired experiment. `street_manager`, `observations` and `property_points` are separate disabled switches. Adding a pilot changes identities and the evaluation report. Never enable an input merely because its files exist.
- Treat `v3_control` as a private comparison mode only. Its artefacts cannot supply production lookups. If permissions prevent a V3 path, narrow both arms to the same permitted inputs and state the limitation.

## Registry and processing relations

Use separate schemas `v4_meta`, `v4_work`, `v4_release` and `api_v4`. Logical work relations can be immutable Parquet datasets with matching schema names. Give every relation a node or release namespace even where omitted below. Enforce key uniqueness, referential and enum checks before marking complete. Use `bigint` for numeric UPRNs and USRNs, text for postcodes and OS identifiers, exact numerics for scores and UTC timestamps with time zone.

| Relation | Required identity and values |
|---|---|
| `grant_record` | ID and revision, scope, purposes, territories, effective dates, decision, terms digest and reviewer as in [03](03-rights.md) |
| `source_file` | `input_id`, source, release, role, member, layer, bytes, archive and member hashes, schema and grant references |
| `run` | UUID, profile, checkout revision, lock hash, start/end, machine and engine fingerprints, actor, state, error code |
| `node` and `edge` | Full node key, manifest, parent roles/keys, storage URI, counts, physical and semantic hashes, schema, state. Prevent cycles. |
| `attempt` | Run, node, try number, heartbeat, cache decision, timing, resource metrics, redacted error and output references |
| `release` | Full ID, unique dataset version, scope, contract, input lock, root keys, projection manifests, QA report, eligibility and certificate |
| `activation` and `active` | Append-only events with actor, prior/next IDs, environment, receipt, reason and clock time. At most one current pointer per environment. |
| `directory` | `postcode_norm` → display postcode, status, time window, territory, country, geography, quality flags, reason codes |
| `property_postcode` | Distinct `(uprn, postcode_norm)`, eligibility and source lineage. Track conflicting current assignments separately. |
| `property_street` | Distinct `(uprn, usrn)` with relationship provenance. Retain missing links as exceptions in U. |
| `street_name` | `(usrn, name_key, language, evidence_id)`, display form, type, status if supplied, path, time, quality and support |
| `road_segment` | `(source release, segment_id)`, whole-road TOID, names, quality and valid line geometry in EPSG:27700. Separate GUID→TOID and TOID→USRN relations. |
| `support` | `(postcode_norm, usrn)` → distinct eligible property count. Keep per-property links, denominators and unassigned counts for replay and explanation. |
| `observation` | Site, period, source family, normalised postcode, name key, display form, source reference, eligibility |
| `evidence`, `parent`, `influence` | Immutable facts, parent edges and candidate/decision links, including disqualifications and conflicting observations |
| `ranked` | `(postcode_norm, rank)`, stable candidate ID, display name, USRN or null, aliases, evidence class, score, share, reasons and decision |
| `quarantine` | Permitted source identity, position, rule ID, severity, count and restricted diagnostic reference. Never copy forbidden content to error logs. |

Use real foreign keys in the registry. For large immutable datasets check relational equivalents with full anti-joins. Store publisher records by file ID plus logical row number or feature ID, including layer and a duplicate discriminator if needed. Use the stable coordinate of a record **within its snapshot**. Support many parents. A `COUNT` alone cannot explain a prediction. Compact membership tables and indexed references can replace repeated JSON arrays.

### Deterministic artefacts

Hash canonical, ordered rows using the [graph rules](02-architecture.md). Feed a schema digest and LF, then a JSON array per row and LF. Use NFC text for semantic fields without changing the archived original, explicit nulls, ASCII decimal strings at declared scales, no locale-dependent sorting and stable ID ordering. Use sorted field order defined by the contract, UTF-8 without BOM, compact separators, no ASCII escaping except JSON requirements. Sort each dataset by a unique key with bytewise text ordering. Use typed numeric order for integer keys. Compare outputs from different engines through the same encoder.

Hash semantic outputs without clock times, build UUIDs, dataset labels or file paths. Separately hash labelled projections, full lineage and source identities. Include fixed-scale spatial results where emitted, preserving source geometry and engine settings in the evidence bundle. Reordered physical delivery may change source lineage and release identity while producing identical answers.

## Read model

Create two durable per-release tables and stable views. Serve exactly one row per supported directory entry and zero or more ordered street rows. No consumer performs a spatial join. Column types below use PostgreSQL. `?` indicates nullable.

| `api_v4.postcode_lookup` fields | Type and meaning |
|---|---|
| `postcode_norm`, `postcode` | Unique text keys, compact uppercase and uppercase with one space before the last three characters |
| `status`, `territory`, `country_iso2`, `country_iso3`, `subdivision_code` | Text, text, char(2), char(3), text?. Use [07](07-territories.md). Country codes may be null for SPECIAL without a verified country. |
| `introduced_ym`, `terminated_ym` | Six-digit text or null, validated calendar months. Persist date precision. |
| `lat`, `lon`, `easting`, `northing`, `grid_quality` | Numeric(9,6) pair or null, integer BNG pair or null, text?. No default zero coordinates. |
| `place`, `place_type`, `place_toid`, `region_name`, `region_toid` | Nullable text, geographic labels and references |
| `county_unitary_name`, `county_unitary_toid`, `county_unitary_type`, `district_borough_name`, `district_borough_toid`, `district_borough_type` | Nullable text retained for existing consumers |
| `post_town`, `locality` | Nullable text. Only licensed or independently supported postal evidence qualifies. |
| `street_enrichment_available`, `multi_street` | Boolean capability for this active key, boolean derived from distinct visible choices > 1 |
| `street_state`, `decision`, `reason_codes` | Controlled text, controlled text, sorted text array |
| `streets_json`, `sources`, `dataset_version`, `produced_build_run_id` | Ordered JSONB array, sorted unique text array of influencing sources, version text, UUID |

`api_v4.postcode_street_lookup` uses `postcode_norm text`, `postcode text`, `rank integer` starting at 1, `candidate_id text`, `street_name text`, `usrn bigint?`, `confidence text`, `frequency_score numeric(20,4)`, `support_share numeric(6,4)`, `property_count bigint`, `evidence_class text`, `reason_codes text[]`, `dataset_version text` and `produced_build_run_id uuid`. Link only to a parent in the same release. Use empty arrays for no values. The compact JSON element contract is in [11](11-consumers.md).

### Compatibility is an explicit choice

The [V3 projections](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/build/workflows.py#L4065-L4196) expose `probability`. It was a normalised score. V4 calls this `support_share`. Do not silently relabel it as measured accuracy. Keep V3 views unchanged by default. If a consumer needs an adapter, project the exact old column list in order, preserve types including `numeric(10,4)` for the legacy score, alias the share only after explicit semantic review and regenerate the legacy street JSON including `name`, `confidence`, `probability` and `usrn`. Test overflow, changed coverage and array ordering. Never restore restricted data to achieve backward compatibility.
