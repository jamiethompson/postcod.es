# Pipeline Architecture Docs

This section explains how datasets relate to each other, how data moves through ingest/stage/build passes, and what value is added at each step.

## Quick Links
- Relationship map + Mermaid system diagram: [`relationships-overview.md`](relationships-overview.md)
- End-to-end value by pass: [`value-added-by-stage.md`](value-added-by-stage.md)
- Dataset index: [`datasets/README.md`](datasets/README.md)
- Stage/pass index: [`stages/README.md`](stages/README.md)

## Authoritative Contracts
- Behavioral spec: [`../spec/pipeline_v3/spec.md`](../spec/pipeline_v3/spec.md)
- Data model: [`../spec/pipeline_v3/data_model.md`](../spec/pipeline_v3/data_model.md)
- Canonicalisation/determinism: [`../spec/pipeline_v3/canonicalisation.md`](../spec/pipeline_v3/canonicalisation.md)

## Reading Order (Fastest Onboarding)
1. [`relationships-overview.md`](relationships-overview.md)
2. [`datasets/README.md`](datasets/README.md)
3. [`stages/README.md`](stages/README.md)
4. [`value-added-by-stage.md`](value-added-by-stage.md)

## Isolated V4 foundation

The [M1 contracts and infrastructure](../spec/pipeline_v4/m1/README.md) add local lock/planning and a separately migrated lab registry. V4 owns `v4_meta`, `v4_work`, `v4_release` and `api_v4`; it does not use V3 migration discovery or change the V3 build passes. [M2](../spec/pipeline_v4/m2/README.md) implements fixture materialization and verification; activation remains a later milestone. The application is entirely preproduction, so no live V3 compatibility or migration path is required.

## Scope Note

The [M3 native-input work](../spec/pipeline_v4/m3/README.md) begins with audited
source contracts and bounded source-specific readers. The
[LIDS reader](../spec/pipeline_v4/m3/lids-reader.md) preserves relationship and
version evidence and uses the existing registry for invented native-format
intake; national execution and native matching remain in progress.
The [native directory projection](../spec/pipeline_v4/m3/native-directory-projection.md)
keeps supplier-only fields in evidence while projecting the existing directory
contract. Its Python parent collection groups histories once by postcode and
writes directory rows in batches of at most 500; duplicate, retired and future
histories remain traceable. The linked checkpoint records operation counts and
reordered-read digest checks. Full native execution remains gated.
The [native property-pair projection](../spec/pipeline_v4/m3/native-property-projection.md)
keeps unassigned properties as explicit evidence without inventing postcodes or
votes, and retains duplicate-record parents behind deduplicated pairs.
The [native road projection](../spec/pipeline_v4/m3/native-road-projection.md)
passes admitted EWKB into the existing road relation without a second decode;
full native matching remains gated by temporal integration and positive acceptance.
The [native name projection](../spec/pipeline_v4/m3/native-name-projection.md)
selects an explicit source-backed primary/alternative label using ordered language
preferences and preserves unknown native currentness.
The [GeoPackage fixture intake](../spec/pipeline_v4/m3/geopackage-intake.md)
uses the same caller-owned PostGIS connection, bounded decode/COPY batches and
transactional admission while retaining native SQLite cells losslessly.

Native member-to-table verification uses explicit 512-row server-cursor
iteration, including the final extra-row check. Names and ONS keep separate
source and sanitized quarantine streams. The [validation measurements](../spec/pipeline_v4/m3/native-intake-performance.md#bounded-native-validation-fetches)
compare actual FETCH traffic and complete receipts at 10,000 and 100,000 rows;
member integrity and live permission checks remain required. This bounds cursor
buffers by row size, while national matching memory and PostgreSQL sort costs
remain unmeasured.

The [native Open Names intake boundary](../spec/pipeline_v4/m3/open-names-intake.md)
checks explicit postal domains separately from supplier country context on fresh
admission and cached reuse. Island and special domains remain unsupported by this
GB-only source contract; ordinary GB cross-border context requires both scope and
grant permission. This leaves V3 behavior and C0 contracts unchanged.

- Legacy docs under `docs/spec/phase_1/` and `docs/spec/phase_2-open-names/` are historical.
- For V3 changes, use the V3 docs and this architecture section. For explicitly scoped V4 work, start with the versioned V4 working contracts and preserve the V3 boundary.

The [guarded matching-loop scale correction](../spec/pipeline_v4/m3/matching-scale.md)
groups E joined rows, R candidates and lookup ranked rows once, with one-pass
influence bookkeeping and 500-row output batches in the touched loops. Frozen
before/after oracles and PostgreSQL fixtures compare all outputs and full lineage,
including skew and absent evidence. Whole-relation client buffering and national
SQL/memory limits remain blockers; full native execution stays gated.

V4 cache probes retain the same protected replica observation through verification
and incident attribution. See [operation-local cache and rights work](../spec/pipeline_v4/m2/README.md#operation-local-cache-and-rights-work)
for unchanged identities, live-check boundaries and remaining roster scaling limits.

The [property processing notes](../spec/pipeline_v4/m3/property-batches.md)
describe how ordered reads, temporary tables and indexed evidence lookups
replace whole input lists in directory and property processing.

V4 native Names correction: postcode alternative labels must normalize to the primary
postcode and identifier before territory routing. Whitespace-only alternative names
are typed as absent (raw untagged cells remain preserved); blank primary names and
orphan language tags fail with redacted errors. V3 behavior is unchanged.

V4 checks [translated name claims](../spec/pipeline_v4/m3/native-names-corrections.md)
across all roads for a street. Matching then reads the names once per postcode
and street, retaining the evidence for disputed properties. See the
[measured example](../spec/pipeline_v4/m3/property-recovery-evidence.md#one-street-shared-by-many-properties).

[Language preference](../spec/pipeline_v4/m3/native-names-corrections.md#choosing-a-display-when-several-records-agree-on-the-key)
applies when matching combines records for a street and when ranking
combines street identifiers. Lookup carries that display through unchanged.

The [Names authorization measurements](../spec/pipeline_v4/m3/authorization-scaling.md#what-repeats-inside-one-names-check)
distinguish the packaged list of expected filenames from the live check of
the files on disk. [Execution permissions and folder checks](../spec/pipeline_v4/m3/authorization-scaling.md#what-one-command-can-share)
describe how workers detect directory changes and when a full listing is required.
The [shared time interval](../spec/pipeline_v4/m3/authorization-scaling.md#when-several-permissions-apply)
keeps every clock check while avoiding repeated date parsing.
[Shared refusals and recovery](../spec/pipeline_v4/m2/execution.md#damage-and-recovery)
explain when a saved copy can be checked again and when to quarantine it.
