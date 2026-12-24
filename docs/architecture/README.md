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
The [GeoPackage fixture intake](../spec/pipeline_v4/m3/geopackage-intake.md)
uses the same caller-owned PostGIS connection, bounded decode/COPY batches and
transactional admission while retaining native SQLite cells losslessly.

The [native Open Names intake boundary](../spec/pipeline_v4/m3/open-names-intake.md)
checks explicit postal domains separately from supplier country context on fresh
admission and cached reuse. Island and special domains remain unsupported by this
GB-only source contract; ordinary GB cross-border context requires both scope and
grant permission. This leaves V3 behavior and C0 contracts unchanged.

- Legacy docs under `docs/spec/phase_1/` and `docs/spec/phase_2-open-names/` are historical.
- For V3 changes, use the V3 docs and this architecture section. For explicitly scoped V4 work, start with the versioned V4 working contracts and preserve the V3 boundary.

V4 cache probes retain the same protected replica observation through verification
and incident attribution. See [operation-local cache and rights work](../spec/pipeline_v4/m2/README.md#operation-local-cache-and-rights-work)
for unchanged identities, live-check boundaries and remaining roster scaling limits.
