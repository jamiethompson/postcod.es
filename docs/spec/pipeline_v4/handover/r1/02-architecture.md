# 02 · Build once, reuse the evidence

[Start](README.md) · [Data model](05-model.md) · [Benchmark](08-performance.md) · [Operate](10-release.md)

**The expensive property join must survive a change of mind about ranking.** Make a result reusable when every input that could affect it is unchanged. Retain explicit ingest, build, verify and publish boundaries from V3. Never make a checkout wait for an import or a spatial query.

## Build graph

`P` through `V` are stable names in plan output, metrics and tests. Each input adapter has its own `I` instance. Stage `N` keeps unresolved street identifiers so that a later naming source can recover many postcodes at once.

```mermaid
flowchart TD
    P["P · Rights and input lock"] --> I["I · Validate each source"]
    I --> D["D · Postcode directory"]
    I --> U["U · Property support"]
    I --> N["N · Street names"]
    I --> O["O · Approved observations"]
    D --> E["E · Assemble evidence"]
    U --> E
    N --> E
    O --> E
    E --> S["S · Spatial checks"]
    I --> S
    E --> R["R · Rank and decide"]
    S --> R
    D --> L["L · Indexed projections"]
    R --> L
    L --> V["V · Verify candidate"]
    P --> V
    V --> A["A · Atomic activation"]
```

Arrows express dependencies. A general arrow from `I` means only the relevant adapters. `P` always checks policy. Its node-specific scope goes into the key. A change to one supplier cannot invalidate unrelated suppliers unless policy actually affects them. `A` is an authorised operation, never a cache hit.

| Stage | Materialise | Dependencies and cautions |
|---|---|---|
| P | Resolved lock, source grants, attribution plan, excluded inputs | Profile, scope, as-of date, rights review and manifest. Exclude disallowed partitions before normalising. |
| I | Typed datasets, file identities, provenance and rejection report | One key per input role, mapping and format version. Multiple files can share a release. |
| D | One status record per key, geography and time window | ONSPD, eligible Open Names postcode rows, date and territorial rules. |
| U | Distinct property links and counts per postcode and street ID | NSUL and LIDS 11. Keep unresolved property links and ambiguity counts. No dependency on spelling, ranking or road geometry. |
| N | Name candidates indexed by USRN with evidence | Open USRN metadata, LIDS 10, Open Names, Roads and approved pilot adapters. |
| O | Independently observed postcode–street pairs | Off by default. Empty relation with schema and hash. |
| E | Eligible groups and exceptions, including missing-link reason | D, U, N, O and conflict/eligibility rules. Keep unresolved support in the denominator. |
| S | Low-trust checks on eligible residuals | E, D geometry and road index, distance rules and coverage of the search area. Gate on evidence, independent of tunable ranking thresholds. |
| R | Ordered street list and decision including explicit declines | E, S, scoring rules, thresholds, calibration certificate if enabled. |
| L | Two immutable lookup relations, detail and summary | D, R, contract and attribution set. Build indexes and validate row counts here. |
| V | Correctness, coverage, lineage and performance reports | All material outputs, expected identities, test suite, independent evaluation and policy in force. |
| A | Active release and history | Verified candidate, separate authorisation, previous release and target environment. |

### Where work runs

Python orchestrates dependencies, downloads of permitted objects, semantic normalisation where necessary, policy, tests and metrics. Keep large joins in a database engine. The first reference path uses typed PostgreSQL bulk loads. Trial DuckDB over local Parquet for I, U and N using the [same contracts](05-model.md). Compare those outputs before deciding which implementation to keep. Keep PostGIS for distance calculations and PostgreSQL for durable, indexed serving in either case.

Archive permitted native files outside the repository. The working representation may be a typed PostgreSQL relation or Parquet partitions. Do not require both for every stage. The registry describes physical location, type, schema, row count, checksums, parent keys and writer version. Redeploying a read service must not invalidate property counts.

## Identity, atomicity and restart

1. Parse a resolved manifest in a clean process. Sort unordered collections by stable keys. Use UTF-8 canonical JSON, sorted object keys, no insignificant whitespace, integers or decimal strings, no NaN. Give all unordered arrays a documented order. Use explicit nulls. Reject duplicate object keys. Hash the envelope with SHA-256.
2. `input_id` covers publisher, product, release, member path, role, byte digest, format, layer and selected scope. Local paths and retrieval times are metadata. `node_key` covers stage and schema version, audited transform digest, relevant non-secret config, scope, rights slice, ordered named dependencies and any relevant date, CRS or language rules. Hash source code and dependency versions that affect semantics. Avoid using the whole repository SHA as the sole invalidator. Track the complete checkout separately.
3. `release_id` covers the semantic input lock, all required output identities, contract, scoring and policy. Compute it from the semantic input lock and sorted, unlabelled output digests before inserting version or run columns. Exclude retrieval timestamps, local paths, random run IDs, operator, elapsed time and machine. Never hash an output containing its own release ID to derive that ID. `run_id` identifies an execution attempt. `dataset_version` uses `v4_` and 24 lower-case hexadecimal digits from the release ID. Store the full digest and block any shortened collision. A logic change gets a new release even if the final names coincide.
4. Acquire a single-writer lock per node. Write into an attempt-specific temporary path or schema, check counts and checksums, then commit the immutable object. For files, flush and atomically rename on the same filesystem, then commit the catalogue record. Readers consume only committed catalogue entries. Detect orphans after a crash. A failed worker cannot mark a node complete.
5. On resume, validate the grant, manifest, schema, dependencies, durable object and integrity evidence before reuse. After a DB restart treat unlogged and scratch data as missing. Record a reason per cache hit, miss and rejection. Rebuild downstream nodes if validated input content changed. Prevent stale leases from committing over a newer writer.
6. Store both a physical digest for each archive or export and a semantic hash of the sorted logical data. Compression, row-group order and execution IDs may vary. Never declare parity from byte size, row counts or a truncated digest alone.

`plan` may be quick by consulting the locked manifest and trusted catalogue. It must state which physical checks remain pending. A full rebuild or verification must detect a changed file even when its path, timestamp and size were preserved. A no-op plan does not establish that every file on disk is unaltered.

### Replaying an existing identity

Compute into attempt-private objects. Compare the unlabelled candidate and lineage with the sealed originals. If identical, preserve the original tables and their producing run ID, record the fresh attempt as a successful replay and bind it to the existing release. Regenerate and check the labelled projection only with the original release metadata. A different logical result under an identical node key is a determinism incident. Block publication, save both receipts and investigate the earliest differing ancestor.

## Invalidation examples

| Change | Reuse | Recompute or recheck |
|---|---|---|
| Pure scoring threshold | I through S | R, L, V. Invalidate any certificate for changed prediction rules. |
| New spelling or bilingual alias | D and U if unaffected | N, E, S where eligibility changed, R, L, V |
| New road geometry | D, U, untouched name inputs | Affected N, S, dependent decisions and output |
| New NSUL region | Other source partitions | Changed I, affected property pairs in U, downstream. Start with a full U rebuild if completeness cannot be proved. |
| New directory | Unchanged U, N | D and dependencies, including expiry and postcode reuse checks |
| Supplier withdrawal | Unrelated nodes only | Deny access immediately, trace affected releases, invalidate every dependent object and build a clean replacement |
| Same inputs, new location | All verified objects | Rebind storage after integrity checks. Record a new attempt only if executed. |

Start with whole-node reuse. Add partition deltas only after national equivalence. For updates, take the union of old and new dependency paths. A moving property dirties both postcodes. A renamed street dirties all linked postcodes. A moved or deleted road dirties the old and new search envelopes. Non-local changes, such as a new global normaliser, require a full dependent rebuild. Keep tombstones for deletes.

## Regional development

Start with `LN`, then add real urban, Welsh, Scottish, rural and border cases. Select target full postcodes first. Gather all linked properties, competing assignments, streets, aliases and associated road segments, even across district boundaries. For spatial fallback include every geometry intersecting the search envelope with the full configured radius. Expand before clipping results to the requested keys. A missing neighbour must never create a false winner. Mark incomplete regional inputs, disallow promotion, and compare regional results against the same keys in a national build.

A fixed memory budget applies across workers, per-query memory, database sessions and temporary storage. Schedule independent imports only after measuring peak disk and RAM. Reduce concurrency if measured swap or temporary storage starts to dominate.
