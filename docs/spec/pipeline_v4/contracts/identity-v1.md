# Identity and encoding · v1

Resolves C1 from the [review](../review.md#c1--canonical-release-envelope-and-encodings). Source: [architecture](../handover/r1/02-architecture.md#identity-atomicity-and-restart), [model](../handover/r1/05-model.md#deterministic-artefacts) and [calibration](../handover/r1/09-verification.md#proposed-promotion-policy). The normative bytes and digests are in [golden-v1.json](golden-v1.json); the offline [validator](validate_vectors.py) is an executable encoding reference, not a V4 runtime.

## Canonical JSON and scalar types

`C(x)` is UTF-8 JSON without BOM or trailing LF. v1 pins Unicode **17.0.0** for NFC, NFKC and default uppercase data; each relevant transform must include `unicode-data` version `17.0.0` and its pinned implementation/data digest in semantic dependencies. The offline validator requires that Unicode database (the supplied standard-library run uses Python 3.15); older runtimes need an explicitly pinned Unicode implementation before sharing identities. A Unicode version change is a reviewed contract/transform revision. Reject duplicate object keys at parsing, including collisions after NFC normalization. All keys and text values are Unicode NFC; reject unpaired surrogates. Sort object keys by normalized UTF-8 bytes; no whitespace outside strings. Emit Unicode directly except JSON-required escapes: `"`, `\\`, backspace `\b`, tab `\t`, LF `\n`, form-feed `\f`, CR `\r`; other U+0000–001F use lowercase `\u00xx`. Do not escape `/`, U+2028 or U+2029. Reject floating point JSON tokens, exponent notation, NaN and infinities. Booleans and null use JSON literals. Integers use minimal base-10 tokens, no plus sign or leading zeroes; negative zero is encoded as zero. Parsers reject noncanonical numeric tokens when reading sealed canonical bytes. Identifiers used as text retain their declared type.

Object key order is encoding order, not a column order. All arrays are ordered: a schema must either name a sort key or declare order meaningful. Never sort an arbitrary array in the encoder. Set arrays are unique after normalization; duplicates are errors. Text sort is bytewise, independent of database collation. UPRNs/USRNs in relations are positive signed 64-bit integers, ordered numerically; in candidate envelopes and JSON exports they are minimal positive decimal strings, still sorted by integer value. `"10"` follows `"2"`. Digests are 64 lowercase hexadecimal characters and are never shortened for comparison.

Null means absent/unknown only where that field permits it. An absent key is not null. Empty strings are valid in generic JSON but forbidden for identifiers, digests, names and optional semantic text: adapters trim the declared source whitespace and convert a blank optional value to null before encoding. Empty relations/arrays remain `[]`, distinct from null. Raw text and original bytes are preserved separately; NFC semantic encoding never edits the source snapshot. Comparison name keys use the separately pinned NFKC/uppercase/alias transform, not this generic NFC encoder.

Decimals are **strings**, with a mandatory decimal point and exactly the declared digits, no exponent, plus sign, thousands separator or signed zero. Apply decimal `ROUND_HALF_EVEN` from exact decimal input, never via a binary float:

| Field | Scale and range |
|---|---|
| `frequency_score` | 4; nonnegative, at most 16 integer digits (`numeric(20,4)`) |
| `support_share` | 4; 0 through 1; calculated by integer largest remainder, not half-even |
| `lat`, `lon` | 6; valid pair within geographic bounds; zero longitude is valid |
| emitted `distance_m` | 3; nonnegative metres |
| `radius_m` and other distance settings | 3; nonnegative metres |
| public `easting`, `northing` | integer or paired null, never invented from another field |

Examples: `1.2345 → "1.234"`, `1.2355 → "1.236"`, `-0.0004 → "0.000"` at scale 3. For EPSG:27700 S, filter with the unrounded engine distance (`distance <= 150.000` includes the boundary), then round emitted distances. A point at 150.0004 m is excluded even though its displayed distance would be 150.000. Preserve native geometry, CRS, semantic engine/version/settings and unrounded boundary evidence privately. Use exact synthetic controls at, inside and outside the boundary. Rounded equality cannot establish engine equivalence; compare inclusion and the relevant raw-distance tolerance recorded in the pinned spatial transform. v1 permits only the PostgreSQL/PostGIS reference spatial implementation; another implementation requires a reviewed tolerance and transform revision before parity can be claimed.

## Digest domains and relation streams

For an object envelope, `H(x) = lowercase_hex(SHA256(C(x)))`. Every envelope includes its exact `schema` domain string; this prevents a candidate from being mistaken for a node. No self hash, clock, signature, generated release label or producing run ID appears in the hashed envelope.

For a relation with schema descriptor `s`, compute `schema_digest = H(s)`. Hash the bytes:

```text
<64 ASCII schema_digest> LF
C([field_1, ..., field_n]) LF
C([field_1, ..., field_n]) LF
```

Rows follow the descriptor's unique `order_by`, columns follow `fields` exactly. A relation with zero rows still hashes the schema line. Duplicate row keys fail, even if row bytes agree (deduplication belongs in its transform). The descriptor has exactly `schema="v4.relation-schema/1"`, `name`, `fields` (ordered `{name,type,nullable}`), and `order_by` (ordered `{field,direction,nulls}`); `direction` is `asc|desc`, `nulls` is `first|last`. Types are `text`, `int64`, `boolean`, `decimal:N`, `json` with any enum/JSON sub-schema bound by the contract bundle. A schema change changes its hash. Engine adapters supply the same typed values to the encoder. Full relation schemas, constraints and key lists belong in M1's contract bundle before M2.

Hash logical answer rows, full lineage, capability policy and notices separately with role labels. Original file SHA-256 and export SHA-256 are physical digests and never substituted for logical relation hashes. Reordering original records changes the input/lineage identity even if normalized answers coincide.

## Closed envelope schemas

All fields below are required; only fields marked nullable may be null. Content digests refer to immutable canonical objects or exact byte sequences as specified. Each referenced object must be retained and verified under its digest. There are no extra free-form fields at the envelope level.

### `v4.input/1`

One selected native member, not its storage location:

| Field | Contract |
|---|---|
| `schema` | Literal `v4.input/1` |
| `publisher`, `product`, `source_release`, `role` | Nonempty stable text identifiers |
| `member` | NFC relative publisher member path; `/` separator; no absolute path, empty component, `.` or `..` |
| `member_sha256`, `bytes`, `records` | Exact member bytes digest and nonnegative integer counts |
| `format`, `encoding` | Nonempty format token; encoding token or null for a binary member |
| `layer`, `crs` | Layer text or null; declared CRS token or null |
| `coverage` | `{start: YYYY-MM-DD|null, end: YYYY-MM-DD|null, source_epoch: text|null}`; end inclusive; unknown explicit |
| `selection_digest` | Canonical selected fields, partition/scope filter and relevant language restrictions |
| `parser_digest`, `mapping_digest` | Exact semantic parser and source-to-typed-field mapping descriptors |

`input_id=H(envelope)`. Publisher member identity is semantic; moving an identical member to another data root is not. Archive container hashes, relative storage paths, origin/retrieval time and expected headers are verified acquisition metadata; header/mapping semantics are bound through `mapping_digest`. Repacking an unchanged member does not change `input_id`; changed member bytes do. Grants do not become permissions by appearing in this identity.

### `v4.lock/1`

Fields: `schema`, `profile` (`fixture|gb_open|v3_control`), `as_of` (calendar date), `scope_digest`, `policy_digest`, `inputs` (array of `{role,input_id,grant_digest}` sorted by role then input ID; pairs unique), `config_digest`. Every grant digest binds a complete reviewed revision, purposes and evidence. Input `role` here is a globally unique binding such as `nsul.part01`; a role may occur once only. `lock_digest=H(envelope)`. The resolved acquisition lock retains other metadata separately. A requested or unresolved manifest cannot be used as this semantic lock.

### `v4.transform/1`

Fields: `schema`, `stage` (`P|I|D|U|N|O|E|S|R|L`), `implementation` (stable implementation ID), `code` (array of `{module,sha256}` sorted by repository-relative module path), `semantic_dependencies` (array of `{name,version,sha256}` sorted by name), `rules_digest`. Include only implementation code and dependency versions that can alter this stage's semantics, but include all such code, including shared normalizers. A changed transform descriptor changes the node even if rows do not. Checkout SHA, executor host and a packaging-only change remain execution metadata. Engine versions affecting spatial/numeric semantics belong here; worker count does not.

### `v4.node/1`

Fields: `schema`, `stage`, `output_schema_digest`, `transform_digest`, `config_digest`, `scope_digest`, `rights_digest`, `dependencies`, `calibration_digest` (digest or null). `dependencies` is an array of `{role,kind,key}`, sorted by role; role unique, kind `input|node`, key the full input ID or node key. No semantic dependency may be omitted. Relevant as-of date, CRS, language/alias rules and source vintage selection are canonical contents of `config_digest`; node-specific scope and rights slices are explicit. `calibration_digest` is nonnull only for R with prefill enabled; all other nodes use null. `node_key=H(envelope)`. Output hashes are recorded after execution and cannot enter the key that predicts them.

P always rechecks current rights. I through S must not depend on ranking, prefill, calibration or the whole lock digest; use relevant inputs/config/rights slices. A ranking-only change changes R, L and V, preserving I–S keys. O disabled still has a node and a typed empty relation. A same-key rerun with different logical rows **or lineage** is `determinism_incident`, not a new valid object under that key. Preserve both lawful evidence receipts, block reuse/publication and investigate the first differing ancestor.

### `v4.candidate/1`

Fields: `schema`, `postcode_norm`, `evidence_class` (`property|site`), `usrns` (unique numerically ascending minimal decimal strings; empty for no USRN), `name_key` (already normalized semantic comparison key). `candidate_id=H(envelope)`, full 64 hex in storage and exports. The schema tag wraps the four-component candidate tuple from r1 without delimiter ambiguity. Do not include rank, display spelling, score, share, run or release ID. A candidate can persist across releases; changed contributors are represented in lineage. Distinct USRNs merged under one display name retain the sorted set here and expose public `usrn=null`.

### `v4.release/1`

Fields: `schema`, `lock_digest`, `contract_digest`, `scoring_digest`, `policy_digest`, `capability_digest`, `special_cases_digest`, `calibration_digest` (digest or null), `roots`, `outputs`.

- `roots`: array `{role,node_key}` sorted by role with unique roles. Required roles are `D,U,N,O,E,S,R,L`; I/P ancestry is closed through their dependency edges and the lock. Nodes may share no implicit inputs. This deliberately binds all material evidence roots, including an empty O and private S, so changing a rule cannot hide behind unchanged projections.
- `outputs`: array `{role,schema_digest,semantic_sha256,row_count}` sorted by role, roles unique and exactly `capabilities,directory,lineage,notices,street`. Hash unlabelled projection rows; no `release_id`, `dataset_version` or `produced_build_run_id`. Capability and notice data are separately role-tagged outputs as well as contract content. Full lineage includes losers and disqualifications where lawful. Private QA exports have separate access controls.
- `contract_digest` covers all implemented V4 field schemas, enum dictionaries and these canonical rules; `scoring_digest` is the exact rule/threshold object; `policy_digest` is the immutable effective derivation policy; `capability_digest` binds the immutable capability object; `special_cases_digest` binds the versioned table. Their content, not a human label, is authoritative.

`release_id=H(envelope)`. `dataset_version="v4_"+release_id[:24]`. A unique database constraint maps this suffix to the full ID. If an existing suffix maps to a different full ID, fail `dataset_version_collision`; never overwrite, silently lengthen or compare only prefixes. Final tables add labels after identity creation; hash labelled tables separately in the seal. A replay keeps the original table and producing run, recording a new attempt externally.

### Calibration, verification and cycles

`v4.calibration/1` fields: `schema`, `prediction_basis_digest`, `rules_digest`, `eligibility_population_digest`, `strata_digest`, `evaluation_digest`, `decision` (`approved|rejected`), `valid_from` (date), `valid_until` (date), `evaluator_key_id`. The prediction basis hashes the pre-decision D/U/N/O/E/S roots and proposed rule configuration **without** the calibration certificate, R, L or a release ID. Evaluation data, signatures and acceptance policy are independently checked. The certificate's canonical unsigned claim is hashed; signatures over that hash remain external attestations. Only an approved, in-date, authentic certificate for the exact basis and enabled population can enable R. Changing any such input requires a new certificate; changing the certificate changes R and release even if answer rows coincide.

After sealing, `v4.verification/1` has `schema`, `release_id`, `seal_digest`, `checks_digest`, `policy_evaluation_digest`, `target`, `outcome` (`eligible|ineligible`), `reason_codes` (sorted unique), `verifier_key_id`. Hash that claim as its receipt ID; keep timestamps, run IDs and signatures in an audit wrapper. Verification version/check code are content in `checks_digest`. Verification receipts are **not** release inputs or roots. Re-verification may change eligibility without changing immutable release identity. A release never hashes its own receipt. The activation pointer references a currently valid receipt; it does not rewrite the release.

## Required identity mutations

The golden vectors assert input/node/candidate/release/schema/row-stream bytes and full digests; role permutations, Unicode equivalence, numeric identifier ordering, empty/null, decimal half-even and share rounding; a rule-only R revision with unchanged output digests changes release; relocation/worker/run metadata does not. M1 must also test missing dependencies, duplicate fields/roles, an actual suffix collision injection and same-node divergent output rejection. The latter two are registry tests, not cryptographic collision searches.
