# M1 logical relation contract

The packaged [relation bundle](../../../../pipeline/src/pipeline/v4/contracts/relation-schemas-v1.json)
freezes column order, scalar types, nullability and unique ordering for 23 logical
relations. It extends the [C0 identity rules](../contracts/identity-v1.md) with
concrete descriptors. These are contracts for future materialization, not evidence
that M2 transforms or M7 publication have run.

Each relation descriptor has exactly the C0 fields. Its digest is the canonical
hash of the descriptor. A stage output digest binds its named descriptors and
applicable enum/constraint slices. Ranking and public confidence dictionaries do
not enter U's schema identity. Source parser and mapping descriptors additionally
bind the typed contents of I's `fields` object; arbitrary JSON does not bypass
adapter validation. Native adapter schemas are introduced with their adapter
revision and cannot silently change these descriptors.

`directory_base` is D's factual directory, before street decisions, with sorted `evidence_ids` identifying its exact permitted contributing records. Both D and L bind paired coordinate-null constraints. L emits
`directory`, with the full public street fields. This separation prevents D's
output contract from requiring downstream ranking results. U keeps distinct
property/postcode and property/street pairs, eligibility and evidence references;
it does not require a name or geometry. N retains named evidence and roads; O has
an explicit observation schema even when empty. E/S/R retain the evidence and
influence links needed for replay and later verification. E emits one `postcode_evidence` row per D key with directory status, nullable evidence-backed non-geographic/streetless facts, street mode, completeness, denominators and internal reasons. Unknown factual flags remain null. R emits one `postcode_decision` per D key even when there are no candidates. Its candidate IDs follow ranked order, and named/unresolved property totals reconcile to the retained denominator. Confidence is retained on ranked rows. Separate closed internal and public reason dictionaries bind array elements; unknown internal codes fail validation.

All identities and digests are full lowercase SHA-256. UPRNs, USRNs, row numbers
and ranks are positive int64. Counts and generation are nonnegative. Decimal
fields follow C0's exact scales and ranges. `reason_codes`, source/evidence/parent
references, purposes, territories and roles are sorted unique text sets; USRN
arrays are positive integers in numeric order. `streets_json` follows rank order.
Alias order is the transform's explicit display preference order. Dates and
months retain their declared source precision; unknown values are explicit nulls.
Line geometry is canonical hexadecimal EWKB with explicit CRS; changing engine
geometry semantics also changes the spatial transform identity.

Evidence identities use the closed `v4.evidence/1` envelope with exactly
`schema,input_id,source_record,method,grant_digests,parents,facts`.
`evidence_id=H(envelope)`. Source evidence has a paired input ID and stable source
coordinate, exactly one full reviewed grant digest, and no parents. CSV source
coordinates are `row:<minimal positive integer>` counting logical data rows after
the header; feature adapters must declare their stable feature-coordinate syntax
in the versioned mapping. Derived evidence has null source fields and nonempty
parents, ordered uniquely by UTF-8 role then full parent evidence ID. Its sorted
grant digest set is the union of its lawful parent closure. All IDs include the
exact method and mapping-bound facts. Grant revision changes therefore change
provenance identities even when displayed answers are unchanged.

`facts` retain the adapter/transform's permitted typed claims and cannot substitute
for required typed fields or edge metadata. `parent` is the exact relational
projection of every evidence claim's `{role,parent_evidence_id}` array.
`influence` has an explicit subject kind, subject ID, evidence ID, purpose,
`included|excluded` decision and internal reasons. Included means the permitted
record participated in the derivation or decision; excluded retains a lawful
rejected path and its reasons. Neither means a disallowed source may influence
an answer. Subject IDs are full candidate/evidence digests, or a compact validated
postcode for `subject_kind=postcode`; kind and value are separate canonical
fields, so no delimiter interpretation is needed.

A flattened lineage row has the exact descriptor fields. Compute
`record_id=H({schema:"v4.lineage-record/1", ...row_without_record_id})` with no
execution fields. Flattening is fixed:

- Evidence: subject is the evidence ID, parent IDs are the sorted unique IDs from
  its parent array, and source, method, grants and facts copy the evidence claim.
  Parent role, purpose and decision are null; reason codes are empty.
- Parent edge: subject is the child evidence ID; parent IDs contain exactly the
  parent evidence ID; `parent_role` copies the role. Source, method, purpose and
  decision are null; grants, reasons and facts are empty. The referenced evidence
  records retain grant closure.
- Influence: copy its typed subject, purpose, decision and internal reasons;
  parent IDs contain its one evidence ID. Source, method and parent role are null;
  grants and facts are empty. The referenced evidence retains grant closure.

The runtime identity helpers reject malformed and wrong-kind fields. M2 must
check full parent existence, acyclicity, method/mapping semantics, exact projection
consistency, and grant-union equality before marking a node complete; structural
hashing alone is not proof of those properties. Retain all lawful losing and
excluded evidence. A count cannot replace membership.

The lineage validator lazily prepares its field tuple and frozen enum sets once
per process from the installed, pinned bundle. Changing package resources in a
running process is unsupported; a new installed version starts a new process.
The general `relation_bundle()` API still returns fresh mutable copies. A fixture
regression on the supported Unicode 17 runtime checks one and 1,000 distinct
parent edges: bundle reads and JSON decodes stay at one each (previously two per
edge), all hashes match the independent encoder, and invalid enum values still
fail after the cache is warm. This is a call-count result, not a national timing
estimate; semantic bytes and determinism are unchanged.

The five immutable release streams are `directory`, `street`, `lineage`,
`capabilities` and `notices`. The mutable `status` relation is deliberately outside
release identity. The five public view contracts are listed in `public_views`.
Sealing adds the declared labels afterwards: dataset/run labels on lookup rows,
and full release/dataset labels on capability/notices rows. No label or execution
UUID enters the semantic row hashes. Street rows include C0's
`independent_site_count` separately from `property_count`.

Capability rows are per syntactic domain. Descriptor-level profile, scope,
prefill and policy metadata remain in the immutable capability object. Notices
retain exact product/grant/text/year references; deduplication uses full notice
identity and cannot discard required acknowledgement text. Status contains one
row for the designated environment, including an unavailable initial state with
null active references. M7 must atomically change all five views and status;
M1 does not implement activation.

Tests check descriptor keys, foreign/enum bindings, independent descriptor
hashes, label exclusion, stage independence and protection against caller
mutation. Before this change no runtime relation bundle existed; after it there
are 23 named schemas and five public view contracts. V3 schemas and canonical
rules remain unchanged.

## C0 oracle limitation resolved in M1

The normative C0 descriptor permits ascending or descending order and either
null placement. Its small offline fixture encoder supports only ascending,
non-null keys with nulls last; three entries under `invalid_relations` exercise
that encoder limitation. They are not a prohibition in the general relation
contract. M1 implements the declared ordering/null semantics and tests them
directly. Duplicate logical keys remain an error under every ordering. All 23
installed M1 descriptors currently use non-null ascending keys, so this decision
does not change their bytes or any frozen C0 expected digest. The original
fixture vectors remain intact, and validation reports distinguish their
reference-encoder restrictions from runtime rejection cases.
