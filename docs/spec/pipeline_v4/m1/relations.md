# M1 logical relation contract

The packaged [relation bundle](../../../../pipeline/src/pipeline/v4/contracts/relation-schemas-v1.json)
freezes column order, scalar types, nullability and unique ordering for 21 logical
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

`directory_base` is D's factual directory, before street decisions. L emits
`directory`, with the full public street fields. This separation prevents D's
output contract from requiring downstream ranking results. U keeps distinct
property/postcode and property/street pairs, eligibility and evidence references;
it does not require a name or geometry. N retains named evidence and roads; O has
an explicit observation schema even when empty. E/S/R retain the evidence and
influence links needed for replay and later verification.

All identities and digests are full lowercase SHA-256. UPRNs, USRNs, row numbers
and ranks are positive int64. Counts and generation are nonnegative. Decimal
fields follow C0's exact scales and ranges. `reason_codes`, source/evidence/parent
references, purposes, territories and roles are sorted unique text sets; USRN
arrays are positive integers in numeric order. `streets_json` follows rank order.
Alias order is the transform's explicit display preference order. Dates and
months retain their declared source precision; unknown values are explicit nulls.
Line geometry is canonical hexadecimal EWKB with explicit CRS; changing engine
geometry semantics also changes the spatial transform identity.

Evidence `facts` preserve the adapter/transform's permitted typed claims, bound
by its mapping/transform digest. `parent` records many-parent derivation, while
`influence` records candidates and decisions including lawful exclusions.
The release lineage stream combines these records with a unique full digest
`record_id`, a `kind` identifying the record class, and sorted parent IDs. A row's
record digest excludes its own `record_id`. Relation and closure validation must
retain every lawful contributing record, including losers; a count cannot
replace membership. M2 must implement these checks before marking nodes complete.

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
are 21 named schemas and five public view contracts. V3 schemas and canonical
rules remain unchanged.

## C0 oracle limitation resolved in M1

The normative C0 descriptor permits ascending or descending order and either
null placement. Its small offline fixture encoder supports only ascending,
non-null keys with nulls last; three entries under `invalid_relations` exercise
that encoder limitation. They are not a prohibition in the general relation
contract. M1 implements the declared ordering/null semantics and tests them
directly. Duplicate logical keys remain an error under every ordering. All 21
installed M1 descriptors currently use non-null ascending keys, so this decision
does not change their bytes or any frozen C0 expected digest. The original
fixture vectors remain intact, and validation reports distinguish their
reference-encoder restrictions from runtime rejection cases.
