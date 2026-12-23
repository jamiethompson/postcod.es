# M3 bounded receipt and final identity design

Design checkpoint for [#59](https://github.com/jamiethompson/postcod.es/issues/59),
against `e56f97e`. Alex and Quinn review this before runtime changes.

The historical evidence is 26,760,151,616 bytes in 18 files, approximately
43 million LIDS rows in V3, and 819 Names tiles. Current national rows,
distinct keys, join fan-out, worst postcode/property/ancestor group and usable
memory are unknown. These are separate workloads, not national acceptance.

## One property from input to candidate

Intake reads one admitted member, retains its source identity and position, and
writes source/quarantine relations. Source receipt verification already uses a
named cursor. File integrity and live grants remain checked on fresh execution,
reuse and recovery; no receipt optimization authorizes skipping these checks.

`engines/common.py` currently fetches whole relations and builds source lists.
Property matching retains keyed source/evidence collections; a property can
have multiple relationships and contributing parents, so neither row count nor
maximum group size bounds its lineage. Ranking groups support by postcode and
street, retaining reasons and shares. Projection reads directory, decisions,
summaries and ranked rows, recursively resolves source products and flattens
lineage. Whole-relation lists, grouped references, ancestry maps and emitted
rows can coexist. Removing repeated scans does not bound these objects.

Writes must retain all evidence/parent/exclusion identities. Validation traverses
ancestors and can fetch source payloads again. Reuse still verifies physical
relations and closure; recovery verifies committed ancestors before admitting
resumed work. Later changes must coordinate exact stored-copy identity and live
authorization with Grace. This first change leaves those paths intact.

`verify_relation` currently copies non-intake rows into a list, NFC-normalizes
another list, sorts it, and creates the complete serialized receipt. Physical
COPY hashing then separately streams the original database order. Candidate
creation rebuilds the plan, fetches flattened lineage, sorts by raw `record_id`,
and canonicalizes the complete array. That last array digest becomes coverage
evidence in the capability descriptor, which affects the release claim and ID.
The relation receipt is not interchangeable with this array digest.

## First implementation boundary

Use named-cursor bounded reads and a temporary disk-backed ordering step for
non-intake logical receipts. Normalize and validate with the existing pinned
Python canonical implementation before ordering. Prefer a simple external
merge of bounded runs using the existing relation comparator; merge with bounded
fan-in so file descriptors and merge heads cannot grow with total rows. Retain
only the current row and previous key while emitting canonical chunks to SHA256.
Keep the physical COPY query and hash unchanged. Preserve schema prefix, newline
framing, decimal semantics, null ordering, direction and duplicate refusal.

PostgreSQL raw `COLLATE "C"` is insufficient: distinct spellings `e\u0301`
and `\u00e9` normalize to the same key. Database Unicode normalization must not
replace the pinned Unicode implementation. Duplicate checks occur after
normalization, including across run and batch boundaries. JSON key ordering
continues to come from canonical bytes, not JSONB textual rendering.

After receipts, stream candidate lineage in raw `record_id` C order only after
proving that PostgreSQL UTF-8 ordering equals the current Python string order
for admitted text. Canonicalize each row separately and hash literal `[` then
comma-separated row bytes then `]`, including `[]` for empty lineage. Preserve
raw ordering before NFC normalization: candidate array semantics differ from
normalized relation key ordering. Compare against the old full-array oracle.
The plan rebuild stays unchanged; coordinate its call counts with Grace.

## Bounds, repeated work and evidence

Once per relation: load its contract, validate metadata, open a cursor, create
sort runs and merge; once per row: validate, normalize, encode and hash. Sort
comparisons cost O(N log N), with bounded client run memory and temporary disk
proportional to serialized rows; merge passes add sequential disk work. At 10x
rows this is about 10x row processing plus logarithmic sort growth, not 100x
cross-scanning. File count affects input admission, not per-receipt scans of all
files. Physical hashing remains one additional ordered database scan. PostgreSQL
sort memory and temporary disk must be reported, not called client memory.

A row batch alone is not a byte bound. Run accumulation needs a byte budget;
one oversized row still requires decoded and canonical row memory. Worst row,
JSON ancestry array and lineage group sizes remain unknown. Record that maximum
and fail explicitly if a documented implementation budget is exceeded rather
than silently truncating lineage. No national buffering claim is made here.

Measure full fixture execution through candidate creation at 1x and 10x lineage
volume, separately varying distinct keys, duplicate/shared parents and one skewed
group. Compare every logical output and complete lineage, coverage digest,
capability descriptor and release ID against identical admitted inputs/lock at
each size. Record cursor fetches, database calls, row visits, largest payload,
peak client memory through final hashing, merge runs/passes and temporary disk.
Test empty, decimals/nulls, Unicode collisions, corrupted rows and boundaries.
Measure reuse and recovery separately. Integrated acceptance includes one/two
workers. Existing fixture outputs are the oracle; timings are not growth proofs.

Property processing, whole-list JSON parameters, ancestor validation and spatial
search remain separate national blockers. No national/full-819 run, native gate
change, new engine, publication or release sealing is authorized by this design.
