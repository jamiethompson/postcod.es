# How a property reaches a verified candidate

This is the implementation record for [#59](https://github.com/jamiethompson/postcod.es/issues/59).
The team reviewed the original design in `35a84db`. PostgreSQL already provides
a spillable sort, so the implementation uses it for the unusual text keys that
need replay. There is no client file sorter to operate or recover.

The 18 historical inputs total 26,760,151,616 bytes. A V3 import reported
roughly 43 million LIDS rows. The 819 Names tiles test file count. We still
need V4 row counts, data skew, worst join expansion, a memory budget and
temporary storage measurements before national execution.

## Follow one property

1. Resolution pins the grant, the original bytes and the position of each
   source record. Native intake streams admitted and excluded records into
   separate tables. The small invented CSV adapter still reads a complete
   member. That adapter cannot serve as a national input reader.
2. The directory identifies the relevant postcode history. The property
   assignment, street link and name each keep their source evidence. Repeated
   observations may add evidence without adding votes. See
   [property batches](property-batches.md) and [translation rules](native-names-corrections.md).
3. Matching considers competing assignments before counting a property.
   Ranking allocates shares within the postcode. Lookup gathers the distinct
   source products that contributed to the answer. The private spatial check
   has no vote. Its [temporary spatial index](spatial-search.md) needs a
   measured disk budget before a national run.
4. A receipt describes one stored table. Its logical hash depends on the
   schema and the normalized rows in contract order. Its physical hash
   describes the original binary COPY. The [receipt checks](streaming.md)
   include normalized collisions, order changes and the empty relation.
5. A separate coverage hash describes the array of flattened evidence records,
   ordered by record ID. Lookup and final candidate creation feed the same
   canonical bytes to this hash in batches, including the brackets and commas.
   Candidate creation rebuilds the plan, checks the supplied node identities,
   and verifies the capability descriptor and release claim. This identifies
   an unpublished fixture candidate.

## What happens on a second attempt

A hit takes a shared lock on the admission and records the exact copy being
checked. Recovery can therefore attribute damage to that copy even if a writer
later replaces it. The worker verifies stored bytes, logical receipts and the
recorded parent copies. A shared ancestor can be reused within a transaction
only under the same node key, copy ID and historical mode. The handles expire
with their locks. The final candidate transaction independently checks every
selected copy and repeats authorization before recording its result.

A fresh write, reuse and recovery all check the applicable source facts and
grants. Reuse still reads source bytes. An expired grant or altered source
can prevent reuse even when the earlier result was correct.
[Cache measurements](authorization-scaling.md) explain what still repeats.

## Where the evidence lives

PostgreSQL collects distinct evidence, parent links and decision influences
from the participating tables. Large JSON rows are never index keys. The
index on evidence ID is fixed width. The validator checks each claim's
identity, its source grant or the exact union of its parents' grants, and both
directions of the claimed edges. It rejects references to unseen records.

The temporary tables retain the stage column types. Checking an identifier
or grant list does not require decoding the claim's entire list of parents.
For cycle detection PostgreSQL counts outstanding links between derived
claims and keeps an indexed queue of claims ready to process. Each resolved
link reduces a counter. If the queue empties while links remain, at least one
cycle exists. A claim depending on a cycle can also remain blocked. See
[checking long and wide histories](lineage-checks.md) for the cost, tests and
the extra database space this can require.

The validator compares source coordinates and facts with a set difference.
It checks foreign keys and both directions of exact postcode coverage against
the original tables. Only lookup needs a temporary expected copy of the
flattened records. A two-way comparison with duplicate counts rejects extra,
missing, substituted and duplicate records. Temporary tables are dropped
after use or discarded with the failed transaction.

## What still needs measuring

A server cursor limits the rows transferred together. It cannot limit the size
of one postcode, a list of parents or a geometry. PostgreSQL also needs space
for temporary relations, grouping, sorting and joins. The original data,
evidence and flattened records can all coexist. We have no national upper
bound on their combined size. No truncation or weakening of checks is allowed.

See [the combined measurements](property-recovery-evidence.md) for the
same-input comparisons, the 10× fixture and what the query plans showed.

## Checking which result an observation affects

A valid piece of evidence can still refer to a malformed postcode or candidate.
Previously those references could enter the intermediate cache and fail only at
lookup. Matching and ranking now check the subject type and identifier before
admission, using the same validator as flattened lineage. Intermediate checks
stream only these two fields in batches of 500, once per closure invocation.
Ten times as many influences means ten times as many checks without a query
per row. Flattening checks each subject as it constructs the record ID and
needs no additional pass. Valid output bytes, ordering and provenance are
unchanged. Repeated verification of ancestors remains a separate cost.
