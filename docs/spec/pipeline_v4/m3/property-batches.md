# Processing property records in batches

The historical import of roughly 43 million street links makes a Python list
of every property an unsafe assumption. The [scale notes](../../../agent/scale.md)
distinguish that workload from the 819 Names files and the 26.76 GB historical
inputs. Current national group sizes, database memory, spill space and join
expansion remain unknown.

Directory and property processing stream sources through 500-row server cursors.
PostgreSQL temporary tables belong to the caller's transaction. They allow a
duplicate in another batch or member to contribute its own evidence without
creating another vote. Directory intervals are checked in start order after
collapsing identical observations. A conflict in a single lifetime or an overlap
still fails. All source parents, including future and retired observations,
remain attached to the selected history.

Matching merges three queries ordered by postcode. One supplies property
assignments and their history. Another counts properties and votes. The third
groups properties by postcode and USRN before joining the names for that
USRN. A thousand properties sharing one street need only one copy of the
street's names in that postcode. If a disputed assignment uses the street,
retain its excluded influence even when other properties support the street.
Each additional postcode using the street still needs its own evidence.
See [the counts inside each row](property-recovery-evidence.md#one-street-shared-by-many-properties).

Rows lacking directory membership
can still affect assignment history but do not produce an invented postcode.
Ranking merges candidates with summaries in the same order. Ten times as many
keys means ten times as many merge visits for a fixed number of rows per key.
The database still sorts and aggregates. One property with many assignments and
links can expand the join. A postcode and its supporting rows must fit together
in memory. This is a limit to measure before using national data.

A unique evidence index allows grant lookup by parent ID for a batch of claims.
Only direct parent grant digests are loaded. Missing parents fail before
admission. Grant declarations are hashed once per grant per stage. Evidence,
parent and output writes flush in batches of at most 500 rows. These are row
bounds. One row can itself contain many identifiers. The private spatial check
uses the same parent lookup and batches after [indexed search](spatial-search.md).

## Explaining exclusions and keeping history once

Each assignment, link or name gets the reasons for its own excluded uses.
A shared name keeps the union across its excluded uses even if a different
property can vote for it. The postcode summary keeps all applicable reasons.
The direct directory observation remains included. The [two-property test](../../../../tests/test_v4_m2_transforms.py)
distinguishes a missing street link from a present link to A390. Both
properties stay in the denominator. Neither votes.

[Matching](../../../../pipeline/src/pipeline/v4/engines/evidence.py) numbers
the links by USRN within each property before joining assignments. It sends
the complete assignment history on the first link per property and postcode,
or on the assignment itself when there is no link. Unknown postcodes still
affect the history and current count. They have no directory answer to write.
Retain the history when building the summary and any eligible street support.

The regression holds one known postcode and varies the number of assignments
and street links for one property together. Counts are taken before the
builder removes duplicate role and parent pairs.

| Assignments and links each | Summary references at `3f62de9` | Now | History references sent for that postcode |
| ---: | ---: | ---: | ---: |
| 10 | 131 | 32 | 11 |
| 100 | 10,301 | 302 | 101 |

This fixture includes one known directory observation. All the assignment
identities are retained. Multiple known postcodes still require their own
histories and street links. The number of assignment and link combinations
can grow with both inputs. The largest postcode and property remain unbounded.

## Checks

The reference checkout was `4f22f6e`. With the same source identities the
golden fixture and two variants adding 100 and 1,000 properties to one postcode
gave equal row counts and sorted complete-row digests across all 46 relations
in each run. The variants contain absent and conflicting street links.
The current transform test compares all persisted contents with the original
matching loops after correcting the known postcode-wide exclusion reasons in
the expected fixture. It checks the original two causes before assigning the
one dictated by each invented property. The frozen implementation stays intact.
Canonical order determines receipts independently of insertion order.
A changed executable fingerprint legitimately changes node identities.

## Road names and geometry

The naming stage reads 500 source rows at a time. PostgreSQL groups identical
identifiers, links and labels before joining. A repeated USRN, road link and
label therefore retain all their parents without first producing every possible
combination of those duplicates. The client compares all whole roads linked to one USRN
before reducing translated labels to match keys. A single group can still have a large number of observations.
Synthetic geometry is decoded by batch in source order. Native geometry keeps
its original verified EWKB. [The memory review](memory-design.md) covers
verification and the remaining limits.

## Lookup and coverage

Lookup now reads decisions in postcode order alongside the matching ranks.
A recursive PostgreSQL query propagates distinct products through the verified
parent edges. One source product reaching the same evidence ID by two paths is
counted once. The permitted property sources still appear for eligible empty
lookups. The database must hold or spill the work needed to resolve these
links. Its memory requirements depend on the number of distinct evidence and
product pairs.

The flattened records are inserted in batches of 500. Lookup and candidate
verification both call the same ordered coverage hash. This change preserves
the exact array fingerprint and keeps display ordering explicit.
