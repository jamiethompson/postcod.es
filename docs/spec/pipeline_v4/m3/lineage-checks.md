# Checking long and wide evidence histories

[Issue #59](https://github.com/jamiethompson/postcod.es/issues/59) asks how
we can verify every link back to the source without keeping the whole graph in
Python. The depth and width measurements compare `6205bf3` with `ca3f0c5` on
Apple Silicon with PostgreSQL 18.2 and CPython 3.15.

## What if a chain gets longer?

Previously, each round searched all remaining claims and the parent links
to find claims whose parents were already verified. A chain freed only one
claim per round. The same links were read over and over.

In [closure.py](../../../../pipeline/src/pipeline/v4/engines/closure.py),
`lineage_rows` still verifies each claim, its exact role-labelled links,
source permission or union of parent permissions, and the subjects affected.
Only then can `_check_cycles` leave out links to source records. A source
has no parents and cannot be part of a cycle.

PostgreSQL counts outstanding links and queues ready claims by generation
(Kahn's algorithm). Each generation follows the index from parent to child.
Two roles connecting the same pair contribute two links and two decrements.
A child enters the queue once, when its last link clears. Leaves have no
children to visit. A positive count after the queue empties rejects the
whole graph, including a cycle disconnected from an otherwise valid answer.

A single database call runs the loop. Inside it, the number of statements
still grows with depth. The update uses the existing claim's unique key to
avoid joining the whole counter table again. A first trial read 900 edge rows
for just 30 links because PostgreSQL preferred a sequential scan on a small
table. The loop now discourages sequential scans locally and restores the
caller's setting before returning. A database error rolls back the local
setting. The creation, grouping and final validation queries use the caller's
normal settings.

### What we counted

In [the depth regression](../../../../tests/test_v4_bounded_closure.py), each
new claim links to its predecessor and twice to an older claim under different
roles. With the same three input tables, we counted direct connection
`execute` calls and read the transaction's temporary-table statistics just
before cleanup. Reads include sequential tuples and index fetches across
the validation tables. Cursor batch transfers are separate.

| Derived claims | Calls before | Calls now | Reads before | Reads now |
| ---: | ---: | ---: | ---: | ---: |
| 32 | 50 | 30 | 5,070 | 1,364 |
| 320 | 338 | 30 | 419,214 | 13,748 |

We also inspected a simple chain with one source and one link per subsequent
claim. The old column counts parent rows read in the pruning rounds. The new
column counts only derived links visited during queue processing. Setup is
separate. It scanned the parent and evidence tables once each, the retained
edges twice and the counters once to initialise the queue. The final check
looks for blocked claims.

| Claims including source | Old parent visits | New link visits | Queue rows visited | Temporary bytes before | Temporary bytes now |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 992 | 30 | 30 | 98,304 | 188,416 |
| 320 | 102,080 | 318 | 318 | 557,056 | 770,048 |
| 3,200 | 10,236,800 | 3,198 | 3,198 | 3,817,472 | 5,947,392 |

We counted rows emitted and removed by filters times loops in PostgreSQL
execution plans, including nested statements with `auto_explain`. The queue
and reverse links used indexes. At 3,200 claims the queue made 9,508 local
buffer accesses and the reverse links made 9,594. Count the queue’s bitmap
heap scan once. Its total includes the 6,310 accesses reported by the
index scan underneath it. Adding them again would count those accesses
twice.

Temporary bytes include all closure tables, large values and indexes just
before cleanup. The largest chain
used about 56% more database space. Peak Python allocations measured with
`tracemalloc` while consuming the stream fell from 1,958,091 to 1,418,957
bytes, excluding input construction and retained comparison results.

Two more shapes used 32 and 320 branches each. One linked that many sources
to one claim and that claim to as many children. The other linked eight
shared sources to each branch and every branch to one final claim. Each
processed 32 then 320 derived links in one generation. All seven input
fingerprints and complete sorted flattened records matched the baseline.
No sort or hash spill was observed in these seven graph checks.

## What if one record is used everywhere?

One conclusion may rely on thousands of earlier records and then support
thousands more. Previously PostgreSQL extracted the same short identifier
or permission list from a large JSON document for every link. Both the
number of lookups and the size of the document grew with the group.

The temporary tables now use the same column definitions as the stage
tables. Comparing the exact links expands each parent list once. Looking
up the grant list needs no parent data. Duplicate identical rows collapse
before verification. Conflicting claims, missing links, an incomplete grant
union and an invalid influence still fail.

The [width regression](../../../../tests/test_v4_wide_lineage.py) links two
sources with distinct permissions through equally many records on either
side of one shared claim. It totals local buffer hits and reads plus temporary
reads and writes from the root of each read-check plan using
`EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON)`. This counts the SQL
checks outside the queue and excludes setup writes. Buffer visits include
cached reads. They do not measure elapsed time or bytes read from disk.

| Links on each side | Before | Now |
| ---: | ---: | ---: |
| 200 | 4,529 | 1,949 |
| 2,000 | 172,302 | 19,399 |

Both growth tests allow twice the work per record for plan variation at
ten times the size. They use operation counts. For exact answers the
small fixtures compare every flattened record with the independent Python
implementation. The width test also checks the stored claims at both sizes.
The cycle tests supply invented circular identities only to reach the cycle
check. Normal claim validation remains enabled for the rest of the graph.

## Checking the exact permissions

A derived record needs the sorted set of all its parents’ permission
digests. With the earlier left join, PostgreSQL could look for the first
mismatch by replaying the list of expected results for each record. On a
valid build it had to keep looking until the end. A result too large for
memory made those repeated reads especially expensive.

The query now groups distinct digests in order by child ID and uses a full
join on that ID. This lets PostgreSQL compare the two sets directly. Both
arrays must be present and equal. The earlier claim checks require nonempty
arrays and the exact role-labelled links. The [tests](../../../../tests/test_v4_wide_lineage.py)
recompute identities even for a missing, additional or substituted permission.
All three errors fail both intermediate validation and final flattening.

### Vary the number of children

In the regression, 20 sources with 20 distinct permissions feed N records,
which support one shared claim with N children. The longest path is three
links. The test sets only its own transaction’s `work_mem` to 1 MB to make
spilled results visible. Using the same read-check counters as above gave
these results on PostgreSQL 18.2. Both sizes ran eight read checks.

| N | Claims | Links | Buffer visits at `6205bf3` | With the full join |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 221 | 300 | 1,047 | 1,047 |
| 1,000 | 2,021 | 3,000 | 200,466 | 11,190 |

### Vary the number of permissions

A separate diagnostic held 500 sources, 500 intermediate records, one
shared claim and 500 children fixed. Assign each source to permission
`source_number % permission_count`. With `work_mem` at 4 MB, the following
counts cover only temporary blocks read by the permission query. Use the
top-level plan’s `Temp Read Blocks` once. Output size sums canonical record
bytes without delimiters.

| Permissions | Reads at `6205bf3` | Reads with full join | Output bytes |
| ---: | ---: | ---: | ---: |
| 1 | 0 | 0 | 1,497,862 |
| 10 | 0 | 0 | 1,799,965 |
| 50 | 463 | 472 | 3,142,645 |
| 100 | 1,043 | 924 | 4,820,995 |
| 200 | 411,140 | 1,830 | 8,177,695 |
| 500 | 1,060,083 | 4,547 | 18,247,795 |

At 500 permissions the old plan scanned the materialized list 1,001 times.
The new plan used one full hash join. Sorting still spilled. The 50-permission
case read nine more temporary blocks. Every case matched all 3,001 flattened
records from the independent implementation for the same inputs. Invalid
source grants and an incomplete union still failed.

Each child still carries the full permission list. The expansion processes
1,000 plus 500 times the permission count in this example. Ten times as many
children with ten times as many distinct permissions can require 100 times
the child output. Peak Python allocations while streaming and encoding the
500-permission case were about 20.4 MB on both revisions. This excludes
database and driver memory. The test uses invented locked descriptors and
does not exercise live registry locks. National limits remain unknown.

## Reproduce and interpret

Use the [installed test environment](ci.md) with `V4_TEST_POSTGRES_BIN` set.
Run from the repository root.

```sh
python -m pytest -q tests/test_v4_bounded_closure.py tests/test_v4_wide_lineage.py
```

A deeply nested claim still takes a generation per level. PostgreSQL must
store the links and counters, build indexes, group each generation and
expand every distinct permission needed by a child. A single large row
still has to fit in memory. The separate product lookup, grant list sizes,
real graph shape and national storage budget need their own evidence.
These checks leave full native execution and publication disabled.
