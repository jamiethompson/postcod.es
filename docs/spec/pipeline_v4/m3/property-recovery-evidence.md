# Property matching and recovery checks

The original measurements used executable revision `86f1299` unless specified. These are local,
invented fixtures on macOS arm64 with Python 3.15.0, Unicode 17, PostgreSQL
18.2 and PostGIS 3.6.2. The [memory review](memory-design.md) describes the
implementation. All comparisons below use the same admitted identities on
both sides **within each case**.

## Correctness before speed

At the `4f22f6e` integration baseline and again with the combined changes,
the unchanged golden fixture and variants adding 100 and 1,000 properties to
one postcode produced the same 46 table counts and complete-row hashes.
The runs used `PostgresTransformTests.run_fixture`. Append UPRNs 10000 + i to
`part02.csv` for LN1 1AA, starting at i = 0. For i modulo 3 of 1 or 2, add a
link to 101 in `lids_11.csv`. For 2, also link to 102. Compare every table
by sorting its complete JSON records with sorted object keys and decimals
represented as strings, then digesting the array. This includes conflicting
links, missing links and all evidence. It is a content comparison, separate
from the contract receipt and release claim.

The closure test also compares the new output with the retained historical
projection. It exercises a repeated table reference, a dangling influence
and the same 25,600-character claim in two independent evidence tables.
The matching tests cover separate key growth and skew. The updated
[translation decision](native-names-corrections.md) deliberately changes
malformed or bilingual native input behavior.

## One street shared by many properties

Compare `17ae6b1` with `70f64f6` using the fixture in
`test_shared_street_names_are_read_once_per_postcode_and_keep_excluded_uses`.
Each property at LN1 1AA links to USRN 500. Each distinct whole-road ID
supplies Quay Road. For the disputed case add a link from property 50000
to USRN 102. The diagnostic also runs 100 by 100 without that extra link.

| Properties | Name records | Disputed properties | Name records read before → after | Name parents before deduplication, before → after |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 100 | 0 | 10,000 → 100 | 10,000 → 100 |
| 100 | 1,000 | 0 | 100,000 → 1,000 | 100,000 → 1,000 |
| 1,000 | 100 | 0 | 100,000 → 100 | 100,000 → 100 |
| 100 | 100 | 1 | 10,000 → 100 | 9,900 → 100 |
| 1,000 | 1,000 | 0 | 1,000,000 → 1,000 | 1,000,000 → 1,000 |

Count both nested name arrays in the three matching queries and count
street-name parents passed to the support builder. Each array now holds
one entry per name across all rows for this postcode and USRN. The extra
outer row holds the street group. The disputed property contributes no vote.
The other 99 keep all 100 parents and the postcode retains the exclusions.

For each case we compared input IDs and 46 relation counts and hashes,
including all evidence, parent links and influences. Sort the complete rows
serialized with `json.dumps(row, sort_keys=True, default=str)` and hash
that list with `canonical_digest`. All comparisons matched. These inputs
exercise matching. Conflicting translated inputs intentionally change as
described in [the Names rules](native-names-corrections.md).

Run the cases in table order in one fresh process per revision. Peak process
resident memory on macOS fell from 965,246,976 to 200,048,640 bytes. This
includes fixture construction, fetching results and comparison work. It
excludes the database server. Groups with many assignments, many postcodes
per street or unusually large evidence records still need measurement.

## One road compared with many roads

The experiment counts calls to the actual parser, USRN group handler
and normalized key function. After the exclusion correction, the counter
wraps the single routing pass for each decoded row. It uses one populated test tile plus 818 fixed
one-record tiles during resolution. The selected tile is decoded at resolution
and twice more for its two COPY passes. The other tiles are absent from the
component projection. The small fixed road geometry fixture remains present.

| Observations | Distinct roads | Parser calls | Groups visited | Key calculations | Name parents retained |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1 | 1,118 | 1 | 210 | 100 |
| 1,000 | 1 | 3,818 | 1 | 2,010 | 1,000 |
| 100 | 100 | 1,118 | 100 | 804 | 100 |
| 1,000 | 1,000 | 3,818 | 1,000 | 8,004 | 1,000 |

The single-road group still carries 1,000 parent IDs. Duplicate grouping
removes redundant comparisons without erasing evidence. It does not impose
a byte limit on one road.

## From a fresh build through final candidate creation

`test_full_candidate_matches_array_oracle_at_ten_times_the_lineage` adds
4,734 unlinked names for the second case. Each contributes one source claim.
After each build, compute the candidate again against the same lock and
materializations using the old sorted array. Both cases gave identical
coverage digests, capability descriptors, release claims and release IDs
between methods. The changed input set naturally has a different release ID.
The final transaction validated each selected node once.

| Measurement | Original | 10× lineage |
| --- | ---: | ---: |
| Flattened rows | 526 | 5,260 |
| Workers | 1 | 2 |
| Peak Python allocation during candidate creation, bytes | 840,272 | 3,056,655 |
| Process peak resident memory through build, bytes | 52,051,968 | 71,286,784 |
| Largest flattened record in PostgreSQL JSON text, bytes | 2,720 | 2,720 |
| Ordinary cursor execute calls | 4,908 | 4,908 |
| Named cursor execute calls | 349 | 349 |
| Executemany calls | 47 | 74 |
| COPY calls | 278 | 296 |
| Instrumented build, seconds | 2.924 | 11.484 |

For the diagnostic, wrap `executor.run_lock` in the test above and count
psycopg cursor method calls. Include one extra lookup plan and the first
lookup pruning plan executed in a rolled-back savepoint. Record wall time
and process high-water RSS at return. Start and stop `tracemalloc` around
`candidate_identity` only, before invoking the previous array oracle. Query
`max(octet_length(to_jsonb(t)::text))` on the resulting lineage table.
The same process ran both cases. RSS includes earlier allocations, including
the first oracle in the second case. Counts are driver operations, not wire
round trips. Different worker counts and diagnostic overhead make these
times unsuitable as a speedup estimate.

The two release IDs were
`17f53b66bbd7e8d785b7f24980ac1fe97322d41005e61e8eaedc926237772dc8` and
`e5171804f42b76b21271c2323f14b1146e9272b32d5e796c5e074abcfa46291e`.

Two earlier diagnostic attempts ended in lease conflicts. The fences rejected
both writes. A slow source comparison was observed during the first attempt.
The final code checks complete source keys and facts with a set difference.
The successful measurements used the original lease settings. The failures
alone do not establish why a lease expired.

## What the database did

These plans describe the earlier pruning implementation. The
[current cycle check](lineage-checks.md) also tests changes in depth and
the number of links sharing a record.

With `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`, the first lookup pruning
round used a hash join and a right anti join at both sizes. Each scanned 274
edges once. The pending sets held 171 and 4,905 claims. The two joins found
80 and 4,814 removable claims respectively. A parent scan per pending ID
would have been a serious regression.

The recursive product query produced 254 and 4,988 distinct pairs. Its
parent relation scan executed once and three times respectively. It read and
wrote zero spill blocks in both cases. This measures that query alone.
Temporary relations still occupy database storage. This experiment grew
source claims with a fixed edge count. It cannot establish behavior for
high fan-out, deep ancestry, national geometries or a national memory budget.

## Reproduce the regression checks

Use the [installed lab instructions](ci.md). With its PostgreSQL tools and
installed CLI selected, run the following from the repository root.

```sh
python -m pytest -q -s tests/test_v4_m2_store.py tests/test_v4_bounded_closure.py \
  tests/test_v4_matching_scale.py tests/test_v4_m2_transforms.py tests/test_v4_streaming.py \
  tests/test_v4_native_names_voting.py tests/test_v4_policy_planning.py
```

The [cache measurements](authorization-scaling.md) cover separate file
counts. Complete roster recovery is a separate test. Full native execution,
national spatial search and release publication stay disabled.
