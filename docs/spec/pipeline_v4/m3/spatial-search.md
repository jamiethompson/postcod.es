# Finding nearby roads for private checks

[The worked example](../../../v4-guide.md#what-does-a-nearby-road-tell-us)
explains why a nearby road never earns a street vote.
[The PostGIS stage](../../../../pipeline/src/pipeline/v4/engines/spatial.py)
checks active Great Britain postcode points with usable grid coordinates
(qualities 1–4), complete evidence and no named property votes. Exclude a
confirmed non-geographic postcode before collecting the points. An unknown
classification leaves this check unchanged. A place without a named street
can still have a meaningful location for private checks. Coordinates
use British National Grid metres (EPSG:27700).

## What runs once?

1. Join the directory to the property summaries once. Keep only eligible
   points and their source references in a temporary table. Stop before
   accessing the road table if there are no points.
2. Decode each road segment from EWKB into a second temporary table once.
   Build a GiST spatial index and collect statistics on both tables.
3. PostGIS can then look up segment boxes that overlap a square extending
   150 m each way from each point. `ST_DWithin` checks actual distance to
   the line before `ST_Distance` supplies the value for display. A corner
   of the square can be over 150 m away. Rounding takes place afterwards.
4. Stream results in postcode, input and segment order. Keep the directory,
   summary and segment parents, including the original grant references.
   A route-only name remains private excluded evidence. Drop both working
   tables after the stream. The executor owns the transaction.

The [database tests](../../../../tests/test_v4_m2_transforms.py) compare all
12 expected matches, their claims and parent rows, including the same
segment identifier in different inputs. They check that 149.9996 m and
150 m pass, 150.0004 m fails and all three display as 150.000 m. A separate
sparse case checks that the actual cursor plan uses an index at three sizes
and that an empty point selection never reads the roads.

## How much work changed?

We compared `654d4c3` with this query on Apple Silicon, PostgreSQL 18.2
and PostGIS 3.6.2. The old plan tested every point against every segment.
The new plans used one spatial index search per eligible point. The box
count includes false positives. The final column is identical before
and after.

| Layout | Points | Roads | Pairs tested before | Box candidates now | Exact matches |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sparse | 20 | 100 | 2,000 | 19 | 17 |
| Sparse | 20 | 1,000 | 20,000 | 19 | 17 |
| Sparse | 200 | 100 | 20,000 | 92 | 78 |
| Sparse | 200 | 1,000 | 200,000 | 184 | 156 |
| Clustered | 20 | 100 | 2,000 | 368 | 312 |
| Clustered | 20 | 1,000 | 20,000 | 3,688 | 3,120 |
| Clustered | 200 | 100 | 20,000 | 3,680 | 3,120 |
| Clustered | 200 | 1,000 | 200,000 | 36,880 | 31,200 |

For the sparse layout, multiplying both inputs by ten gave about ten
times as many candidates. In the cluster, every group of points shares
nearby roads. The required output itself grew a hundredfold. The index
cannot avoid the cost of writing every actual match and its parents.

### Reproducing the comparison

Number points and roads independently from one. Starting at (400000, 300000),
add 400 times the row number to the easting in the sparse case. In the
cluster use 800 times the remainder after division by five. Add five extra
quality-9 points to check filtering. Other points have quality 1.
For each road number apply the first matching rule.

- Every seventh segment runs from offset (100, 180) to (180, 100).
- Otherwise use a horizontal segment 50 m long. Place it 151 m north
  for multiples of 11, 150 m for multiples of 13 and 5 m for the rest.

Mark every third road name ineligible. Use a single input and distinct
parent IDs. Analyse the source tables and restrict the search path to
`pg_catalog`. Explain the actual cursor query with analysis and buffers
enabled. Count the candidates separately using the geometry box overlap
operator against the expanded point. Per-loop filter averages in the plan
can lose precision. Compare the ordered rows, unrounded distances, grant
parent IDs, derivation arguments and output rows. These matched in all
eight trials. We isolated the search and used the separate end-to-end
fixture above to verify persisted provenance.

## Costs still to measure

The largest clustered query read 931 temporary blocks, down from 175,658.
That compares the final queries only. The new point table, road table
and index additionally used 32,768, 262,144 and 49,152 bytes of main
relation storage in this small probe. These figures exclude setup I/O,
other relation forks, server memory and the cost of persisting evidence.
The clustered sort still spilled to disk.

Each stage builds its own index. The database needs space for all eligible
points, all decoded roads and the index, plus sorting and join work.
Python handles up to 500 matches per batch. Individual geometries, parent
lists and output density vary. National counts, long-road box overlap,
the largest local group, temporary storage and execution time on the
target system remain unmeasured. Keep national execution disabled.
