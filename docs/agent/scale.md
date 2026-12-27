# Working at national scale

Owner: Alex, lead developer. This explanation and the standing rule in root
`AGENTS.md` apply to current matching work and every later V4 milestone.

## The data we must design for

| Evidence | What it establishes | What it does not establish |
| --- | --- | --- |
| [M0 integrity receipt](../spec/pipeline_v4/m0/evidence/national-integrity.json): 18 historical files, 26,760,151,616 bytes (26.76 decimal GB) | The recorded input sizes and hashes matched. | No national rows were parsed and no national build was measured. |
| [V3 PR #4](https://github.com/jamiethompson/postcod.es/pull/4): approximately 43 million LIDS rows reported | Tens of millions of relationship records are an existing workload. | It is not a current V4 row count, a distinct-property count or a completed-build benchmark. |
| [Names recovery fixture](https://github.com/jamiethompson/postcod.es/pull/51#issuecomment-7873502780): 819 tiles | File-count overhead and recovery across the full tile roster are exercised. | A small number of invented records per tile does not test national row volume. |

Current V4 row totals, distinct postcode/property/street counts, largest groups,
join expansion and a national memory budget are not yet measured. Briefs must
state these unknowns, not silently replace them with fixture sizes.

At 43 million rows, an extra **0.1 millisecond per row adds about 72 minutes**
of serial work: 43,000,000 × 0.0001 seconds = 4,300 seconds. This is arithmetic,
not a measured runtime prediction. A database request for each row can therefore
be expensive even when each request looks fast in isolation.

## Why ten times more data can mean a hundred times more work

Suppose we loop over every postcode and search the complete property list each
time. With 100 postcodes and 100 records, that makes 10,000 visits. With 1,000 of
each, it makes 1,000,000. Both lists grew tenfold, so their product grew a hundredfold.
This is quadratic growth. Adding another worker does not remove the repeated work.

Grouping records once by the key we need, or processing ordered groups in SQL,
avoids the repeated search. But grouping everything in Python still needs memory
for everything. We must separately check how much data is held at once, including
decoded objects, geometry and provenance. More dictionaries alone do not prove
a national pipeline fits in memory.

Likewise, validation performed once per file can become a whole-build problem if
each file repeats a check of every other file. File count and row count need
separate tests. Cache hits, permission checks and recovery are part of this cost.
We must preserve their guarantees while removing duplicated work.

## What does one more file cost the others?

For each costly operation, multiply **how often it runs** by **how much it
reads each time**. Count both across the complete command, including setup,
retries and verification. Report the total and the cost per input. A flat
query count per file can hide growing work inside each query.

In the [permission experiment](../spec/pipeline_v4/m3/authorization-scaling.md#measuring-independent-permissions),
100 files needed 304 live permission checks. With one shared permission those
queries returned 304 rows. With a separate permission for each file the same
304 checks returned 30,400 rows. Increasing the file count alone would have
missed this risk.

In the issue, predict which counts will change. In the PR, compare the
prediction with two measured sizes and name the test that catches a regression.
The reviewer should try a case that would expose a wrong assumption, such as
a second permission that expires earlier or a folder that cannot be monitored.
Include the fallback cost and show which safety checks still run.

## The brief and the review

For a busy path, a few sentences in the existing issue or PR must answer:

- What are the expected files, rows, distinct keys and largest groups? What is unknown?
- What runs once per build, file, batch and record? What must fit in memory?
- If each relevant input dimension grows tenfold, how do row visits, database
  calls and repeated decoding or hashing grow?
- Which two-size or skewed fixtures challenge that claim, and do the same
  answers, reasons, ordering and complete lineage survive the change?

The developer states the model before coding. The reviewer checks the busiest
loop, including callers. Alex checks the whole path before integration. Replacement
agents receive the same scale context. No new framework, benchmark service or
arbitrary elapsed-time threshold is needed for these checks.

## Matching follow-up on 24 December 2026

At `70f64f6`, 1,000 properties at one postcode sharing a USRN with 1,000
name observations passed 1,000 name references to the support builder.
Previously they passed a million. Always count the contents of array columns,
even when the query returns few rows. [The five comparisons](../spec/pipeline_v4/m3/property-recovery-evidence.md#one-street-shared-by-many-properties)
cover the same input identities and complete outputs. The largest group,
repeated file checks across cache operations and national memory requirements
remain open. Full native execution stays gated.

### Checking nearby roads

[Indexed search](../spec/pipeline_v4/m3/spatial-search.md) decodes each
road once. In one sparse fixture, the index reduced 200,000 possible
pairs to 184 candidates. The clustered fixture produced 31,200 actual
matches. Measure temporary storage, large overlapping boxes and dense
results on the intended workload. Every real match requires a row and
its own source history.

## Earlier review findings

As of 19 December 2026, review of matching-stack revision `70cb84f` found:

| Area | Finding and required follow-through |
| --- | --- |
| Directory projection | Parent grouping and batched writes are in PR #53. This removes a repeated scan; it does not remove all whole-relation buffering. |
| Matching and ranking | Kevin identified repeated scans in E by postcode, E by postcode/USRN and R by postcode. These must be removed with unchanged decisions and lineage. Review also needs to cover influence bookkeeping for large individual groups. |
| Final lookup projection | Lead review found another per-postcode scan of the complete ranked list in `engines/projection.py`; it belongs in the same correction. |
| Intake verification | Native named cursors still fetch individual records. Use bounded reads and prove missing/extra-row detection and identical receipts around batch boundaries. |
| Cache verification | Repeated authorization/roster work and duplicate admission reads remain in `store.py`; preserve live permission boundaries and exact replica attribution when consolidating them. |
| Client memory and database work | `common.rows/query/sources`, retained evidence maps and full-list JSON parameters materialize whole relations. National memory, SQL join plans and fan-out remain unresolved; removing Python rescans alone is insufficient. |
| Spatial candidate search | `engines/spatial.py` crosses residual postcodes with road segments and reconstructs geometry in the distance predicate, without a spatial index. Decode geometry once and use indexed candidate search while preserving the exact distance rule and deterministic ordering. |
| Receipt verification | Non-intake relations are buffered, normalized into another collection, sorted and serialized into a complete byte string before hashing. Use bounded ordered reads while preserving exact canonical bytes, Unicode ordering and duplicate-key checks. |
| Ancestor validation | `stage_validation.py` loads and rereads whole ancestor relations, including source payloads, during admission and recursive cache verification. Replace unnecessary copies and repeated traversal with bounded checks; preserve exact replica attribution and live authorization. |
| Repeated schema work | Singleton output writes also reload and parse the relation contract. Batch writes and avoid reparsing immutable schema definitions per record, preserving validation and caller isolation. |

[Coordination #13](https://github.com/jamiethompson/postcod.es/issues/13#issuecomment-7874232430),
[performance work #49](https://github.com/jamiethompson/postcod.es/issues/49) and
[native integration #50](https://github.com/jamiethompson/postcod.es/issues/50)
track this work. These are preproduction design issues. Full native execution
stays gated until its design and acceptance evidence support the intended scale.
M4 remains the measured comparison and tuning milestone, not the first place we
ask whether the implementation can cope with the dataset.
