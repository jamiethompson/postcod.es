# What one Open Names permission check costs

A tile is a file covering one geographical area. The 819 Open Names tiles
normally share the same column mapping, parser and field selection. Before
this change, the pipeline calculated a fresh fingerprint of each of those
three definitions on every tile, even when all three were identical.

This records an earlier per-check optimization. See [the current command boundary](authorization-scaling.md#what-one-command-can-share) for the whole-run comparison.

## The safe boundary

[`validate_shared`](../../../../pipeline/src/pipeline/v4/manifest.py) starts
each pass with an empty record of checked definitions. It remembers only the
first validated copy of each of the three Open Names definitions and its
declared fingerprint. For every later tile, the pipeline checks field types,
compares the actual definition and checks the declared fingerprint. Any
difference requires a fresh calculation. Remembering a copy avoids treating
a later edit to an input object as a previously verified definition.

Types matter here. Python treats `0` as equal to `False`. A numeric value in
a column that requires a boolean must be refused before comparing definitions.
[Regression tests](../../../../tests/test_v4_native_names_intake.py) cover this
case, edits on the last tile, changed digests, invalid input identities and a
second check of a changed lock. Prefixes of 10 and 100 tiles are deliberately
incomplete and must still be rejected. The complete 819-tile fixture succeeds.

No permission decision survives a check. Every input still has its own role,
release, file identity and grant checks. The pipeline still walks the folder,
locks current grant pointers and evaluates the operation clock. Source hashing,
stored-copy verification and the full recovery test are unchanged.

## Reproduce the measurement

Use the [installed lab environment](ci.md) and set `V4_TEST_POSTGRES_BIN` to
the PostgreSQL 18 tools directory. From the checkout root, run the
[diagnostic](../../../../scripts/v4_registry/profile_authorization.py) twice.

```sh
python scripts/v4_registry/profile_authorization.py
python scripts/v4_registry/profile_authorization.py --detail
```

The helper imports the checkout code and creates an invented roster in a
disposable PostgreSQL/PostGIS lab. The generator prints `12 26 25 8`, followed
by a JSON report for one fresh transaction and another for ten. Each report
gives call counts and inclusive seconds. Nested times overlap. The detailed
mode adds counters inside validation and separates hashes by schema.

## What changed

Grace measured the runtime at `b6894df`. Alex repeated the same diagnostic
after the change. Both used CPython 3.15.0 on macOS arm64 with PostgreSQL 18
and PostGIS 3.6. The lock has 819 Names tiles and seven other inputs.

| Operation | One check before → after | Ten checks before → after |
| --- | ---: | ---: |
| Mapping hashes across all inputs | 826 → 8 | 8,260 → 80 |
| Selection hashes across all inputs | 826 → 8 | 8,260 → 80 |
| Open Names parser hashes | 819 → 1 | 8,190 → 10 |
| Input identity hashes | 826 → 826 | 8,260 → 8,260 |
| Input validations | 826 → 826 | 8,260 → 8,260 |
| Policy evaluations | 1,652 → 1,652 | 16,520 → 16,520 |
| Directory walks | 1 → 1 | 10 → 10 |

In the original detailed sample, mapping hashes accounted for 0.0594 seconds
in one check. Opening the database connection took 0.0013 seconds in the
ordinary sample. This led us to start with the repeated mapping work.

Two ordinary local samples took 0.235–0.236 seconds before and 0.159–0.161
seconds after for one connection and authorization. Ten took 2.396–2.423
seconds before and 1.576–1.683 after. Other jobs ran concurrently. These
samples describe this diagnostic only. They cannot establish a speedup for
a full build or estimate national throughput.

Memory added by the change is bounded by three definitions. The number of
checks per file across a whole run still matters. If ten times as many files
each trigger a walk of a tenfold larger folder, directory work can grow a
hundredfold. [Issue #49](https://github.com/jamiethompson/postcod.es/issues/49)
remains open for that reason. No change to national execution is implied.

## What a restart saves

We measured the [last-file failure and restart](../../../../tests/test_v4_native_names_intake.py)
at `b6894df` and `42da879`. One worker admitted 818 of the 819 invented
Names tiles before the last one failed. The restart used two workers.
They verified and reused the 818 tiles and seven other input files, then
recovered the remaining tile. Both revisions retained 820 records, excluded
one and returned receipt
`cc524770280140652d2ac9c473a36be444d1ee251df3c2b169b3d3e9d07191a6`.

| Input tasks | Physical connections before → after | Setup statements before → after |
| --- | ---: | ---: |
| First attempt | 2,479 → 2,479 | 19,832 → 19,832 |
| Restart | 1,653 → 828 | 13,224 → 6,624 |
| Both phases | 4,132 → 3,307 | 33,056 → 26,456 |

Each new input needs a probe, a lease and a write. A separate connection
records the failed attempt. Each reused input now saves one connection.
[The transaction that verifies the copy also records it](../m2/execution.md#recording-reuse-while-permission-is-still-current).
The one miss still needs all three.

### What the counters include

Both runs used CPython 3.15.0, PostgreSQL 18.2 and PostGIS 3.6.2 on Apple
Silicon. We left `V4_INSTALLED_CLI` unset so both `run_lock` calls used the
instrumented checkout. We counted physical `psycopg.connect` calls and cursor
executions from entry to `PostgresStore.connect` until it yielded the
connection, grouped by phase and worker stage. Each connection ran eight
setup statements. Each phase used four additional connections for policy
and run management outside the input tasks. The counts exclude test setup,
migrations and post-run assertions.

| Input tasks | Opening connections, seconds before → after | Opening plus setup, seconds before → after |
| --- | ---: | ---: |
| First attempt | 3.780 → 3.201 | 6.265 → 5.032 |
| Restart | 2.273 → 1.111 | 4.125 → 1.815 |

These are sums across calls. Workers overlap and concurrent load differed
between the two runs. Use the counts to assess the change. These timings
cannot predict national throughput.

In a separate Python call profile of `b6894df`, the installed CLI restart
returned the same receipt. The parent process performed 2,481 directory
checks during lock validation and the installed restart performed 832.
Resolving the request added one more. The next scaling question is how
often a healthy run must check every file in the folder.
