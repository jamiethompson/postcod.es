# What one Open Names permission check costs

A tile is a file covering one geographical area. The 819 Open Names tiles
normally share the same column mapping, parser and field selection. Before
this change, the pipeline calculated a fresh fingerprint of each of those
three definitions on every tile, even when all three were identical.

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
