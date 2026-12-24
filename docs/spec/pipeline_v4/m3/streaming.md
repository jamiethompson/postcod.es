# Bounded intake receipt verification

Issue [#42](https://github.com/jamiethompson/postcod.es/issues/42) removes relation-wide Python buffers from verification of the `source` and `quarantine` outputs of intake. It completes the bounded verification step used by the [native LIDS reader](lids-reader.md), without extending native execution beyond intake.

## Behavior and determinism

`identity.ordered_relation_chunks` emits the existing [C0 logical stream](../contracts/identity-v1.md): the schema digest and newline, followed by one normalized canonical JSON row and newline at a time. Schema validation, exact row types and key comparison are shared with `relation_bytes`. The latter still sorts arbitrary input by normalized keys. No descriptor, stream byte, semantic digest or binary COPY format changes.

The ordered encoder checks every adjacent pair **after NFC normalization**, rejecting duplicates and decreasing keys. Integer, boolean, JSON, fixed-scale decimal, direction and null ordering retain the existing comparator. A consumer must exhaust the iterator successfully before admitting a receipt; receiving its header or some valid rows is insufficient.

`materialization.verify_relation` uses a transaction-scoped PostgreSQL server cursor with a fixed 512-row batch for `source` and `quarantine`. It validates contract constraints, hashes chunks incrementally, counts rows and closes that cursor before the existing ordered binary COPY pass. Failures return no receipt and close the cursor. Column types/nullability, durable-table checks, binary COPY hashing and relation-specific constraints remain enforced.

Native member-to-table validation also sets each named cursor's `itersize` to
512 and consumes one iterator through the final extra-row check. Calling
`fetchone()` on a named cursor sends one `FETCH` per row; changing only
`itersize` would not batch those calls. Names and ONS retain independent source
and sanitized quarantine iterators, each with its own 512-row bound. Reusing the
same iterator at EOF detects extras already buffered in a partial batch as well
as extras in the next batch. Original member byte/hash/stat/count reconciliation,
record-by-record scope checks and admission transactions remain required. See
[the measured validation change](native-intake-performance.md#bounded-native-validation-fetches)
for operation counts, receipt parity and remaining limits.

This path requires ASCII text order keys: `source.input_id`, and `quarantine.input_id`, `source_record`, `rule_id`. Existing intake uses digest identifiers, `row:N` coordinates and internal rule identifiers. PostgreSQL `COLLATE "C"` and canonical NFC order agree for these values. Non-ASCII keys fail explicitly. Non-key source text, JSON and quarantine diagnostic text still support Unicode normalization. Other relations retain the existing complete normalized sort because unrestricted text can change relative order under NFC; for example decomposed `é` sorts before `z` in raw bytes but normalized `é` sorts after it.

Client memory is bounded by a cursor batch plus the largest row and canonical row chunk, rather than total relation size. PostgreSQL still owns the ordered query and may sort or spill; this change does not claim constant server memory, cap individual JSON row sizes, or make downstream matching stages bounded. Native source reading, COPY and source validation already stream in the native intake path; fixture-only validation and later stage closure logic retain their existing behavior.

## Acceptance evidence

On the isolated local PostgreSQL 18.2 / PostGIS 3.6.2 environment with Python 3.15.0 and Unicode 17:

- 14 tests and 63 subtests passed for the new streaming cases and native LIDS intake regressions.
- 65 tests and 185 subtests passed across streaming, policy planning/canonicalization and M2 transforms.
- Frozen C0 vectors passed unchanged, including both positive relation streams. The documentation oracle deliberately supports a narrower fixture ordering subset; descending and nullable key behavior is tested against the full identity contract separately.
- Tests cover empty relations, more than two cursor batches, canonical and binary receipt parity, numeric decimal ordering, nullable directions, invalid types/decimal spellings, normalized key collisions, decreasing order, late failures, cursor cleanup, positive/nonnegative constraints and preservation of the general Unicode sorting path.

## Increasing-size measurement

The manual fixture mode in `tests/test_v4_streaming.py` runs one size in a fresh process and creates its own disposable socket-only database. `--baseline` loads only the previous verifier module from checkpoint `b435301`; both modes use the same interpreter, dependencies and byte-compatible canonical encoder. It generates `source` rows in PostgreSQL with a 64-character input ID, increasing row number, null optional columns and a JSON object containing an invented decomposed name, 128-character payload and row number. No files or national sources are downloaded.

Measurements below were taken on macOS Darwin 25.1.0 arm64, Python 3.15.0, PostgreSQL 18.2 (Homebrew), on 2026-12-19. Elapsed time includes semantic verification and binary COPY with `tracemalloc` enabled; it excludes fixture creation and startup. Python peak tracks allocations during verification. Process RSS is the fresh client's lifetime high-water mark, including imports, and excludes PostgreSQL. These are diagnostic observations, not timing thresholds or national-throughput estimates.

| Rows | Verifier | Seconds | Rows/s | Python peak MiB | Client peak RSS MiB |
|---:|---|---:|---:|---:|---:|
| 1,000 | before | 0.0830 | 12,041.5 | 1.722 | 47.453 |
| 1,000 | after | 0.0764 | 13,091.1 | 0.723 | 45.500 |
| 10,000 | before | 0.7690 | 13,003.4 | 17.594 | 81.594 |
| 10,000 | after | 0.7214 | 13,861.2 | 0.795 | 45.609 |
| 100,000 | before | 7.8734 | 12,701.0 | 176.540 | 375.438 |
| 100,000 | after | 7.1577 | 13,970.9 | 0.795 | 45.719 |

Every before/after pair had identical row counts, semantic SHA-256, physical SHA-256 and binary COPY byte counts. The latter were 274,914, 2,758,915 and 27,688,916 bytes respectively. At 100,000 rows the semantic digest was `129fd63385f9cb0a260d6f945d2bdc46302ac6ec00591afa1ddab610cec181b9` and the physical digest was `b6a192e379f00d4fb6e24d9e6201a42233438d62a52b02793fdf57709e9ac237`. The 10,000- and 100,000-row streaming Python peaks remain approximately 0.795 MiB; the previous verifier grew with the relation.

To repeat, use the reviewed Python environment, set `V4_TEST_POSTGRES_BIN` to an explicit PostgreSQL 18 tools directory, and run from the checkout. Each invocation writes its complete measurements and receipt digests as JSON:

```sh
python tests/test_v4_streaming.py --measure 1000 --baseline
python tests/test_v4_streaming.py --measure 1000
python tests/test_v4_streaming.py --measure 10000 --baseline
python tests/test_v4_streaming.py --measure 10000
python tests/test_v4_streaming.py --measure 100000 --baseline
python tests/test_v4_streaming.py --measure 100000
```

The baseline command requires checkpoint `b435301` in local history. This is a bounded manual experiment; normal tests contain no elapsed-time or RSS threshold. See the [M3 overview](README.md) and [acceptance scope](acceptance.md) for remaining work.

### Bounded receipt and coverage correction (#59)

Non-intake receipts now stream 512-row named cursor batches through the existing
canonical encoder. Text ordering keys receive an NFC check during the ordinary semantic stream.
If any key is non-NFC, the partial digest is discarded and a transaction-private typed PostgreSQL temporary table
receives a COPY replay with normalized keys; PostgreSQL sorts that relation in C
order. Duplicate normalized keys still refuse admission. The temporary relation
is removed on completion; transaction rollback also removes it. Physical COPY
continues to describe the original table. Candidate coverage hashes stream the
canonical JSON array in raw UTF-8 record_id order, preserving the existing claim.

Scale context: M0 inspected 26,760,151,616 bytes in 18 historical files; the
historical LIDS import was approximately 43 million rows; native Names has 819
tiles. Current relation row counts, skew and maximum row width remain unknown.
At 10x rows, key inspection, validation, hashing and COPY each perform 10x row
work; database sorting grows with ordering cost. Python retains a cursor batch
and a row; PostgreSQL owns sorting and spill space. Non-NFC replay adds one COPY
and one database relation, never a Python national collection. These changes
are a bounded correction, not national or full-819 acceptance evidence.

The correction's fixture checks compare the complete same-input capability
 descriptor and release identity with the previous full-array coverage oracle,
then check canonical coverage parity at 513 and 5,130 lineage rows. A diagnostic
`tracemalloc` run around coverage hashing alone observed 280,489 and 552,675
peak Python bytes respectively (same local Python/PostgreSQL environment as the
correction tests). Input construction and the baseline full-array oracle were
outside the measurement. These are allocation observations, not elapsed-time
claims or national acceptance. Each run uses one ordered named cursor, batches
of 512, and one canonical encoding per row; 10x rows produce 10x encodings and
approximately 10x cursor batches. A 1,026-row non-NFC notices fixture also checks
replay across batch boundaries, semantic equivalence, and temporary cleanup.
