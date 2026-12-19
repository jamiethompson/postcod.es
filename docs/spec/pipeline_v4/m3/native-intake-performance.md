# Native per-member intake measurements

Alex ran the committed [measurement helper](../../../../scripts/v4_registry/measure_native_intake.py)
at `384a7a8` using invented LIDS role-11 CSV and Open Roads GeoPackages. Each
product/size ran in a fresh Python process and new owned, socket-only PostgreSQL
cluster. No existing database, real source rows or national archive is accepted
by the helper. [Raw receipts and their digests](native-intake-measurements/environment.json)
retain every phase, input digest, engine identity and source revision.

The host was an Apple M4 (10 logical CPUs, 16 GiB memory, Mac16,1), macOS arm64,
Python 3.15.0 / Unicode 17 and PostgreSQL 18.2 / PostGIS 3.6.2. Other acceptance
and measurement processes ran concurrently. These are single diagnostic samples;
they establish observed scaling and receipt parity, not isolated speed budgets.
`tracemalloc` ran during each measured phase and adds timing overhead. Fixture
generation and cluster setup are outside phase timings. The original runtime
bytes are the combined `1ef658a` checkpoint; later review/helper commits do not
change that runtime.

| Source | Rows | Original bytes | Audit seconds | Fresh COPY seconds | Verify seconds | Warm verify seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 1,027,908 | 0.46 | 0.67 | 2.94 | 2.90 |
| LIDS 11 CSV | 100,000 | 10,477,910 | 4.59 | 6.81 | 30.37 | 29.38 |
| Open Roads GeoPackage | 10,000 | 3,190,784 | 0.74 | 1.76 | 9.71 | 9.62 |
| Open Roads GeoPackage | 100,000 | 31,617,024 | 7.17 | 17.60 | 99.43 | 97.64 |

Audit exhausts the bounded native reader and reconciles the original source
receipt. COPY loads a new source relation. Verification rereads the source,
compares stored rows and computes the semantic/lineage/physical receipts. Warm
verification repeats those integrity checks; it does not claim zero source reads.
Fresh means new tables, not an operating-system cold-cache experiment.

| Source | Rows | COPY traced peak bytes | Verify traced peak bytes | Whole-process peak RSS bytes |
| --- | ---: | ---: | ---: | ---: |
| LIDS 11 CSV | 10,000 | 203,544 | 2,819,760 | 58,605,568 |
| LIDS 11 CSV | 100,000 | 203,526 | 2,822,885 | 49,168,384 |
| Open Roads GeoPackage | 10,000 | 2,372,806 | 11,461,358 | 84,574,208 |
| Open Roads GeoPackage | 100,000 | 2,336,030 | 11,461,309 | 83,640,320 |

The tenfold row increase did not produce proportional Python allocation growth
in these paths. The bound still depends on maximum row size, the 32-feature
geometry batch and 512-row receipt batch. RSS is the entire client process's
lifetime high-water mark, including setup/imports; it is not Python-only or
server memory. PostgreSQL memory and peak disk usage were not measured.

## Failure, recovery and resource limits

Each run next supplies an incorrect locked EOF count after all rows have been
copied. The expected `input_digest_mismatch` leaves zero rows in that attempt's
destination. A retry with the correct unchanged input succeeds. Fresh, warm and
recovered semantic, lineage and physical digests are exactly equal in all four
samples; counts alone are not the equality check. Original source hashes remain
unchanged. The raw receipts retain the exact identities and timings.

For 100,000 rows, the CSV failure/recovery COPY phases took 6.84/6.80 seconds;
the spatial phases took 16.79/16.69 seconds. Failed work still consumes WAL and
may leave reclaimable storage. Each phase records database-size snapshots and
owned-cluster WAL insert-LSN growth. For example, fresh COPY generated 72,326,984
WAL bytes for CSV and 124,676,360 for spatial rows. These totals include any
background cluster activity; read verification must not be described as zero-WAL
merely because the application issues no writes. Database size can also reflect
vacuum/reuse between phases, so snapshots are neither disk peaks nor additive
allocation totals.

This extends the earlier [receipt-only memory measurement](streaming.md) to
native audit, COPY, reread verification and rollback/retry. It does not measure
the whole executor, its complete-roster authorization overhead, downstream
matching, installed-command launch cost or national completeness. The separate
819-tile acceptance and final installed/hosted suites remain required. No new
engine, dependency, runtime switch or source permission follows from this helper.

Reproduce one sample per fresh process using the locked V4 interpreter:

```text
python scripts/v4_registry/measure_native_intake.py --product lids_11 --rows 100000 --postgres-bin POSTGRES_BIN --output NEW_RECEIPT.json
python scripts/v4_registry/measure_native_intake.py --product os_open_roads --rows 100000 --postgres-bin POSTGRES_BIN --output ANOTHER_NEW_RECEIPT.json
```

Use 10,000 rows for the smaller samples. Output files must not exist; preserve
prior receipts and compare new samples explicitly. These commands generate only
invented fixtures and always create and stop their own database cluster.
