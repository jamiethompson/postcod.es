# Independent native GeoPackage review

Reviewer: Morgan. Date: 19 December 2026. Task: [#45](https://github.com/jamiethompson/postcod.es/issues/45).
Implementation: [native reader](../../../../pipeline/src/pipeline/v4/adapters/native_geopackage.py).
Contract: [source audit](source-audit.md) and [reader delivery boundary](geopackage-readers.md).

The initial review covered commit `d498f4c3c1817dbe7994529974d02dc282c8ee20`.
One P1 finding was independently reproduced and then closed by
`524c6cd42ba3c9d78eb92c5581774ce81bc94dee` (applied without changes as
`432ba0d` in the review worktree). No additional blocking finding remains in the
reviewed standalone decoder scope. This is a named independent agent review;
it does not claim separate human approval or native intake acceptance.

## Finding and correction

**P1 — finite coordinates outside the supported delivery extent were accepted.**
At the original commit, `_validate_batch` in `native_geopackage.py`, lines
194–201, checked decoded validity, finiteness and optional envelope containment
without checking the supported GB delivery extent. Both products admitted an
invented LineString from `(1000000000, 1000000000)` to
`(1000000001, 1000000001)`, with no header envelope, and emitted typed
EPSG:27700 EWKB.

The retained independent test
`test_finite_geometry_outside_supported_delivery_grid_is_rejected` exercises
both products with an endpoint below either lower bound, above either upper
bound, or at a billion metres. All ten cases failed because the original
reader accepted the feature. The correction checks decoded extrema against
inclusive easting 0–700000 m and northing 0–1300000 m and now rejects every case
with `coordinate_invalid`. Separate positive tests retain both boundary corners.
The numerical extent is supported by the
[OS national-grid repository](https://github.com/OrdnanceSurvey/OS-British-National-Grids#coverage).
It is a delivery guard, not a proof of country, land containment, permission or
the mathematical projection's complete domain.

## Independent fixture evidence

[The independent suite](../../../../tests/test_v4_m3_geopackage_independent.py)
constructs SQLite tables from the captured current Open USRN/Open Roads metadata
and writes its own binary geometry fixtures. It imports neither the reader's
schema constants nor the implementation author's fixture helpers. Every feature
and identifier is invented. No real feature download or scan was performed.

The suite has 11 tests. On the original runtime, its only failures were the ten
extent subcases above. After the correction, all 11 tests passed on CPython 3.15
with an owned PostgreSQL 18/PostGIS cluster; the observed run took 0.939 seconds.
The test environment supplies dependencies while the tests load the exact
review-worktree runtime. This is not an installed CLI acceptance result.

The passing checks establish:

- Original signed integer feature keys remain distinct and ordered, including
  nonconsecutive, zero and negative keys. Repeated USRNs and road identifiers
  remain separate feature evidence. Original geometry bytes and SQLite REAL
  values survive repeated reads; original file digests remain unchanged.
- Independent header/body endianness combinations and optional XY envelopes
  produce the expected little-endian EWKB. The
  [OGC binary encoding rules](https://www.geopackage.org/spec140/index.html#_geometry_encoding)
  distinguish these two byte-order declarations. Containing envelopes are
  accepted; envelopes excluding a decoded coordinate fail.
- Invalid magic, version, flags, SRID, dimensional declarations, envelopes and
  truncated bodies fail. Nested wrong-family, nested SRID, nested Z, bad byte
  order, impossible element counts, non-finite coordinates and trailing bytes
  also fail through actual PostGIS decoding. MultiLineString is admitted only
  for Open USRN; Open Roads remains LineString-only.
- Duplicate or contradictory consumed metadata, substituted CRS definitions,
  changed columns, hidden/generated columns and replacement views fail.
  The broader audited Open USRN `GEOMETRY` declaration is preserved without
  admitting arbitrary feature families.
- The five accepted USRN street-type strings agree with the current
  [publisher values table](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-usrn/os-open-usrn-technical-specification/street-type).
  Unknown tokens fail. Road names, alternative names and their language tokens
  remain separate, as specified by the
  [publisher RoadLink attributes](https://docs.os.uk/os-downloads/products/transport-network-portfolio/os-open-roads/os-open-roads-technical-specification/feature-types/roadlink).
  Missing names remain null; route numbers do not become names, segment GUIDs
  do not become whole-road TOIDs, and no postcode or USRN is invented for Roads.
- A bad row in the second 32-row batch fails before any row from that batch is
  yielded. Earlier yielded rows do not constitute a successful complete input.
  The failed iterator closes, source bytes remain unchanged and the caller's
  PostgreSQL connection remains usable. Oversized rows and active SQLite
  sidecars are refused. Error messages do not echo the invented private marker.

Reproduction, from the repository root with the required dependencies installed:

```sh
PYTHONPATH=pipeline/src:tests V4_TEST_POSTGRES_BIN=<owned-postgresql-bin-directory> \
  python -m unittest test_v4_m3_geopackage_independent -q
```

## Limits retained by this review

The decoder deliberately supports two-dimensional line families. This review
does not establish the actual geometry distribution of the national packages,
complete GeoPackage standards conformance, coverage, matching, or publication.
Unconsumed Roads classifications, topology references and length semantics are
preserved with storage-type checks, not certified as semantically valid.

The row cap, SQLite cache configuration and 32-row processing path are bounded
by inspection and fixture behavior; no RSS, disk, WAL or throughput benchmark
is claimed. Read-only/immutable SQLite opening assumes the caller has secured
the source against concurrent writers. Complete source byte reconciliation,
late-failure rollback, lossless JSON representation of native REAL/BLOB values,
rights checks, durable restart and native CLI admission remain integration gates.
The reader neither authenticates a claimed release nor mutates original inputs.

Only this report and the independent test file are reviewer-authored changes.
The runtime correction belongs to Alex. V3, M0 evidence and M2 fixture behavior
are outside this change.
