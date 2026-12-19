# Audited LIDS reader

Tracks [issue #38](https://github.com/jamiethompson/postcod.es/issues/38), with
the [independent source-contract review](acceptance.md#independent-lids-contract-review--19-december-2026)
as its prerequisite. The first implementation is a bounded source reader in
`pipeline/src/pipeline/v4/adapters/native_lids.py`. The existing registry now
accepts invented native-format LIDS fixtures through `v4 ingest`; native matching
and national-source execution remain gated. This slice does not complete M3.

## Supported contract

`read_rows(binary_stream, product=..., versions=bytes)` supports `lids_10` and
`lids_11` for the audited December 2026 LIDS Epoch 57 release. It checks the
role-specific versions JSON before reading CSV bytes: filename, release month,
epoch and both identifier sources must match the complete audited metadata.
Role 10 is whole-road TOID to Street USRN; role 11 is BLPU UPRN to Street USRN
from AddressBase Epoch 132. Unknown metadata fields, duplicate JSON keys, changed
epochs and reversed directions fail explicitly. Metadata is at most 4096 bytes.

The CSV requires the exact eight-column `CORRELATION_ID` header in delivered
order. The decoder accepts UTF-8 with or without its initial BOM, CRLF or LF and
standard CSV quoting. Each supported record occupies one physical line, at most
4096 bytes including its terminator. Embedded newlines, invalid UTF-8, wrong
width, blank rows and oversized rows fail without echoing source values. These
bounds are explicit implementation limits, not asserted publisher maxima. A
header-only file yields no records; any required nonempty-source rule belongs to
admission. The caller owns and closes the stream.

Each yield contains the one-based logical data-record number, all original
decoded native cells and translated typed fields. Duplicate records retain
distinct positions. The reader does not deduplicate or aggregate property votes.
The typed relationship preserves `correlation_id`, `version_confidence`, both
`identifier_1_version_*` and `identifier_2_version_*` fields, plus `usrn` and
either `uprn` or `whole_road_toid`.

UPRN and USRN are positive ASCII decimal integers fitting signed 64 bits, without
signs or leading zeroes; no eight-digit USRN width is imposed. Whole-road TOIDs
use `osgb` followed by sixteen ASCII digits. The original correlation text must
agree with both identifier cells and the role. This detects inconsistent
reversal, not a consistently fabricated key and payload.

Empty version cells become null. Nonempty version numbers accept an optional
sign and 1–19 ASCII digits within signed 64-bit range; no positive-version rule
is inferred. The guide establishes optional integer type, while sampled version
numbers were all blank: sign, padding and bounds here are explicit decoder
choices, not observed supplier distributions. Literal `NULL` is unsupported.
Version dates must be valid fourteen-digit `YYYYMMDDhhmmss` calendar values;
their original spelling remains unchanged and no timezone is inferred.
`Version information is correct` is the only supported confidence value for
these two roles. It expresses source-version agreement, not matching certainty.

## Registry intake and determinism boundary

The `v4.native-lids-parser/1` descriptor binds the audited reader code and the
exact SHA-256 of the original versions JSON. Its digest is part of the existing
input envelope, so even a whitespace-only sidecar change requires a new input
identity. The acquisition metadata adds `versions_path`; the CSV and sidecar
both belong to the exact input-directory roster, with missing/extra members,
path escapes and duplicate physical-file identities rejected. No new registry,
lease mechanism or parallel import command is introduced.

Execution currently requires lab, fixture scope, a fixture publisher and an
explicit fixture-only grant. The resolver and executor retain current rights
checks before source reading; admission and reuse recheck authoritative grants.
This does not enable a GB national input under a partial-territory fixture grant.
The original sidecar is checked before the CSV, and CSV parsing and hashing use
bounded reads. Empty required relationship members fail admission. The source
epoch is December 2026 independently of the build date, and cannot establish
current property membership in other source vintages.

Rows are streamed into executor-owned temporary work using PostgreSQL COPY.
Any late parsing, file-change, checksum or count failure aborts the transaction,
so earlier yielded rows cannot become an admitted materialization. Original
member/input identity and logical row number remain distinct. Intake verification
uses an ordered server cursor and reparses the original member, comparing every
native and typed field with the stored row. Current grant checks, immutable
receipts, worker fences and restart/reuse behavior are the existing registry's.

Plans containing native LIDS explicitly report `native_intake_only` and do not
claim a supported full build. `v4 build` rejects them before intake; `v4 ingest`
accepts this bounded fixture scope. The other M2 invented members still complete
the required base-product roster. Cross-source duplicate-vote and currentness
matching is deliberately not inferred from successful intake.

The caller must still bind immutable CSV and metadata bytes to input identity,
verify the exact member roster and current grants, and reconcile record counts
before atomic registry admission. Reading rows confers no new source permission,
territory permission or national-run authorization. Native records must not be
persisted before those checks. Cross-source currentness remains explicit: role 11
can contain provisional and historical properties, and the latest NSUL and LIDS
releases have different source vintages.

The reader keeps one bounded row at a time and preserves source order. Identical
bytes and metadata yield identical records. COPY and native source comparison
are bounded, but the shared relation-receipt encoder still buffers all rows;
end-to-end memory and performance acceptance therefore remains pending. M2
matching semantics remain unchanged. The new intake code changes the pinned
I-transform fingerprint, so new reviewed executable locks are required rather
than silently changing an old lock's meaning.

## Verification

Initial implementation tests use invented identifiers in the audited native
layout, never copied source rows or live downloads. They cover both roles,
optional versions, leap days and malformed dates, integer bounds, mismatched
correlation direction, exact headers, malformed CSV/UTF-8, metadata rejection
before source reads and lazy bounded reads. Independent tests and execution
receipts are recorded in the delivery PR; parser-only evidence is not installed
native-intake acceptance.

The initial database tests additionally prove one/two-worker verified reuse,
versions-only input invalidation, missing sidecars, denial before source reading,
late same-size CSV mutation with COPY rollback, and resume using completed
members. These use owned disposable PostgreSQL/PostGIS databases. Full installed
acceptance and representative performance measurements remain required.
