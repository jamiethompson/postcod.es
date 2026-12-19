# Audited LIDS reader

Tracks [issue #38](https://github.com/jamiethompson/postcod.es/issues/38), with
the [independent source-contract review](acceptance.md#independent-lids-contract-review--19-december-2026)
as its prerequisite. The first implementation is a bounded source reader in
`pipeline/src/pipeline/v4/adapters/native_lids.py`. Registry admission, native
execution descriptors and cross-source matching integration remain separate work;
this reader alone does not complete issue #38 or M3.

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

## Intake and determinism boundary

The caller must still bind immutable CSV and metadata bytes to input identity,
verify the exact member roster and current grants, and reconcile record counts
before atomic registry admission. Reading rows confers no new source permission,
territory permission or national-run authorization. Native records must not be
persisted before those checks. Cross-source currentness remains explicit: role 11
can contain provisional and historical properties, and the latest NSUL and LIDS
releases have different source vintages.

The reader keeps one bounded row at a time and preserves source order. Identical
bytes and metadata yield identical records. This does not yet prove bounded
memory for registry materialization, reuse verification or downstream matching.
M2 fixture dispatch and golden identities remain unchanged by the standalone
reader. Integration will require new pinned semantic descriptors rather than
silently changing an old lock's meaning.

## Verification

Initial implementation tests use invented identifiers in the audited native
layout, never copied source rows or live downloads. They cover both roles,
optional versions, leap days and malformed dates, integer bounds, mismatched
correlation direction, exact headers, malformed CSV/UTF-8, metadata rejection
before source reads and lazy bounded reads. Independent tests and execution
receipts are recorded in the delivery PR; parser-only evidence is not installed
native-intake acceptance.
