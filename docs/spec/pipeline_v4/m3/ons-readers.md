# Native ONSPD and NSUL readers

Consumed ONSPD grid points must fall within the inclusive supported British
National Grid delivery extent: easting 0–700000 m and northing 0–1300000 m,
as published by [Ordnance Survey's grid dataset](https://github.com/OrdnanceSurvey/OS-British-National-Grids).
These bounds reject impossible delivery values; they neither prove land/country
containment nor define the mathematical projection's full domain. Grid quality 9
still produces no consumed point. NSUL's unused coordinate cells remain opaque.

Owner: Grace. Delivery: [issue #40](https://github.com/jamiethompson/postcod.es/issues/40).
Prerequisite: [source audit](source-audit.md) and [independent acceptance](acceptance.md).
The standalone readers in `pipeline/src/pipeline/v4/adapters/native_ons.py` decode
reviewed native CSV shapes. Native lock/intake integration and complete M3
acceptance remain separate work. V3 and the original source archives are unchanged.

## Supported source contracts

| Product | Admitted delivery | Evidence |
| --- | --- | --- |
| ONSPD | November 2026, 55 ordered columns, UTF-8 without BOM; individually named non-BT area CSVs | [Inspected headers](source-audit-evidence/ONSPD-current-schema.json), [full archive roster](source-audit-evidence/ONSPD-current-roster.json) |
| NSUL | September 2026, AddressBase epoch 128, 29 ordered columns, UTF-8 BOM in each regional header; eleven named regional CSVs | [All eleven headers](source-audit-evidence/NSUL-current-schema.json), [full archive roster](source-audit-evidence/NSUL-current-roster.json) |

Each member is checked against the current exact ordered header. The ONSPD audit
sampled seven permitted headers; this reader's check is repeated for every member
actually opened. The mixed national UK CSV and the BT area CSV are unsupported.
The ONSPD member list identifies archive data members, not proof of complete
coverage, allocation or per-member postcode membership. In particular, accepting
SPECIAL syntax does not establish that a permitted selected area collection
contains the corresponding directory record.

`expected_release(product)` identifies the supported publication. NSUL's descriptor
also retains its separate AddressBase release date, **25 June 2026**, and Code-Point
Open vintage, **May 2026**. Its September publication is not a claim that all inputs
were current in September. Supplying this descriptor does not authenticate an
archive: the eventual lock must bind the actual original bytes and evidence.
Other releases, old geography headers, renamed fields and extra columns fail.

The public ONSPD and NSUL ODT guides used to resolve semantics were independently
checked against the captured SHA-256 values
`77916b88ae9966c0cef41379e3e7edafc2240849a490397defa42791432c74b6` and
`bfd5605fec12dc937ab04152a1434afa4d982f82a1ae2f8abf5999d5ed56ae4a`.
Annex A of each guide defines the consumed fields; NSUL's release information
separates the three vintages. No additional source records were inspected for
this implementation.

## Intake and retained evidence

`read_rows(stream, product=..., member=..., release=...)` takes a caller-owned
binary stream and yields `(logical_row_number, native_cells, typed_cells)`.
Numbering starts at one after the header, independently for each member. The
caller must bind that number to the immutable member identity; row one in two
regional members is two pieces of evidence. Every admitted native cell remains
available without changing its spelling. Typed names translate consumed supplier
fields once. Other geography cells remain opaque, so preservation must not be
mistaken for validation of every geography's semantic domain.

`validate_nsul_members(members)` checks the complete eleven-member data roster,
including missing, duplicated or unexpected members, without imposing input list
order. Per-member readers do not claim that a collection is complete. Original
member hashes, selection rights, grants and roster reconciliation remain required
at admission; the decoder does not replace them. Source records must not be sent
to these readers until acquisition/filtering/retention permission is established.

Both products inspect postcode/country routing before constructing a retained
native record or consuming unrelated fields. Consistent BT/NI rows yield only
`(row_number, None, {"excluded": True})`; source cells are removed even from the
suspended reader's local variables. A BT prefix with non-NI country, or NI country
without matching BT presentations, fails with a redacted territory conflict.
Unknown or blank country fails explicitly. No country is inferred from an area
or NSUL regional filename. This is a decoder exclusion signal, not permission to
publish exclusion counts or unrestricted diagnostics.

## ONSPD decisions

- `pcd7`, `pcd8` and `pcds` must normalize to the same supported ASCII postcode.
  Source padding survives in native cells. `postcode_norm` is the compact key;
  `postcode` is the single-space display form.
- `dointr` is required and calendar-valid `YYYYMM`. Annex A only permits blank
  `doterm`; a blank introduction is rejected. Termination is either blank or a
  valid month no earlier than introduction. Dates describe the most recent
  occurrence; this reader neither creates earlier lifetimes nor proves current
  membership at a different source vintage.
- Country codes map explicitly to ENG/WLS/SCT. GY/JE/IM require their corresponding
  country evidence and retain their separate territory. GIR syntax with valid GB
  country becomes SPECIAL; this does not classify it as streetless or active.
- `east1m`/`north1m` are paired optional integer metre coordinates. Quality 9 nulls
  the typed grid pair with `grid_unavailable`; a blank pair has `source_blank`.
  Quality codes are exactly 1–6, 8 and 9. The decoder preserves imputed, sector-mean
  and historic quality rather than promoting them to precise spatial evidence.
  Downstream C0 spatial eligibility remains a separate stricter gate.
- Geographic coordinates are paired plain decimals. The exact unavailable
  latitude/longitude pair, 99.999999/0, becomes two nulls with `source_sentinel`.
  Zero longitude by itself is valid. Incomplete pairs, non-finite or out-of-range
  values and a latitude sentinel with nonzero longitude fail. Blank pairs remain
  explicit missing data. Crown Dependencies must have blank grid coordinates and
  no available geographic point, as specified by the guide.
- `usrtypind` becomes `small_user` or `large_user`. Neither user type nor missing
  street/property information establishes a PO box or non-geographic status.

## NSUL decisions

UPRN is a positive decimal identifier within the guide's range
1–999999999999. A blank `PCDS` retains the UPRN and verified country, with null
postcode fields and `postcode_missing_reason=absent_from_code_point_open`.
It does not manufacture a postcode or remove the property from source evidence.
A present postcode is normalized and routed using `CTRY26CD`; an island record
is incompatible with the documented GB delivery.

`GRIDGB1E` and `GRIDGB1N` remain native opaque cells. They are not needed for the
UPRN/postcode association, are not emitted as typed points and are not made a
prerequisite of that association. This is not a claim that the guide specifies
nullable coordinates: Annex A describes them as numeric. Any future geometry
consumer must add the corresponding schema/range/CRS checks before use.

The reader preserves repeated rows, exact relationships repeated across members,
and competing postcode assignments for the same UPRN as separate evidence.
It does not count votes or choose a winning assignment. Later matching must
deduplicate relationships while retaining parents and leave conflicts unresolved;
these reader tests do not establish that later behavior, durable restart or
recovery. NSUL also includes current and previous UPRNs, so a decoded row is not
by itself a current property vote.

## Bounds and verification

The explicit supported shape is one physical CSV line per record, at most 8192
bytes including its terminator. Reads request at most 8193 bytes, allowing an
oversized row to be refused without reading the remaining member. No whole-stream
read, eager row collection, process-global CSV limit change or new dependency is
used. Quoted commas/quotes are supported; embedded-newline records are refused.
Header-only members return no rows, leaving empty-source admission to the caller.
The stream stays open and owned by the caller. Unknown source/release/member
metadata fails before reading source bytes.

The invented, network-free tests in `tests/test_v4_native_ons.py` pass **11 tests
plus 88 subtests**, with zero failures or skips, under CPython 3.15.0. They check
captured header digests and rosters, date and routing conflicts, coordinate
sentinels, blank NSUL postcode retention, independent member positions, source
preservation and bounded lazy reads. Identical input bytes yield identical record
positions and values. This adds no change to M2 fixture identities or matching.

Run the focused checks with:

```sh
python -m pytest tests/test_v4_native_ons.py -q
```

Installed-package/native CLI ingestion, independent review, source mutation
checks, complete selected-member reconciliation, restart, database throughput,
WAL/disk budgets and national coverage remain integration acceptance gates.
