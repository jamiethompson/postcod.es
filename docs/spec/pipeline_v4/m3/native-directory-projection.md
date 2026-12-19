# Native directory projection checkpoint

This is the first bounded component of [native domain integration #50](https://github.com/jamiethompson/postcod.es/issues/50).
The D transform accepts admitted ONSPD facts by projecting the existing
`directory_base` fields before comparing duplicate histories or writing output.
Supplier-only fields, including `user_type`, `grid_missing_reason` and
`geographic_missing_reason`, remain in the original source relation and the
source evidence referenced by the directory claim. They are not extra directory
columns. A large-user postcode does not become non-geographic by inference.

Previously the fixture-shaped transform spread every typed supplier field into
the strict directory relation. Three invented native cases reproduced rejection:
ordinary native records failed `schema_mismatch`, and two records differing only
in an unconsumed user-type fact produced a false directory-fact conflict. The
projection corrects that boundary without adding columns, aliases, migrations or
a generic mapping layer. Current status is still derived from the existing
introduction/termination-month rules; consumed coordinate or lifetime conflicts
still fail. Unknown place/admin enrichment stays null rather than copying opaque
supplier codes into unrelated display fields.

## Evidence and verification

`tests/test_v4_native_directory.py` first runs the actual authorized native I
executor, then tests D against those admitted source tables. One native row
produces one directory row and one source parent; two records with equal
projected facts retain two source parents and one directory row. Native
termination, unavailable coordinates and BT exclusion survive the projection.
Conflicting consumed coordinates still fail with `directory_lifetime_overlap`.
All source-only facts remain reachable in evidence; no input is rewritten.

Before the change: three failing native projection cases and one passing
conflict refusal. After the change: the four native cases plus the existing M2
transform suite pass **33 tests and 39 subtests in 16.05 seconds**, zero failures
or skips, on Python 3.15.0 and an owned PostgreSQL 18.2/PostGIS 3.6.2 cluster.
The original golden counts, shares and lineage regression cases remain green.
This is component/source-module evidence, not a final newly installed runtime
or independently reviewed complete native build.

Determinism is unchanged for projected fixture facts: ordering and tie-breaks
remain explicit; set membership selects fields without determining row order.
Native source-only differences remain in distinct evidence parents while the
directory fact is deduplicated. The D code fingerprint changes and therefore
requires newly resolved descriptors for D and its dependent nodes. Source bytes,
native intake logic and relation schemas are unchanged.

Complete native execution is still refused before matching. This checkpoint
does not implement native property-pair reconciliation, name/language selection,
temporal alignment, positive native support or full candidate acceptance. Those
remain explicit #50 work; no all-source publication date is being treated as an
underlying observation or relationship-validity date.

## Directory parent grouping and bounded writes

The PR #53 scaling follow-up removes the Python scan of every source history
for each selected postcode. D now groups `(directory, evidence_id)` parents by
`postcode_norm` during the existing source pass, then looks up the complete
parent group for each selected row. Grouping occurs before the SQL as-of
selection: duplicate observations, retired lifetimes and future lifetimes all
remain parents of a selected postcode. `Evidence.derived` still deduplicates and
canonically orders parent identities. The existing SQL selection, overlap and
consumed-field conflict checks are unchanged.

For H histories and K selected keys, parent collection changes from H*K
postcode comparisons to H grouping visits plus visits to the selected parent
groups. The additional grouping storage is O(H). This describes the Python
parent collection only; it does not claim that the existing SQL overlap checks,
evidence canonical sorting or complete native build are linear or streaming.
D reuses the relation schema loaded at entry for its blank row template and
passes at most 500 directory rows per call to the existing insert helper. That
helper still checks the pinned schema on each batch. Directory insert calls
change from K to ceiling(K/500); there is no dependency, configuration switch or
new shared abstraction.

`tests/test_v4_native_domain_independent.py` admits invented native ONSPD data
once for each of 100 and 1,000 distinct postcodes. Every key has a retired
history, two equivalent current histories with different supplier user types,
and a future history. The tests count source/parent visits and postcode
comparisons, schema/template loads and directory insert calls, without a timing
threshold:

| Distinct keys | Histories | Original full-scan comparisons | Grouping comparison bound | Source / selected-parent visits | Original / batched insert calls |
| --- | --- | --- | --- | --- | --- |
| 100 | 400 | 40,000 | <=500 | 400 / 400 | 100 / 1 |
| 1,000 | 4,000 | 4,000,000 | <=5,000 | 4,000 / 4,000 | 1,000 / 2 |

Both new tests fail against the original D implementation at the comparison
bound (40,000 and 4,000,000 observed comparisons). They pass with grouping,
one entry schema/template load, a 100-row batch or two 500-row batches, and
four source parents per directory claim. Forward and reversed physical source
reads use the same admitted input IDs and row numbers, rather than rewriting
or re-admitting a reordered file. Sorted directory, evidence and parent-relation
digests match between those reads. Source identities and consumed-field
conflict behavior are preserved; only D's code fingerprint and dependent
resolved descriptors change.

Verification uses source modules with the pinned Python 3.15.0 runtime and an
owned PostgreSQL 18.2/PostGIS 3.6.2 cluster. The six independent domain tests,
four native directory tests and 29 M2 transform tests pass (39 total, no failures
or skips; three separate invocations). This is bounded component evidence, not a
fresh installed-wheel validation or national performance benchmark. Complete
native execution remains gated as described above.
