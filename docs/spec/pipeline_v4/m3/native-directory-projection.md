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
