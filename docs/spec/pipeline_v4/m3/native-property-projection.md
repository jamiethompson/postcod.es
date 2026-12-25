# Native property-pair projection checkpoint

Part of [native domain integration #50](https://github.com/jamiethompson/postcod.es/issues/50).
U now projects only `(uprn, postcode_norm)` from admitted NSUL records and
`(uprn, usrn)` from admitted LIDS 11 records. Supplier version, country and other
native fields remain in source evidence; they are not extra pair-relation
columns. The existing PostgreSQL grouping deduplicates pairs and retains every
lawful original source parent, including equal row numbers from different files.

A native NSUL UPRN whose postcode is absent from Code-Point Open cannot be
assigned to an invented postcode or inserted as a null pair. U retains its
source claim and a `property_unassigned/1` derived claim with the original UPRN,
the explicit `postcode_missing_reason` and one source parent. It creates no
property/postcode pair for that record. This is retained unassigned evidence,
not a malformed-row rejection, and does not reduce the denominator of any
actually known postcode assignment. A property with other known assignments
still appears in those pairs under the existing rules.

## Verification and limits

Two tests in `tests/test_v4_native_property_pairs.py` first reproduced strict
relation-schema failures in the former fixture-shaped transform. They now
exercise U against actual registry-admitted native NSUL and LIDS source tables:

- Eleven NSUL files contain 44 retained rows with two known postcode assignments
  and one unassigned row per member. Three duplicate LIDS rows supply one
  property/street pair. U produces exactly two postcode pairs and one street
  pair while preserving all 47 source-record identities.
- The two postcode-pair claims retain 22 and 11 original parents; the street
  pair retains three. Eleven separate unassigned claims retain their original
  member-local coordinates, UPRN and missing-data reason.
- An all-unassigned NSUL roster produces zero property/postcode pairs, keeps all
  eleven unassigned claims, and still retains the independent street relation.

Together with native directory and existing M2 transforms, **35 tests and 39
subtests pass in 19.99 seconds**, zero failures or skips, on Python 3.15.0 and
owned PostgreSQL 18.2/PostGIS 3.6.2. Original golden pair counts, denominators,
duplicate handling, shares and lineage tests remain green. These are component
tests, not final installed acceptance of this changed runtime.

The U code fingerprint changes; its outputs and downstream descriptors must be
resolved against the new implementation. Original I records and source inputs
are unchanged. Stable SQL grouping and source-parent identities preserve
determinism; no new relation schema or migration is introduced.

U retains the existing provisional pair/conflict representation. This does not
certify that a native relationship is currently valid or that it can vote: the
remaining D/E lifetime and source-date checks, naming integration and end-to-end
acceptance are still required. Complete native builds remain refused. In
particular, an unassigned property does not create a property_total for an
unknown postcode, and a deduplicated pair does not by itself establish eligible
named support.
