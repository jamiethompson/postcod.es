# Independent Open Names intake review

Quinn reviewed implementation `cf6e99bc985cad56a9180323d5b861aaf6b008cd`
against the [audited reader](open-names-reader.md) and
[native intake contract](open-names-intake.md). No correctness finding remains in
the inspected source-module boundary. Complete 819-node execution and recovery
remain an acceptance gate pending the separately reviewed authorization scaling
change in [issue #49](https://github.com/jamiethompson/postcod.es/issues/49).

## Executed evidence

Five independent tests in `tests/test_v4_m3_names_intake_independent.py` passed with
11 subtests in 11.84 seconds, zero failures or skips. They use the complete audited
819-name tile roster with invented records, CPython 3.15.0/Unicode 17.0.0 and owned,
disposable PostgreSQL 18.2/PostGIS 3.6.2 databases. Per-member materialization and
reconciliation run directly against private database tables; this is not a claim
that the full executor or installed CLI has completed all 819 intake nodes.

The combined implementation and independent Names reader/intake selection passed
**26 tests and 85 subtests in 40.94 seconds**, zero failures or skips. The full-roster
executor failure/resume case was explicitly deselected pending issue #49.

- Missing, duplicated, reordered or incorrectly fingerprinted parser resources,
  and an invented original-header member name, fail before source audit. Rebinding
  the surrounding parser digest does not make those altered contracts valid.
- Replacing the shared header with an identical-byte file after the first source
  record is yielded fails immutable-file reconciliation even when the replacement
  preserves the original modification time. No receipt is emitted; a subsequent
  complete read of the original bytes succeeds.
- A removed BOM, changed column, extra header record or oversized header is
  refused before the tile is opened, including when the declaration has been
  rebound to the altered header's digest.
- COPY preserves exact native multilingual, decomposed Unicode and quoted
  multiline cells; logical source positions remain 1, 3 and 4 around an exclusion.
  Repeated native identifiers remain distinct source observations. A section
  retains its explicit whole-road relationship, with no invented USRN or language.
  An excluded row contributes only its sanitized receipt, never its original ID,
  name or country text.
- Reconciliation rechecks both declared scope and grant country context. A
  restriction reached after a valid first row fails, closes both named cursors and
  permits a valid retry on the same connection. This check covers the member
  validator; current grant revision authorization remains the executor's separate
  responsibility.

## Remaining gates

The fixture tests preserve full roster and original header identity. They do not
relax the 819-tile requirement to make a partial executor run appear complete.
The implementation checkpoint documents the measured repeated-authorization
cost; its optimization must preserve current rights and integrity checks and must
be followed by complete execution, failure/resume, reuse and installed-package
verification at the integrated revision.

This review does not enable national processing, infer territorial containment
from within-or-nearest country context, establish positive temporal validity for
street support, or approve downstream native matching. Those boundaries remain
explicit in the intake contract. No original source rows, downloads or new source
permissions were required for the independent tests.
