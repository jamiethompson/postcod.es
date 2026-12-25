# Independent native domain component review

Quinn reviewed the D/U/N runtime diff at
`ac9fde4aeffc893b243141bfcb19942ebdb2b111` against native spatial intake base
`39d42d828f2cc8c1228ba643e30ad9f6f47dfbf6`. This review covers the
[directory](native-directory-projection.md),
[property pairs](native-property-projection.md), and
[road geometry](native-road-projection.md) component checkpoints. It does not
approve naming/language or temporal integration, national execution, or release
activation. Full native builds remain refused.

## Independent adversarial cases

`tests/test_v4_native_domain_independent.py` creates invented native ONS and
LIDS members, resolves their locks, registers their fixture grants and admits
sources through the actual I executor before calling D/U/N as components.

- D produces identical directory, evidence and parent rows when admitted source
  iteration and the parent dictionary are reversed. Equal directory facts with
  distinct supplier user types retain two source parents; a future postcode
  remains absent from current directory output.
- A consumed latitude conflict still fails `directory_lifetime_overlap`, even
  when supplier-only user types also differ.
- U retains three distinct postcode/property pairs, including a property with
  no street relationship. The selected postcode's distinct-property total is
  two, while a second postcode retains the competing property assignment.
  Two distinct USRNs remain ineligible with `multiple_current_usrns`; duplicate
  records produce two parents behind one street pair, and the other street
  pair retains its one parent. Eleven unassigned member records remain private
  claims without invented postcode pairs. Every derived parent resolves to a
  retained source claim. This checks denominator inputs; it does not claim
  native E/R integration or public output.
- N's fixture path rejects Point, empty line, three-dimensional line and invalid
  WKT even when an adversarial component source supplies an extra EWKB field.
  The extra field cannot choose the native geometry adapter. This test injects
  component rows in memory; it does not mutate admitted tables or raw files.
- Native full build (`through='L'`) still fails `execution_unsupported`.
  Unsupported partial execution modes D/U/N fail `schema_mismatch`; only the
  existing I and L executor modes are accepted.

The final focused run passed **4 tests and 8 subtests in 8.01 seconds**, with no
failures or skips, on Python 3.15 and owned PostgreSQL 18/PostGIS. Initial test
construction exposed two test-only mistakes: using canonical JSON on database
Decimal values and expecting the native gate's error for unsupported partial
executor modes. Those expectations were corrected before the passing run; no
runtime fix was necessary.

## Reproducibility and package receipt

The R4 wheel SHA-256 is
`08359592fcab1b685bd0689665bd8cea7cdeafbb8941677010cb8436d8047347`.
Independent byte comparison verified all **79 runtime package files** against
both the wheel and the exact reviewed Git checkout. The installed CLI was
selected with `V4_INSTALLED_CLI`; component imports use the matching source
modules. External local evidence files are named
`quinn-byte-verification.json`, `quinn-adversarial-final.xml` and
`quinn-adversarial-final.txt` in the R4 evidence directory.

An inherited R4 regression process disappeared without a final receipt; its
partial progress is not a passing run. A managed retry was deliberately
interrupted after test-only expectations changed, so it is not a passing run
either. The final managed regression completed successfully: **391 tests and 1,249
subtests passed in 278.90 seconds**, with one deliberate deselection
(`complete_roster_late_failure`) and zero failures or skips. The excluded full
819-member late-failure test was not repeated; this review does not certify a
new run of it. The command was:

```sh
V4_TEST_POSTGRES_BIN="$POSTGRES_BIN" \
V4_INSTALLED_CLI="$R4_ENV/bin/pipeline" \
"$R4_ENV/bin/python" -m pytest tests pipeline/tests -q \
  -k 'not complete_roster_late_failure' \
  --junitxml="$R4_EVIDENCE/quinn-regression-final.xml"
```

`R4_ENV` and `R4_EVIDENCE` identify the external fresh installation and evidence
directories. The final text receipt is `quinn-regression-final.txt`. The broader
count includes the four new independent tests. The later PR documentation-only
CI timeout correction is outside the runtime bytes reviewed here.

No runtime defect was found within this bounded diff. These tests add no
runtime behavior, dependencies, configuration or compatibility layer. They do
not change deterministic identities; runtime fingerprint changes belong to the
reviewed D/U/N implementation. No source downloads, national inputs or live
services were used.

`Evidence.source` continues to use the existing `fixture_source/1` method for
these invented fixture-publisher/grant records. The parser descriptor and
preserved source fields distinguish their native format. This method name does
not select the adapter or claim permission for real-source/public execution.
Renaming it would change evidence IDs and descendant lineage/cache identities;
there is no material correctness reason for that change in this bounded
checkpoint. Any neutral source-method version needed for eventual real native
admission should be reviewed with that admission's rights and parser contracts.
