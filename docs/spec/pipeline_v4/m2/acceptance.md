# M2 independent acceptance

Issue [#33](https://github.com/jamiethompson/postcod.es/issues/33), parent [#18](https://github.com/jamiethompson/postcod.es/issues/18). Owner: Quinn. Implementation base: `cde17b34c56a0030e59dde75d980997c0da4e209`; branch: `develop/v4-m2-independent-tests`. This work owns the independent acceptance tests and this evidence page. It changes no pipeline implementation or migration.

The expected answers come from the preserved [synthetic fixture](../handover/r1/12-fixtures.md), the reviewed [matching contract](../contracts/matching-v1.md), [resolution contract](../contracts/resolution-v1.md), and Kevin's two [cross-postcode conflict](https://github.com/jamiethompson/postcod.es/issues/18#issuecomment-7855123075) and [changed street identity](https://github.com/jamiethompson/postcod.es/issues/18#issuecomment-7855240670) cases. All relationships are invented; no fixture result establishes postal truth or national coverage.

The reference checks in [test_v4_m2_acceptance.py](../../../../tests/test_v4_m2_acceptance.py) execute the preserved generator in a private temporary directory and independently join its CSVs in SQLite. They verify the generator's `12 26 25 8` printout, all eight member hashes/sizes/headers/record counts, 26 distinct property/postcode assignments and 25 property/street pairs. Expected counts, names, USRNs and displayed shares are literals in the test, rather than values copied from the V4 engine. These checks validate fixture expectations; they do not establish executable PostgreSQL behavior.

The original expected public result has 12 directory rows, 11 active, eight active GB, four active GB with choices, eight street rows, three multi-street keys and zero prefills. AA has 13:1 support and shares `0.9286/0.0714`; AJ's tie orders Park Street before West Parade; AN allocates thirds as `0.3334/0.3333/0.3333` in name order. Missing links, missing properties, route-only and unnamed streets remain distinct private evidence cases with insufficient/manual public decisions. A terminated postcode stays not_applicable/manual. Islands retain available directory status with unavailable/manual street enrichment and null sentinel coordinates.

Adding `1,LN1 1AB` to NSUL part02 increases distinct assignments from 26 to 27 while street pairs remain 25. AA retains property_total 14, named total 13 and unresolved total one; scores are 12:1 and shares `0.9231/0.0769`. AB has property_total four, named total three and unresolved total one. Its sole visible choice still has share `1.0000`, but its state is ambiguous/offer with conflicting_evidence and multi_street false. Removing that row restores both answers.

Changing UPRNs 15, 16 and 17 from USRN 103 to 102 preserves the LIDS file's 198 bytes. Its SHA-256 prefix changes from `b04343afaec1` to `0096b496ea2f`. AB becomes Park Street (102) with three votes and share `1.0000`, retaining suggested/offer. Seven other street rows retain their answers. This case must compare actual names, USRNs and source identity; row counts, ranks and shares alone cannot detect it.

## Runtime acceptance

The reference checks above are separate from runtime acceptance. The opt-in independent runtime tests use the real CLI and an owned socket-only PostgreSQL cluster; `V4_INSTALLED_CLI` selects an installed package for the final acceptance run. One-worker and two-worker comparisons each use a clean database, then a repeat build exercises reuse. Tests assert original and changed fixtures against literal rows, clean/warm/restored equality, correct changed-input lineage, current revocation, expired declarations, physical corruption refusal and explicit recovery. Public views must stay unavailable and empty; no fixture build may activate a release. All application work is preproduction; these checks add no production migration or historical-upgrade requirement.

The shared test boundary is `pipeline.v4.fixtures.golden.generate_fixture(root)` followed by `pipeline.v4.fixtures.request.make_request(root, engine_fingerprint=...)`; explicit changed-input requests use `refresh_request` with the same signature. The engine fingerprint is read from the owned database. `pipeline v4 lock` persists the request, and `pipeline --dsn ... v4 build --lock ... --checkout ... --environment lab --root ... --workers 1|2` produces inspectable private table handles. Setup registers only the fixture's explicit reviewed synthetic grants. Expected result values never come from engine helper functions.

Enable the runtime suite with `V4_TEST_POSTGRES_BIN` and `V4_INSTALLED_CLI`; without the PostgreSQL opt-in it reports runtime checks as skipped. Skipped cases must not be counted as runtime acceptance. Tests read final directory/street rows, U memberships, R denominators and L lineage separately. Physical corruption injects one changed street name only into an owned disposable table, preserving the immutable metadata and retaining the incident when an explicit rebuild restores the original answer.

The first nine independent source-CLI cases passed against integration checkpoint `53c975e`: clean one-worker and clean two-worker materializations have identical answers and node semantic/lineage digests; a third warm attempt reuses all 16 non-P nodes. All 12 directory rows, eight street rows, decisions, denominators and 26/25 U memberships match the literal expectations. Lineage checks independently reconstruct every flattened record and evidence hash, exact role-labelled parent edges, acyclic parent closure and grant unions. Every lawful CSV source coordinate/native row remains present, including duplicates and losing evidence; candidate and postcode influences refer to admitted subjects. Both Kevin mutations pass warm, clean and restored comparisons. Source reordering, missing versus conflicting links, incomplete scope, redacted territory refusal, revocation/expiry and physical corruption/rebuild also pass. Seven reference/resolver checks pass separately. These earlier runs used the supported installed interpreter and current source CLI; the final installed-package evidence follows below.

Additional real-CLI regressions cover Kevin's review boundaries: a BT assignment must produce only a redacted exclusion and must not change live support on fresh intake or reuse; an assignment to a known retired postcode must retain historical U membership without vetoing the live vote; inspecting run A after warm run B and rebuilt run C must return A's exact materializations and table handles; a malformed committed source JSON value must quarantine the stored replica with an incident and exit 4. These checks supplement implementation-level regressions rather than establish their own runtime authority.

On runtime checkpoint `3ffdb4f` (equivalent source in the independent integration tree), the new BT check passed on fresh intake and reuse. The other three tests reproduced the review defects: retired assignment 15→AG changed AB to ambiguous with named/unresolved totals 2/1; inspection changed A's materialization data after warm B; malformed committed source JSON returned `invalid_json` with exit 2. Those outcomes are failing-before-fix evidence, not accepted behavior. All three now pass in the final installed run.

## Installed verification at the earlier reviewed checkpoint

The following successful run is historical evidence for runtime `412eb1f`. A subsequent Open Names exclusion defect required another runtime fix and fresh installed acceptance, recorded below; this earlier pass does not cover that change.

Runtime checkpoint `412eb1f18b5b17217f4d03965fa29ae9b35e63e0` was merged into the independent review branch at `1e65f5a6a0a99eb09eab7032ff0db9a3d809d519`. The trees were identical before installation and the full run. The reviewed installer created a fresh environment using the hash-locked macOS arm64 dependency wheelhouse, checked all 11 dependency requirements, built the application wheel, and installed it. The exact installed application wheel was preserved: `postcodes_pipeline-0.1.0-py3-none-any.whl`, 157,709 bytes, SHA-256 `0186fbb10ea584093ec883416cb86a9087f3d8566a62129143c8a0f1800bd490`.

From outside the checkout with no source package path, all 69 installed runtime module/resource files matched the reviewed source byte for byte. This comparison excludes repository-only `AGENTS.md` and generated bytecode. The actual environment was Python 3.15.0, Unicode 17.0.0, psycopg 3.3.10, PostgreSQL 18.2, PostGIS 3.6.2, GEOS 3.14.1 and PROJ 9.7.1, with UTF8 encoding and C collation/ctype.

The full `tests pipeline/tests -q` run passed **211 tests and 610 subtests in 256.53 seconds**, with no failures or skips. It used the actual installed CLI for subprocess commands and fresh owned PostgreSQL databases. An external observer retained successful build return values without changing them or the test assertions. The equivalent standard invocation is:

```bash
V4_TEST_POSTGRES_BIN="$POSTGRES_BIN" V4_INSTALLED_CLI="$V4_VENV/bin/pipeline" \
  "$V4_VENV/bin/python" -m pytest tests pipeline/tests -q
```

Both clean worker counts produced candidate `f6884c0b9c67cb4d62390bbc10b6d0f26272f755a30cf7edb2498a3149cfa6f2` (`v4_f6884c0b9c67cb4d62390bbc`), with 17 nodes and private outputs of 12 directory, eight street, 526 lineage, seven notice and six capability rows. Answers and node semantic/lineage hashes agreed. The warm two-worker run kept the candidate and reused all 16 non-P nodes. Public views remained empty and unavailable; this is an unpublished lab candidate, with no national or activation claim.

After the full run, a test-only extension added a second warm attempt with one worker. The focused installed baseline (`tests/test_v4_m2_acceptance.py -q -k golden_answers`) then passed one test and 26 subtests in 28.38 seconds, with 19 tests deselected. It verifies clean one/two-worker equality followed by warm two/one-worker equality, the same candidate, distinct run IDs and 16 non-P reuses in both warm attempts. Runtime and installed bytes were unchanged; the full suite was not repeated for this test/documentation extension.

The C0 validator also passed all vectors, including the 13 envelope hashes, 32 rejection vectors, 23 resolver cases and 16 preserved source files. The contract files were unchanged from base `cde17b34c56a0030e59dde75d980997c0da4e209`; the compact sorted JSON path/SHA-256 manifest of its ten contract files has digest `7642c46c331a90e0ca2cab8d9a2460095eb6bcc5203cb11dca79d2562930e4e3`. This validation remains separate from the installed CLI/database tests.

## Open Names exclusion review regression

Kevin's [additional P1 review](https://github.com/jamiethompson/postcod.es/pull/34#discussion_r4984483638) appends `osgb101,Named Road,Alternative Lane,BT1` to `names.csv`. The independent real-CLI regression requires one redacted coordinate-only quarantine row, no excluded name or district in any persisted stage output or command result, and the original complete answers including West Parade's 13:1 support. It checks both fresh one-worker materialization and warm two-worker verified reuse.

Before the fix, the installed `412eb1f` runtime (unchanged in PR head `34877a8`) reproduced all three failed boundaries on both attempts: the required exclusion receipt was absent, excluded content entered persisted data, and street output fell from eight rows to five. The focused run reported six failing subtests in 13.83 seconds. This remains the failing-before-fix witness; the preceding 211-test pass stays scoped to its earlier checkpoint.

## Final installed verification after the Open Names fix

The corrected integrated runtime is `0afc7186c3f7880a28ae1cf10bfa8a961c0e3548`, merged into the independent branch at `64da1ce3e29aff05023a1f992ab7fd709ff12239` with an identical tree. It includes Ada's shared adapter exclusion/scope fix and the independent fresh/warm CLI regression. A separate fresh environment was installed using the reviewed hash-locked wheelhouse and installer. All 11 dependency requirements passed. The exact installed application wheel is `postcodes_pipeline-0.1.0-py3-none-any.whl`, 158,142 bytes, SHA-256 `751ef4fad3c10923c1560b7638748fc3a281dd82434bf62e02ad903c4ab920b2`.

All 69 installed runtime modules/resources again matched the reviewed tree byte for byte outside the checkout, excluding repository-only `AGENTS.md` and generated bytecode. Actual versions remained Python 3.15.0, Unicode 17.0.0, psycopg 3.3.10, PostgreSQL 18.2, PostGIS 3.6.2, GEOS 3.14.1 and PROJ 9.7.1, with UTF8/C/C. The complete installed-CLI/owned-PostgreSQL suite passed **217 tests and 669 subtests in 261.27 seconds**, with no failures or skips. It used the same full-suite arguments and read-only build-result observer described above. No runtime or test changes followed this run; this checkpoint only records its evidence.

The Open Names regression now passes on fresh one-worker intake and warm two-worker verified reuse: exactly one coordinate-only exclusion, no excluded name/district in any stage output or command result, and all original answers including West Parade's 13:1 support. The independent tests continue to cover both requested fixture mutations, changed identities and source-order lineage, complete provenance closure, current rights, physical corruption/recovery, retained historical inspection and incomplete/negative outcomes.

The unchanged fixture produces candidate `7d965446e127b8b90004cf6d60032b50359cc06bd2c9952727b1cd360cefd0f8` (`v4_7d965446e127b8b90004cf6d`). Clean one/two-worker builds and warm two/one-worker reuse agree on this identity, answers and semantic/lineage digests. Its 17 nodes produce 12 directory, eight street, 526 lineage, seven notice and six capability rows; both warm attempts reuse all 16 non-P nodes with distinct run IDs. Public views remain empty and unavailable. The new candidate identity reflects the reviewed adapter change; this remains an unpublished synthetic lab result.

C0 validation passed again, including 53 local links and all 16 preserved source files. Contract files remain byte-identical to the M2 base, and their manifest digest above is unchanged. The previous installed wheel and failing-before-fix reports were preserved separately from this corrected installation.

The independent resolver checks distinguish malformed and BT routing with zero metadata/membership reads, fixture incomplete absence, the separate complete-directory oracle and unavailable metadata. They also retain a positive-score candidate whose displayed share rounds to `0.0000` and reject a two-choice result incorrectly labelled suggested. The initial checks exposed and drove fixes for both validation cases; they are now regression tests.

Source reordering must preserve logical answers while changing input identities and source-position lineage. Metadata-only planning may leave source-byte checks pending. Explicit source verification with the original lock must detect the same-size mutation even when the relative path and modification time are restored. An incomplete dependency scope cannot assert complete street evidence or definitive absence. Pure complete-directory resolution oracles remain separate from lab fixture publication and grants.

BT/country mismatches, impossible island country mappings and unknown country codes must fail with their specific redacted routing error. Malformed input, plausible BT, unknown in a supported complete directory, incomplete regional absence and unavailable state must produce distinct resolution envelopes. Fixture grants are synthetic lab permissions, never production authority.

### Checking territories before reading a postcode

[The resolver](../../../../pipeline/src/pipeline/v4/resolver.py) checks
the release's directory claims before the first membership read.
The [resolver cases](../../../../tests/test_v4_m2_resolver.py) recompute
the descriptor digest after each edit. Matching the digest alone cannot
prove that a coverage statement makes sense.

| Directory claim | Expected result when the record is absent | Reads |
| --- | --- | ---: |
| Complete GY without GG, IM without IM, or JE without JE | `unavailable` | 0 |
| Complete national STANDARD with only ENG | `unavailable` | 0 |
| Complete regional STANDARD with ENG and no absence claims | `incomplete` | 1 |
| Complete national island with its territory and authorised absence in the test oracle | `unknown` | 1 |

All three empty island examples previously returned `unknown` after
reading membership. A complete island must name the correct single
territory even for a region. The special syntax route retains its empty
territory list. BT still stops before metadata. Six fixed domain records
are checked regardless of the number of files, properties or postcodes.
No registry query or source scan is added.

This is a consistency check on declared territories. Proving each
source's permitted use and reconciling actual directory coverage are
separate preconditions. Fixtures still forbid absence claims. See the
[resolution contract](../contracts/resolution-v1.md).
