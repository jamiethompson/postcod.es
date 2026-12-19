# Independent native name projection review

Quinn reviewed naming application revision
`d72196ca45bc3e670993670d5a06a877c1310901` against domain projection revision
`0aa746755ea5d0a95c69e3450c0c741a9181284d` for
[PR #55](https://github.com/jamiethompson/postcod.es/pull/55).
The naming implementation originated at
`5d79f0ec807287bd6c681e534d859179a5a18d81` and was applied as
`7e61d430151413c4b94a14d9dc2447a39e72190d`.
Review found no new naming defect requiring a runtime change.
This is a naming-only review, not approval of the underlying stack or merge.
At handoff the delivery lead reported two inherited blockers on
[PR #51](https://github.com/jamiethompson/postcod.es/pull/51#discussion_r4989644777) and
[PR #52](https://github.com/jamiethompson/postcod.es/pull/52#discussion_r4989645696): explicit JE/GY/IM/GIR
postal domains could pass the Open Names within-or-nearest England scope check,
and a missing grant's first registration could race `registry.locked_current_grants`.
Those fixes and their fresh installed acceptance are owned separately. This
review keeps the exact naming runtime frozen and does not clear those blockers.

The [projection contract](native-name-projection.md) matches the implementation:
native language translation occurs once; missing supplier language remains
`und`; ordered display preferences select a supplied slot; primary wins a
same-language tie or unmatched-preference fallback. An explicit paired record
produces one selected claim, while independent records retain competing claims.
Native names retain unknown currentness and dates. Road sections and numbered
roads cannot become whole-road street labels. Source cells, source coordinates,
duplicate parents and grant digests remain traceable.

## Independent checks

The R5 wheel SHA-256 is
`04f116562e4a1b3ec1aa041236715d8ede8b46aee82964c3a77fdfe22ead0e86`.
All **79** runtime/resource files match the reviewed Git checkout, wheel and
installed package byte for byte, with no extra or missing files. The retained
`runtime.json` receipt contains the full inventory. Frozen C0 source and packaged
contract bytes have no diff from the domain projection baseline.

`tests/test_v4_native_name_selection_independent.py` passes **5 tests and 30
subtests in 3.10 seconds**, with zero failures or skips, using the installed R5
runtime on Python 3.15.0 and owned PostgreSQL 18/PostGIS 3.6. It independently
checks all four language translations, unsupported supplier tokens, same-language
aliases, unknown-language preferences, missing alternatives, deterministic primary
fallback, malformed configurations, and the unchanged sorted-set contract for
input language restrictions. Reordering display preferences changes P/N/E/S/R/L
plan identities while preserving I/D/U/O. Native adapter fingerprint mutations do
not alter the fixture parser; changing the N implementation fingerprint affects
only its transform descriptor.

Its I/N database component resolves the full mandatory roster but admits and
reconciles only one invented tile, plus fixture identifier/link inputs. Two
same-language source slots produce one selected claim. An independent record
with the alternative spelling remains a second claim, and a duplicated paired
record contributes another source parent without another name claim. The test
also checks null native temporal assertions, original source bytes and inherited
grant digests. A denied derivation grant fails before source auditing. This is
bounded component evidence, not complete-roster executor acceptance.

The broad installed regression selected **394 tests**: **393 tests and 1,256
subtests passed**, zero skips, and **one test failed**, in **281.48 seconds**.
The full 819-member executor test was explicitly deselected and is owned by the
delivery lead. The process preloaded the installed package before test collection;
all **58** loaded pipeline module paths were verified inside that installation.
The retained `regression.txt`, `regression.xml` and `regression.json` preserve the
raw failure; the JSON passed-report count includes successful subtests.

The one failure is
`AliasBenchmarkTests.test_real_functions_keep_typed_outputs_and_restore_patched_helpers`.
The preserved V3 benchmark deliberately requires the module file to be in its
source checkout and refuses a preloaded installed module with
`A different checkout's pipeline module is already loaded`. This is an invocation
boundary in the source benchmark, not a native naming runtime defect. Its complete
source-mode suite passes **5 tests in 0.14 seconds**, recorded separately in
`alias-source.txt` and `alias-source.xml`. No runtime workaround or assertion
change was introduced. The broad installed run must not be described as a
zero-failure suite.

The offline C0 validator also passes all of its stated vector and local-link
checks (`contracts.txt`); it does not establish CLI or database acceptance.
The separate full 819-member executor checkpoint must retain its own receipt.
An earlier parser's 819-member run cannot certify this changed parser.
The delivery lead requested interruption of the old R5 full-roster attempt as
superseded by the inherited fixes; it has no passing receipt and is not completed
acceptance for this stack. Fresh installed
acceptance, including the changed native parser, remains required after the fixes.

## Delivery boundary

The exact fixture-default execution guard remains unchanged, including intake.
Nondefault display preferences fail public execution validation even though
their N component behavior can be tested directly. Full native execution remains
closed beyond I. No positive native property-vote, national execution, hosted CI,
release or deployment acceptance is claimed here. Temporal integration and those
acceptance gates remain separate work.

The independent checks add tests and this receipt only; they introduce no runtime
dependency, configuration switch, schema, migration or rule change. The existing
source-order and parent-order projection test is covered by the broad regression.
The plain-English guide is maintained separately by its owner; reader-facing
language-preference and execution-boundary wording should follow this contract.
