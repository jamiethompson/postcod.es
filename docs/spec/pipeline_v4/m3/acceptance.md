# M3 independent acceptance

M3 is in progress under [issue #19](https://github.com/jamiethompson/postcod.es/issues/19).
Quinn owns independent verification; Alex owns the source-specific decision to
proceed and integration. This document records acceptance requirements until
executed evidence is added. It does not claim native-source compatibility,
national coverage, source permission or a completed M3 implementation.

## Source-contract gate

[Issue #36](https://github.com/jamiethompson/postcod.es/issues/36) precedes each
affected native adapter and its native-format fixtures. For all six sources,
reviewers must distinguish:

- The actual historical release used for February work from the latest release
  located at the audit date; a local filename containing `latest` proves neither.
- Publisher guide statements, delivered schema metadata and observations of data
  values. A generic GeoPackage geometry declaration does not establish actual
  geometry families or their validity.
- Native deliveries from local transformations, especially the combined Open
  Names CSV. A hosted service's schema does not establish a downloadable CSV's
  column names.
- Changed, evidenced unchanged and unverified aspects of the contract. Missing
  historical or current evidence is an explicit gate, not an implied match.

Independent review compares the captured headers, rosters, layer declarations,
version metadata and permitted guide evidence with originals. Any recorded digest
must identify the precise inspected bytes and their scope: a header digest does
not verify its full member. No restricted rows or national archives belong in Git.
Fixtures use invented values and the reviewed native schema, with no live download
dependency. A fixture proves only the behavior exercised by the tested reader.

## Required behavior by source

| Source | Independent cases required after its schema is verified |
| --- | --- |
| ONSPD | Exact release-specific country, date, coordinate, quality and user-type fields; equivalent postcode columns agree; valid calendar months and ordered lifetimes; blank versus malformed dates; coordinate pairs and sentinels; known territorial conflicts and BT exclusions before retention. |
| NSUL | Complete declared member roster; identical record positions in different members remain distinct evidence; blank postcode handling; duplicate pairs do not multiply support; conflicting current assignments remain unresolved; interruption and restart preserve member accounting. |
| LIDS roles 10 and 11 | Declared role, identifier namespaces and direction; original relationship key and version fields; duplicates do not inflate support; wrong role, reversed identifiers and incompatible fields fail explicitly. Numeric validity alone cannot prove UPRN/USRN direction. |
| Open Names | Delivered header and headerless member handling; first feature retained; exact record width and encoding; full postcodes versus districts; whole-road versus section parent identifiers; languages and names remain traceable; BT exclusions precede native/typed retention and downstream influence. |
| Open USRN | Declared layer, feature key, CRS and geometry metadata; actual geometry decoding against the supported family; positive identifiers; duplicate evidence versus conflicting facts; absent supplier fields are not synthesized. |
| Open Roads | Declared road-link layer, feature key, CRS and geometry metadata; unnamed links retained as explicit evidence; segment GUID and whole-road TOID remain separate; no invented direct postcode/USRN columns; invalid or incompatible geometries fail explicitly. |

Cross-source checks retain current-grant and scope validation on intake, admission
and reuse. Member identity and logical record or original feature key must be
recoverable from final lineage. Counts reconcile input records to accepted,
rejected and deliberately excluded records before aggregation. Reordering source
rows may change lineage while preserving answers; identical bytes, one/two-worker
execution and verified reuse must preserve the required identities.

## Installed execution and CI

[Issue #37](https://github.com/jamiethompson/postcod.es/issues/37) owns reproducible
CI preparation. Its acceptance must show the actual checked-out revision,
interpreter and Unicode versions, locked dependencies and PostgreSQL/PostGIS
versions. CLI commands run from an installed package outside the checkout, with
no source `PYTHONPATH`; in-process tests may intentionally test checkout modules
and must be labelled separately. Installation checks must compare packaged
resources with the reviewed checkout rather than merely proving imports work.

Database tests create and remove owned disposable clusters through the existing
socket-only harness; they never accept an ambient production DSN. Missing
PostgreSQL tools, the required spatial extension or an installed CLI must fail the
CI job instead of silently skipping the acceptance suite. Record the complete
pass/fail/skip counts and preserve the failure output. No national downloads,
optional paid sources or live credentials are required.

## Performance and recovery evidence

After a source has a reviewed native schema and implemented reader, measure
permitted invented fixtures at multiple representative sizes. Record environment,
source/member/record counts and bytes, elapsed time, rows per second, peak memory,
disk and WAL usage, plus cold, warm and interrupted/restarted behavior. Explain
which measurements are observed and which are unavailable. Budgets follow those
measurements; synthetic scaling does not establish national performance.

Streaming, bulk insertion and set-based joins should avoid memory growth
proportional to complete source payloads or repeated per-row database round trips.
This is a review criterion to verify against measured behavior, not an assertion
that the unimplemented native readers already meet it. Do not weaken byte
verification, rights, provenance, completeness or recovery to improve timings.

## Execution record

No M3 native reader or new CI implementation has been independently executed at
this revision. The inherited [M2 acceptance](../m2/acceptance.md) remains evidence
for its exact fixture runtime, not for M3 native formats. Final entries must bind
commands, environment, fixture/evidence identities, outcomes and limitations to
exact reviewed commits, including verification of every resolved finding.
