# PostgreSQL fixture transforms

[Follow a property with conflicting street links](../../../agent/codebase-map.md#try-one-change-on-paper)
from the matching rule to the SQL and its regression test.

M2 executes the invented r1 relationships through one PostgreSQL path. The immutable generator is copied verbatim from the Python block in [handover 12](../handover/r1/12-fixtures.md); its wrapper places eight source members under `inputs/` and moves the historical generator lock to `fixture-source-lock.json`. That historical document is acquisition evidence, not an executable V4 lock. The executable request helper separately binds typed parser, matching rules, grants and actual PostgreSQL dependencies.

The fixture adapters validate literal headers, positive identifier syntax, calendar months, territory/country agreement and coordinate pairs. Archived source bytes remain unchanged. Parsed source rows retain native fields and typed fields. Consistent Northern Ireland rows are excluded at typed intake; conflicting territory fields fail with redacted errors. No native-source permission is inferred.

`engines.postgres.materialize` creates and populates only the executor-provided typed `v4_work` table roster. It does not commit, mutate the registry, acquire leases or publish. PostgreSQL performs history selection, pair deduplication, global assignment ambiguity detection, whole-road identifier joins, eligibility joins, distinct-property totals, name union, integer share allocation and spatial distances. Python validates source scalars, computes Unicode 17 name keys and canonical evidence/candidate identities, and formats compact projections.

Property totals precede eligibility filters. A UPRN observed under two current postcodes remains in both totals and votes for neither. Duplicate NSUL rows and LIDS edges preserve all lawful parents while adding zero votes. A USRN with incompatible names loses its votes. Equivalent name keys merge across street IDs by a union of UPRNs; the public USRN is null when more than one ID remains. Shares use integer largest remainder allocation and the final stable rank. Initial `St` is retained in `St Peter's Road`. Route labels remain excluded evidence. Optional observations are typed empty; no prefill certificate or postal labels are invented.

Spatial output is private QA only. It uses validated two-dimensional EPSG:27700 road lines and quality 1–4 directory grid points, applies the configured radius to the unrounded distance, and records included and excluded names separately. It never creates a public street choice.

The final projection verifies evidence IDs, complete parent edges, acyclicity, exact grant unions and influence references before flattening lineage. It emits one directory row per selected history, ordered compact street arrays, explicit capability rows and grant notices. Public fields contain no UPRNs, internal evidence or property-level vote lists.

Fixture tests use a private disposable PostgreSQL cluster with TCP disabled. These fixtures establish local semantic correctness and provenance; they do not establish national coverage, native schema support, calibration, production rights or publication readiness.

The focused suite currently passes 14 tests against isolated PostgreSQL 18/PostGIS, including the unchanged 12/26/25/8 generator, 12 final directory rows, 8 street rows, 3 multi-street keys, 0 prefills, 26/25 deduplicated property relations, the 27-assignment cross-postcode mutation, the equal-size LIDS edit, a newly named USRN, multiple current USRNs, exact 150 m spatial inclusion, quality-6 exclusion and redacted invalid geometry. Tests use the executor's `pg_catalog` search path; PostGIS calls resolve and quote the installed extension namespace explicitly. Stale excluded evidence is nonmaterial, while current temporal uncertainty requires review. Synthetic GIR status-only rows retain `review_required`.


A later review tightened four boundaries: terminated directory rows have zero E named support and no support rows while U keeps immutable assignments; route filtering includes motorway and spaced labels; excluded territory intake reconciles accepted plus excluded records against the lock using content-free quarantine entries; reversed directory lifetime dates fail before materialization. Reversing physical CSV row order changes source lineage while preserving both final answer relations exactly.

## Critical-review boundary corrections

Typed directory territory must be explicitly present in both the working scope
and the fixture grant. A syntactic island property assignment is checked the same
way; BT property rows receive the same content-free exclusion accounting as BT
directory rows. A STANDARD property assignment has no country field. Its country
remains unknown, and using it as a global contradiction requires permission for
all three GB countries. The synthetic grant explicitly permits those influences;
the fixture's output scope remains unchanged. This keeps U independent of D and
does not infer England from a postcode prefix.

M2 executes contemporary synthetic snapshots with null explicit coverage bounds only: every source epoch must be the
first day of the build's as-of month. Unsupported historical or unknown epochs
fail before execution, rather than receiving a false contemporary label. Native
historical alignment remains later adapter work. Selections and mappings must
exactly match the closed fixture adapter; arbitrary fields, aliases, partitions
or language filters cannot be accepted and then ignored.

Directory `sources` includes E summary evidence and the permitted source relations
consulted to establish a missing link/name/property. A zero-choice outcome thus
retains its influencing sources. The golden answer counts and shares are
unchanged; LN11AH/LN11AF now report the six consulted directory/property/name
products instead of only `onspd`. No private spatial source is promoted to a
public street vote.

## Current assignments and review regressions

U retains every deduplicated property/postcode pair without deciding whether a directory lifetime is current. E joins those pairs to D at the locked cutoff. Known terminated assignments do not compete with a live assignment; an assignment absent from D remains unresolved and conservatively competes. Two live assignments still withhold votes in both postcodes. E binds the assignment and directory history parents used by this classification into summary and support evidence. Historical pairs remain available for replay, while terminated directory rows have no current named support.

The review mutation `15,LN1 1AG` adds one historical pair (27 total), leaves AB suggested/offer with three St Peter's Road votes and share 1.0000, and produces no AG street. The existing two-live mutation retains its 12:1 AA and three-vote ambiguous AB answers. An unresolved `15,LN1 1AZ` assignment withholds the competing AB vote and retains temporal uncertainty. The exact BT mutation `1,BT1 1AA` is excluded before source retention: quarantine reconciles the excluded row, no BT value enters source or lineage, and AA remains 13:1.

Directory rows with identical lifetimes coalesce only when all typed facts agree, ignoring evidence identity. Different coordinates or any other contradictory typed fact fail `directory_lifetime_overlap`; exact duplicates retain distinct source parents. LIDS10 and Open USRN both require positive USRNs, while ordinary integer fields can still be zero.

U inserts raw and final pairs once per relation: four batches of 27, 26, 26 and 25 rows in the original fixture, replacing 104 single-row calls. Each batch prepares its field list once through the existing insertion helper; there is no new cache or alternate engine path. The focused suite passes 24 tests against isolated PostgreSQL/PostGIS, including the new review cases and a regression asserting those batch sizes.


The PostgreSQL engine module owns engine fingerprint collection and normalization. The operational store re-exports these helpers, and direct transform tests import the engine module. This keeps transform validation independent of the companion executor/store package boundary without duplicating fingerprint rules.

Where one evidence item serves both a direct-directory and history role, E merges those roles before constructing its single influence edge. Direct directory facts remain included in the derivation of retired outcomes. Sorted evidence identities and one explicit decision rule prevent set iteration order from selecting conflicting influence values.

## Name district intake

Open Names fixture districts follow the reviewed ASCII outward-postcode grammar, with the explicit `GIR` syntax exception. Intake normalizes letter case only. Spaces, punctuation, fullwidth characters, full postcodes and malformed district tokens fail `invalid_format`; the adapter never strips or guesses a district. A valid BT district returns only the exclusion marker before any native or typed name value is retained. The same parser decision is used by typed verification and cache admission.

The shared scope rule applies to both property postcodes and name districts. GY, IM, JE and GIR require their respective territory in both scope and grant. A standard name district supplies no GB country, so its influencing role requires explicit permission across all three GB countries. An outward district never becomes a full-postcode observation or a country inference.

The exact review mutation `osgb101,Named Road,Alternative Lane,BT1` produces one coordinate-only exclusion, retains neither the district nor the excluded name anywhere in the materialized stage relations, and preserves AA's West Parade/Park Street counts of 13/1 and shares 0.9286/0.0714. Adapter regressions cover malformed tokens and island/special scope consistency; actual PostgreSQL cases also reject a country-unknown name role lacking its own full-GB grant and an unselected GIR district. The focused suite passes 29 tests on isolated PostgreSQL/PostGIS after this correction. Independent installed-CLI fresh/reuse acceptance is rerun separately for the corrected package.

## When street matching does not apply

[The matching rules](../contracts/matching-v1.md) give priority to retirement,
then a verified non-geographic classification, then a confirmed absence of
named streets. Previously a manual decision could also advertise two choices
and carry their warnings. Ranking now uses that decision to control availability,
candidate rows and their influence links. An applicable but insufficient result
still reports that matching is available. Property totals and evidence survive.

[The transform tests](../../../../tests/test_v4_m2_transforms.py) inject each
flag separately at the typed evidence boundary. LN11AA goes from two choices
to zero, with no candidate links left in lookup. LN11AN stays unchanged.
For LN11AF, the [private spatial check](../m3/spatial-search.md) skips a
non-geographic point before road preparation. A confirmed absence of street
names alone preserves the same private rows and parents.

The [territory rules](../contracts/territories-v1.md) still require verified,
current evidence before admitting a classification. The current builder sets
both flags to null. The fixtures exercise consumers only. They grant no new
rights and make no postal claims. The eligibility check adds constant work per
summary and no database round trips. SQL still groups the existing property
support and Python holds one postcode's candidates at a time. National maximum
group size remains unknown. Ordering and tie-breaks are unchanged.
