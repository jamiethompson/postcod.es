# PostgreSQL fixture transforms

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
