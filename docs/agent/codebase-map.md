# Codebase Map

## V4

Start with the question you are trying to answer. The [V4 runtime](../../pipeline/src/pipeline/v4/)
is separate from the [V3 reference](#v3). The [V4 overview](../spec/pipeline_v4/README.md)
explains which parts work on invented data and which supplier inputs are supported.

### Follow a build

1. [`cli.py`](../../pipeline/src/pipeline/v4/cli.py) sends `build` to
   [`run_lock`](../../pipeline/src/pipeline/v4/executor.py). The lock records
   the exact inputs and settings for the run.
2. [`build_plan`](../../pipeline/src/pipeline/v4/planner.py) works out which
   steps depend on each other. The executor checks whether it can reuse a
   verified result or needs to run the step.
3. [`postgres.py`](../../pipeline/src/pipeline/v4/engines/postgres.py) maps
   each data processing stage to a module and calls its `materialize` function
   to write the results. Search by module name because these functions share
   a name.

| Question | Where to look | Example tests |
| --- | --- | --- |
| What can workers share? | [RunAuthorization](../../pipeline/src/pipeline/v4/authorization.py) owns checked declarations. [Grant versions](../../pipeline/src/pipeline/v4/registry.py) and [folder changes](../../pipeline/src/pipeline/v4/folder_changes.py) are checked again during work. | [Cost per file](../../tests/test_v4_authorization_growth.py), [live changes](../../tests/test_v4_run_authority.py), [folder events](../../tests/test_v4_folder_changes.py) |
| Why did the input folder fail its check? | [`check_roster`](../../pipeline/src/pipeline/v4/manifest.py) compares the agreed file list with the folder on disk. `_resolve_file` checks where each path leads and whether it is a regular file. | [Unreadable folders, extra files and aliases](../../tests/test_v4_roster_paths.py) |
| How do we read a supplier file? | [Adapters](../../pipeline/src/pipeline/v4/adapters/) interpret fields. For example, [`native_ons.py`](../../pipeline/src/pipeline/v4/adapters/native_ons.py) checks postcode and country information. | [Blank postcodes and conflicting countries](../../tests/test_v4_native_ons.py) |
| Which properties support a street? | [`support.py`](../../pipeline/src/pipeline/v4/engines/support.py) links properties to postcodes and streets. [`evidence.py`](../../pipeline/src/pipeline/v4/engines/evidence.py) counts eligible votes. | [Missing or conflicting links](../../tests/test_v4_m2_transforms.py) |
| Why did we offer these streets in this order? | [`ranking.py`](../../pipeline/src/pipeline/v4/engines/ranking.py) calculates shares and decides what to offer. [`spatial.py`](../../pipeline/src/pipeline/v4/engines/spatial.py) checks nearby roads privately. Proximity gives no votes. | [Ranking and distance boundaries](../../tests/test_v4_m2_transforms.py) |
| How do we spot missing or circular evidence? | [closure.py](../../pipeline/src/pipeline/v4/engines/closure.py) checks claims, links and permissions. Start at `lineage_rows`, then follow `_check_cycles` for the queue. | [Long chains and cycles](../../tests/test_v4_bounded_closure.py), [one shared claim with many links](../../tests/test_v4_wide_lineage.py) |
| What does a lookup return? | [`projection.py`](../../pipeline/src/pipeline/v4/engines/projection.py) prepares the records. [`resolve_postcode`](../../pipeline/src/pipeline/v4/resolver.py) chooses the result for a query. | [Missing records and incomplete coverage](../../tests/test_v4_m2_resolver.py) |
| Why did a restart refuse an earlier result? | Start at `reuse_if_verified` in [`store.py`](../../pipeline/src/pipeline/v4/store.py). Follow `verified` to the stored copy and `authorize` to current permissions. Check the deadline again after writing the run history. | [Permission deadlines and locks](../../tests/test_v4_permission_stop.py) · [Damaged copies](../../tests/test_v4_m2_acceptance.py) |

### Try one change on paper

What happens if a property gains a second, conflicting street identifier?
The [matching rule](../spec/pipeline_v4/contracts/matching-v1.md#retained-counts-and-evidence-classes)
keeps the property in the postcode total and withholds its street vote.

In [`evidence.py`](../../pipeline/src/pipeline/v4/engines/evidence.py), compare
the SQL for `totals` and `votes`. Counting only the properties that voted
would hide unresolved addresses. In [the transform tests](../../tests/test_v4_m2_transforms.py),
find `test_multiple_current_usrns_keep_denominator_and_remove_vote`. It adds a
second street identifier (USRN) for one property in the invented postcode
`LN11AA`. The test expects **14 properties, 13 with a named street and 1
unresolved**. The displayed street shares divide up the 13 votes.

With the [test environment](../spec/pipeline_v4/m2/acceptance.md) configured,
run this from the repository root. Set `V4_TEST_POSTGRES_BIN` to the PostgreSQL
tools directory or the test will be skipped.

```sh
python -m pytest tests/test_v4_m2_transforms.py -k test_multiple_current_usrns_keep_denominator_and_remove_vote -q
```

### Check the explanation behind a street vote

- In the [property tests](../../tests/test_v4_m2_transforms.py),
  `test_unrelated_properties_keep_their_own_exact_exclusion_causes` checks a
  missing link beside an unsuitable name. The history test in the same file
  counts the parent links before duplicates disappear.
- In the [bilingual voting tests](../../tests/test_v4_native_names_voting.py),
  `test_incompatible_bilingual_pairs_across_usrns_keep_separate_votes` and
  `test_untagged_nonminimum_pair_label_across_usrns_merges_both_votes` cover
  conflicting and compatible labels through final lookup. Start with the
  [worked example](../v4-guide.md#what-if-the-records-belong-to-different-streets)
  and then follow [the pairing rule](../spec/pipeline_v4/m3/native-names-corrections.md#combining-different-street-identifiers).

## V3

### Main Runtime Modules
- CLI: `pipeline/src/pipeline/cli.py`
- Manifest parsing/validation: `pipeline/src/pipeline/manifest.py`
- Ingest workflows (raw ingestion): `pipeline/src/pipeline/ingest/workflows.py`
- Build workflows (pass execution/finalization/publish): `pipeline/src/pipeline/build/workflows.py`
- DB migrations runner: `pipeline/src/pipeline/db/migrations.py`
- Normalization utilities: `pipeline/src/pipeline/util/normalise.py`

### SQL and Config
- SQL migrations: `pipeline/sql/migrations/`
- Source schema mapping config: `pipeline/config/source_schema.yaml`
- Frequency weights config: `pipeline/config/frequency_weights.yaml`
- Normalization config: `pipeline/config/normalisation.yaml`

### Manifests and Data Inputs
- Real manifests: `data/manifests/real_v3/`
- Smoke manifests: `data/manifests/v3_smoke/`
- Smoke source fixtures (tracked): `data/source_files/v3_smoke/`
- Local source files: `data/source_files/`

### Tests
- Test suite root: `tests/`
- Focus on deterministic behavior, schema validation, provenance contracts, and pass semantics.

### Documentation Cross-links
- Architecture index: `docs/architecture/README.md`
- Dataset lineage pages: `docs/architecture/datasets/README.md`
- Stage/pass pages: `docs/architecture/stages/README.md`
- Spec authority: `docs/spec/pipeline_v3/`
