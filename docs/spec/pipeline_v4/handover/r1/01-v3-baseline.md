# 01 · Freeze and reproduce V3

[Start](README.md) · [Performance](08-performance.md) · [Verification](09-verification.md) · [Release](10-release.md)

**Exit evidence** is a pinned revision, dependency list, migration receipts, source checksums, run IDs, per-step measurements and comparable output rows. Record the first failure if the reference cannot run. Continue independent V4 fixture work. A blocked V3 run leaves parity and speed comparisons unproven.

## 1. Preserve the original

Use [the audited revision](https://github.com/jamiethompson/postcod.es/tree/42a12f7adfa1141664b3cd34dc2ec313d816ae8e) as the reference. Check the implementation branch separately for later changes. Preserve uncommitted work, ignored downloads, configs, logs and database backups. Verify the restore in isolation. Keep recovered national data and database dumps private.

**Never point the instructions below at a shared cluster.** Migration 0005 drops legacy objects and creates cluster roles. Migration 0007 disables triggers. Pass 0b truncates staging, and pass 8 can drop projection tables and dependent views. Even V3 verification rewrites hash rows.

## 2. Create the reference checkout

Use one fresh Bash session as a non-root user. Install Git, Python 3.11+, PostgreSQL server and client tools from one installation, and a matching PostGIS extension. The following blocks run in order. Choose a short, private temporary path with enough disk space. Use a new shell without a previous `V3_INPUT` value and set `V3_SOURCE` to a local Git clone to work offline with a pre-populated wheel cache.

```bash
set -euo pipefail
umask 077
LAB=$(python3 -c 'import tempfile,os; print(os.path.realpath(tempfile.mkdtemp(prefix="p3-")))')
export LAB
printf 'Evidence directory %s\n' "$LAB"
REV=42a12f7adfa1141664b3cd34dc2ec313d816ae8e
git clone --no-checkout "${V3_SOURCE:-https://github.com/jamiethompson/postcod.es.git}" "$LAB/src"
cd "$LAB/src"
git -c core.autocrlf=false checkout --detach "$REV"
test "$(git rev-parse HEAD)" = "$REV"
git rev-parse HEAD > "$LAB/revision"
python3 -m venv "$LAB/venv"
source "$LAB/venv/bin/activate"
python -m pip install -e ./pipeline pytest
python -m pip freeze > "$LAB/dependencies.txt"
python -m unittest discover -s tests -p 'test_*.py' -v 2>&1 | tee "$LAB/unit.log"
python -m pytest -q pipeline/tests | tee "$LAB/ids.log"
```

Read `AGENTS.md`, its listed documents and the scoped instructions before changing code. The editable install keeps configuration and SQL paths relative to this checkout. The manifest reader looks for a parent `.git` entry when resolving repository-relative paths. A bare file export can break this.

At handover, the archived snapshot passed 59 root unittest checks and all seven smoke CSVs matched their manifest sizes and SHA-256 digests. The seven identifier tests also passed when called directly. Run them under pytest and execute the PostGIS procedure on the reference machine.

## 3. Bootstrap an isolated cluster

Use the new cluster's local administrator only inside this lab. The socket sits in the private directory, with TCP disabled. Run `exit` when finished to stop the server. Retain the evidence directory until the comparison is complete.

```bash
unset PGHOSTADDR PGSERVICE PGSERVICEFILE PGOPTIONS PGPASSWORD
export PGDATA="$LAB/db" PGHOST="$LAB" PGUSER="$(id -un)" PGPORT=5432
export PGDATABASE=postcod_es_v3_lab PIPELINE_DSN="dbname=postcod_es_v3_lab"
export PIPELINE_PASS5_ENABLE_PPD_TIE_BREAK=0
initdb -D "$PGDATA" -U "$PGUSER" --auth-local=trust --auth-host=reject \
  --encoding=UTF8 --locale=C
pg_ctl -D "$PGDATA" -l "$LAB/postgres.log" -o "-h '' -k '$PGHOST' -p $PGPORT" -w start
trap 'pg_ctl -D "$PGDATA" -m fast -w stop' EXIT
createdb "$PGDATABASE"
test "$(psql -XAt -c 'SHOW data_directory')" = "$PGDATA"
```

### Resolve the two 0019 scripts in a disposable copy

The [migration runner](https://github.com/jamiethompson/postcod.es/blob/42a12f7adfa1141664b3cd34dc2ec313d816ae8e/pipeline/src/pipeline/db/migrations.py) uses only the filename's numeric prefix. Both files resolve to `0019`. A new database can hit a duplicate ledger key. An existing ledger entry can mask a missing migration. Embedded `BEGIN` and `COMMIT` statements mean a failed batch can leave partial changes.

For this **empty reference cluster only**, retain `0019_v3_open_names_feature_expansion_spatial_fallback.sql` and give the USRN change the next number in a temporary copy. The underlying SQL stays byte-identical. Do not run the unmodified `pipeline db migrate` first.

```bash
python - <<'PY' | tee "$LAB/migrations.log"
import hashlib, os, shutil
from pathlib import Path
from pipeline.db.migrations import apply_migrations, discover_migrations

target = Path(os.environ["LAB"]) / "migration-copy"
target.mkdir()
for source in sorted(Path("pipeline/sql/migrations").glob("*.sql")):
    name = source.name
    if name == "0019_v3_usrn_street_type_metadata.sql":
        name = "0020_v3_usrn_street_type_metadata.sql"
    shutil.copyfile(source, target / name)
    print(source.name, name, hashlib.sha256(source.read_bytes()).hexdigest())
versions = [m.version for m in discover_migrations(target)]
if len(versions) != 19 or len(set(versions)) != 19:
    raise SystemExit("Unexpected migration inventory")
for expected in (19, 0):
    actual = apply_migrations(os.environ["PIPELINE_DSN"], target)
    print("Applied", actual)
    if actual != expected:
        raise SystemExit(f"Expected {expected} applied migrations, got {actual}")
PY
psql -X -v ON_ERROR_STOP=1 <<'SQL' | tee "$LAB/schema.log"
SELECT version(), PostGIS_Full_Version();
SELECT version FROM meta.schema_migration ORDER BY version;
SELECT table_schema, table_name, column_name, is_nullable, udt_name
FROM information_schema.columns
WHERE (table_schema, table_name) IN (
  ('stage','streets_usrn_input'), ('core','streets_usrn'),
  ('stage','open_roads_segment'), ('stage','open_names_road_feature')
) AND column_name IN ('street_type','street_name','geom_bng','related_toid')
ORDER BY 1,2,3;
SELECT to_regclass('stage.v_open_names_features_all'),
       to_regclass('stage.idx_stage_open_roads_geom_gist');
SQL
```

Check both street tables for `street_type`, nullable staged street names, both geometries, the road feature's related identifier and non-null view/index names. If migration fails, save logs and retry on another fresh cluster after diagnosis. On recovered installations inspect the ledger **and** actual schema read-only. Record whether neither, one or both scripts took effect. Rehearse a separate forward repair on a restored copy for each state. Never invent ledger entries or assume temporary number 0020 is available elsewhere.

## 4. Exercise the seven imports and ten passes

Run from the reference checkout. On a first smoke run, set `V3_INPUT=v3_smoke` explicitly. The tracked bundle files contain historical database UUIDs. Assemble a private bundle from the seven successful responses in this database. V3 prints JSON on stdout. Keep stderr separate.

```bash
export V3_INPUT="${V3_INPUT:-v3_smoke}"
python - <<'PY'
import json, os, subprocess, time
from pathlib import Path
from pipeline.manifest import BUILD_PROFILES

lab = Path(os.environ["LAB"])
source_dir = Path("data/manifests") / os.environ["V3_INPUT"]
def run(label, *args):
    start = time.perf_counter()
    p = subprocess.run(["pipeline", "--dsn", os.environ["PIPELINE_DSN"], *args],
                       capture_output=True, text=True)
    elapsed = time.perf_counter() - start
    (lab / (label + ".json")).write_text(p.stdout)
    (lab / (label + ".err")).write_text(p.stderr)
    with (lab / "elapsed.tsv").open("a") as log:
        print(label, elapsed, p.returncode, sep="\t", file=log)
    if p.returncode:
        raise SystemExit(f"{label} failed. Inspect the private run logs.")
    return json.loads(p.stdout)

ids = {}
for name in sorted(BUILD_PROFILES["gb_core"]):
    result = run(name, "ingest", "source", "--manifest",
                 str(source_dir / (name + "_manifest.json")))
    if result["source_name"] != name or result["status"] != "ingested":
        raise SystemExit(f"Unexpected source or reused ingest on cold run {name}")
    ids[name] = result["ingest_run_id"]
bundle = lab / "bundle.json"
bundle.write_text(json.dumps({"build_profile":"gb_core","source_runs":ids}))
b = run("bundle", "bundle", "create", "--manifest", str(bundle))
r = run("build", "build", "run", "--bundle-id", b["bundle_id"])
v = run("verify", "build", "verify", "--build-run-id", r["build_run_id"])
if v["status"] != "verified" or len(v["object_hashes"]) != 3:
    raise SystemExit("Incomplete verification")
print(r["build_run_id"], r["dataset_version"])
PY
```

If PostgreSQL reports an indeterminate parameter type for the geometry `WHEN %s IS NULL` tests in `_populate_stage_open_names`, reproduce it first. In the disposable checkout only, cast the tested placeholders to `%s::text`, retain the diff, repeat tests and label the run as a patched reference. Keep a pristine revision for comparison. The fail-fast shell exits on error, stopping the temporary server. Preserve its logs. Run a fresh lab for a new cold trial. If doing a deliberate warm retry in the same intact lab, reuse the saved bundle ID and rerun just the build and verify commands. The cold ingest wrapper deliberately refuses `noop` results. Investigate other failures individually. No publication is required.

## 5. Capture evidence before another build

```bash
RUN=$(python -c 'import json,os; print(json.load(open(os.environ["LAB"]+"/build.json"))["build_run_id"])')
psql -X -v ON_ERROR_STOP=1 -v run="$RUN" <<'SQL' | tee "$LAB/results.log"
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT pass_name, row_count_summary_json FROM meta.build_pass_checkpoint
WHERE build_run_id = :'run'::uuid ORDER BY pass_name;
SELECT object_name, row_count, sha256 FROM meta.canonical_hash
WHERE build_run_id = :'run'::uuid ORDER BY object_name;
SELECT candidate_type, count(*) FROM derived.postcode_street_candidates
WHERE produced_build_run_id = :'run'::uuid GROUP BY 1 ORDER BY 1;
WITH answers AS (
  SELECT postcode, count(*) AS choices
  FROM derived.postcode_streets_final
  WHERE produced_build_run_id = :'run'::uuid GROUP BY postcode
)
SELECT p.status, p.subdivision_code, count(*) AS postcodes,
       count(a.postcode) AS matched,
       count(*) FILTER (WHERE a.choices > 1) AS multiple
FROM core.postcodes p LEFT JOIN answers a USING (postcode)
WHERE p.produced_build_run_id = :'run'::uuid
GROUP BY 1,2 ORDER BY 1,2;
SELECT postcode, street_name, usrn, confidence, probability
FROM derived.postcode_streets_final
WHERE produced_build_run_id = :'run'::uuid AND postcode = 'SW1A 1AA'
ORDER BY probability DESC, street_name COLLATE "C";
COMMIT;
SQL
```

Expect nine input rows, ten checkpoints, three hashes and a final street for the synthetic `SW1A 1AA`. The fixture pairs this postcode with Downing Street and gives the road a unit postcode. Treat both as fabricated test data. The smoke CSV uses `subdivision_code` but V3 reads `ctry25cd` directly during country mapping, so investigate the null subdivision bucket separately. Do not use this fixture for coverage, postal truth or geometry validation.

## 6. Repeat with a representative or national release

1. Start a fresh lab. Restore the **18** GB input files referenced in the seven `data/manifests/real_v3` source manifests under their original repository-relative names. Verify all checksums, territory permissions and capacity first. The original 26.76 GB excludes database, temporary space, WAL and indexes. V3 can process BT rows even under `gb_core`. Use a permitted filtered dataset for both engines if needed, with new manifests and a distinct experiment label. Keep the original manifests unchanged.
2. Set `export V3_INPUT=real_v3` before section 4 and repeat sections 4 and 5 with that value or an equivalent approved manifest directory. Exclude PPD. Preserve the source dates and report any substitutions. Separate missing inputs from failed imports.
3. Save projection rows, candidate counts and lineage before rerunning the same bundle. Replays can replace tables of the same name. Treat V3 hashes as receipts for that run. Bundle identity includes ingest UUIDs and the API hashes include version fields. Follow [verification](09-verification.md) for semantic comparisons.
4. The timer records CLI wall time including process startup and commit. Checkpoints use transaction-start `now()`. Avoid estimating per-pass durations by subtracting them. Instrument individual passes and source steps as described in [performance](08-performance.md). Use `--resume` only on the same intact lineage after checking unlogged raw and staged rows. An interrupted or superseded staging area requires a fresh run.
5. Record any deviations with their patches. After any section 7 diagnostic, stop the lab with `exit`. Keep the private logs, dependency list and evidence required for reproduction. Follow [release](10-release.md) for production cutover.

## 7. Diagnose missing streets on the frozen run

Run this optional diagnostic **before leaving the lab** on a permitted, completed V3 snapshot. Use a read-only psql session, set the psql variable `run` to the build UUID as in section 5, and check that both staging tables still contain that run's expected non-zero counts. An unlogged table may have been emptied on restart. A later pass 0b can truncate staging for every run. Stop on either mismatch. After step 5, keep the shell's `RUN` variable and start `psql -X -v ON_ERROR_STOP=1 -v run="$RUN"`. Use `BEGIN TRANSACTION READ ONLY` and finish with `ROLLBACK`.

```sql
WITH gaps AS (
    SELECT p.produced_build_run_id AS run_id, p.subdivision_code, p.postcode
    FROM core.postcodes AS p
    WHERE p.produced_build_run_id = :'run'::uuid
      AND p.status = 'active'
      AND p.subdivision_code IN ('GB-ENG', 'GB-SCT', 'GB-WLS')
      AND p.postcode NOT LIKE 'BT%'
      AND p.postcode NOT IN ('GIR 0AA')
      AND NOT EXISTS (
          SELECT 1 FROM derived.postcode_streets_final AS f
          WHERE f.produced_build_run_id = p.produced_build_run_id
            AND f.postcode = p.postcode
            AND NULLIF(trim(f.street_name), '') IS NOT NULL
      )
), per_postcode AS (
    SELECT g.subdivision_code, g.postcode,
           CASE WHEN count(n.uprn) = 0 THEN '1 No postcode to UPRN link'
                WHEN count(l.usrn) = 0 THEN '2 No UPRN to USRN link'
                WHEN count(NULLIF(trim(s.street_name), '')) = 0
                    THEN '3 USRN without name'
                ELSE '4 Name available but absent from final output'
           END AS gap
    FROM gaps AS g
    LEFT JOIN stage.nsul_uprn_postcode AS n
      ON n.build_run_id = g.run_id
     AND n.postcode_norm = replace(g.postcode, ' ', '')
    LEFT JOIN stage.open_lids_uprn_usrn AS l
      ON l.build_run_id = g.run_id AND l.uprn = n.uprn
    LEFT JOIN core.streets_usrn AS s
      ON s.produced_build_run_id = g.run_id AND s.usrn = l.usrn
    GROUP BY g.subdivision_code, g.postcode
)
SELECT subdivision_code, gap, count(*) AS missing_postcodes
FROM per_postcode
GROUP BY subdivision_code, gap
ORDER BY subdivision_code, gap;
```

Each postcode counts once, at its furthest reachable link. Check unknown subdivision codes separately. Group 4 deserves a check of candidate creation, rejections and finalisation before buying data. This is a diagnostic of V3, which has no equivalent of every V4 rejection class. For the complete classification see [09](09-verification.md).
