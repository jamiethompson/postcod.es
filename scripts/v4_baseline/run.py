"""Reproduce the pinned V3 smoke baseline in an owned, TCP-disabled lab.

No DSN, input manifest directory or publication command is accepted. All runtime
repairs and renamed migrations belong only to a newly cloned temporary checkout.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import difflib
import hashlib
from importlib import metadata
import json
import os
import platform
from pathlib import Path
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time

REFERENCE = "42a12f7adfa1141664b3cd34dc2ec313d816ae8e"
SOURCES = ("nsul", "onspd", "os_open_lids", "os_open_names", "os_open_roads",
           "os_open_uprn", "os_open_usrn")
WORKFLOW = Path("pipeline/src/pipeline/build/workflows.py")
REMOVED_PG_ENV = ("PGHOSTADDR", "PGSERVICE", "PGSERVICEFILE", "PGSYSCONFDIR",
                  "PGOPTIONS", "PGPASSWORD", "PGPASSFILE", "PGREQUIRESSL",
                  "PGSSLMODE", "PGTARGETSESSIONATTRS", "PIPELINE_DSN")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True, default=str) + "\n")


def lab_environment(lab, checkout):
    # Start from the user's environment for executable/library discovery, but
    # remove every libpq input before constructing an explicit owned connection.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("PG") and k not in REMOVED_PG_ENV
           and not k.startswith("PIPELINE_") and not k.startswith("PYTHON")}
    env.update(PGDATA=str(lab / "db"), PGHOST=str(lab), PGUSER="baseline_owner",
               PGPORT="5432", PGDATABASE="postgres", PGCONNECT_TIMEOUT="5",
               PGSSLMODE="disable", PGTARGETSESSIONATTRS="any",
               PYTHONPATH=str(checkout / "pipeline/src"),
               PIPELINE_PASS5_ENABLE_PPD_TIE_BREAK="0", TZ="UTC")
    return env


@contextmanager
def owned_pg_defaults(env):
    """Apply the same libpq isolation to the synchronous driver connection."""
    inherited = {k: v for k, v in os.environ.items() if k.startswith("PG")}
    try:
        for key in inherited:
            del os.environ[key]
        os.environ.update({k: v for k, v in env.items() if k.startswith("PG")})
        yield
    finally:
        for key in list(os.environ):
            if key.startswith("PG"):
                del os.environ[key]
        os.environ.update(inherited)


def repair_text(original, through):
    """Apply narrow, counted diagnostic repairs, never a broad saved patch."""
    text = original
    if through >= 1:
        old = "WHEN %s IS NULL THEN NULL"
        if text.count(old) != 2:
            raise ValueError("Unexpected geometry repair sites")
        text = text.replace(old, "WHEN %s::text IS NULL THEN NULL")
    if through >= 2:
        pattern = r"COUNT\(\*\)::bigint FILTER \((WHERE [^\n]+)\)"
        text, count = re.subn(pattern, r"(COUNT(*) FILTER (\1))::bigint", text)
        if count != 6:
            raise ValueError("Unexpected FILTER repair sites")
    if through >= 3:
        old = "'tie_break_basis', %s,"
        if text.count(old) != 1:
            raise ValueError("Unexpected jsonb repair sites")
        text = text.replace(old, "'tie_break_basis', %s::text,")
    return text


def copy_migrations(source, target, rename=False, omit=None):
    target.mkdir()
    receipt = []
    for path in sorted(source.glob("*.sql")):
        if path.name == omit:
            continue
        name = path.name
        if rename and name == "0019_v3_usrn_street_type_metadata.sql":
            name = "0020_v3_usrn_street_type_metadata.sql"
        output = target / name
        shutil.copyfile(path, output)
        if output.read_bytes() != path.read_bytes():
            raise AssertionError("Migration SQL bytes changed")
        receipt.append({"original": path.name, "temporary": name,
                        "sha256": digest(path.read_bytes())})
    return receipt


def smoke_inventory(checkout):
    files = []
    for source in SOURCES:
        path = checkout / f"data/manifests/v3_smoke/{source}_manifest.json"
        manifest = json.loads(path.read_text())
        if manifest["source_name"] != source:
            raise ValueError("Manifest source mismatch")
        for entry in manifest["files"]:
            member = (checkout / entry["file_path"]).resolve()
            if not member.is_relative_to(checkout.resolve()):
                raise ValueError("Manifest escapes checkout")
            data = member.read_bytes()
            actual = digest(data)
            if actual != entry["sha256"] or len(data) != entry["size_bytes"]:
                raise ValueError("Smoke integrity mismatch")
            files.append({"source": source, "path": entry["file_path"],
                          "sha256": actual, "bytes": len(data),
                          "rows": len(data.decode().splitlines()) - 1})
    return files


def canonical_rows(rows):
    """Sort row encodings without changing nested ordered arrays or scalar types."""
    return sorted(json.dumps(row, sort_keys=True, ensure_ascii=True,
                             separators=(",", ":"), default=str) for row in rows)


def validate_migration_cases(cases):
    """Regression expectations for the pinned collision, including masked states."""
    def has(case, schema, table, column):
        return any(row[:3] == [schema, table, column] or tuple(row[:3]) == (schema, table, column)
                   for row in cases[case]["schema"]["columns"])
    if cases["fresh_failure"]["exit"] == 0:
        raise AssertionError("Pristine duplicate migration unexpectedly succeeded")
    for case in ("fresh_failure", "partial_rerun", "renamed_fresh"):
        if not has(case, "stage", "streets_usrn_input", "street_type") or not has(case, "stage", "open_roads_segment", "geom_bng"):
            raise AssertionError(f"Expected both DDL bodies in {case}")
    for case in ("partial_rerun", "expansion_only", "usrn_only"):
        if cases[case]["stdout"]["migrations_applied"] != 0:
            raise AssertionError(f"Expected masked no-op in {case}")
    if has("expansion_only", "stage", "streets_usrn_input", "street_type"):
        raise AssertionError("Expansion-only case unexpectedly has USRN metadata")
    if has("usrn_only", "stage", "open_roads_segment", "geom_bng"):
        raise AssertionError("USRN-only case unexpectedly has expansion geometry")
    if cases["usrn_only"]["schema"]["objects"] != (None, None) and cases["usrn_only"]["schema"]["objects"] != [None, None]:
        raise AssertionError("USRN-only case unexpectedly has expansion objects")
    if cases["renamed_fresh"]["first"] != 19 or cases["renamed_fresh"]["second"] != 0:
        raise AssertionError("Renamed-copy migration is not idempotent")


def timing_summary(samples):
    groups = {}
    for sample in samples:
        groups.setdefault(sample["node"], []).append(sample["wall_ns"] / 1e9)
    return {node: {"samples": len(values), "median_s": statistics.median(values),
                   "min_s": min(values), "max_s": max(values)}
            for node, values in sorted(groups.items())}


class Lab:
    def __init__(self, repository, pg_bin, parent):
        self.repository, self.pg_bin = repository.resolve(), pg_bin.resolve()
        self.path = Path(tempfile.mkdtemp(prefix="p3-", dir=parent)).resolve()
        self.path.chmod(0o700)
        self.checkout = self.path / "src"
        self.env = lab_environment(self.path, self.checkout)
        self.samples = []
        self.running = False

    def run(self, label, args, *, env=None, expected=0, cwd=None):
        start, cpu = time.perf_counter_ns(), time.process_time_ns()
        started_at = datetime.now(timezone.utc).isoformat()
        result = subprocess.run([str(x) for x in args], env=env or self.env,
                                cwd=cwd or self.checkout, capture_output=True, text=True)
        self.samples.append({"node": label, "wall_ns": time.perf_counter_ns() - start,
                             "started_at_utc": started_at,
                             "driver_cpu_ns": time.process_time_ns() - cpu,
                             "returncode": result.returncode})
        # Public/private receipt paths use symbolic roots. stderr may contain lab
        # paths; normalise only these owned paths, never read user credentials.
        def redacted(value):
            return value.replace(str(self.path), "<LAB>").replace(str(self.repository), "<REPOSITORY>")
        (self.path / f"{label}.stdout").write_text(redacted(result.stdout))
        (self.path / f"{label}.stderr").write_text(redacted(result.stderr))
        with (self.path / "commands.jsonl").open("a") as log:
            log.write(json.dumps({"label": label, "argv": [redacted(str(x)) for x in args],
                                  "returncode": result.returncode}) + "\n")
        if expected is not None and result.returncode != expected:
            raise RuntimeError(f"{label}: expected exit {expected}, got {result.returncode}; inspect lab logs")
        return result

    def cli(self, label, database, *args, probe=False, expected=0):
        env = dict(self.env, PGDATABASE=database)
        dsn = f"host={self.path} port=5432 user=baseline_owner dbname={database}"
        if probe:
            env["V3_BASELINE_TIMINGS"] = str(self.path / f"{label}.nodes.jsonl")
            command = [sys.executable, str(Path(__file__).with_name("cli_probe.py").resolve())]
        else:
            command = [sys.executable, "-m", "pipeline.cli"]
        return self.run(label, [*command, "--dsn", dsn, *args], env=env, expected=expected)

    def connection(self, database):
        import psycopg
        # Explicit complete DSN defeats inherited libpq defaults.
        with owned_pg_defaults(self.env):
            return psycopg.connect(host=str(self.path), port=5432, user="baseline_owner",
                                   dbname=database, connect_timeout=5, sslmode="disable",
                                   options="", password="", passfile=str(self.path / "no-password-file"),
                                   target_session_attrs="any")

    def assert_owned(self, database="postgres"):
        with self.connection(database) as conn:
            directory, listen = conn.execute("SELECT current_setting('data_directory'), current_setting('listen_addresses')").fetchone()
            if Path(directory).resolve() != self.path / "db" or listen != "":
                raise RuntimeError("Refusing DDL outside the owned TCP-disabled cluster")

    def create_database(self, name):
        self.assert_owned()
        self.run(f"create-{name}", [self.pg_bin / "createdb", name])
        self.assert_owned(name)

    def start(self):
        self.run("clone", ["git", "clone", "--no-checkout", "--no-hardlinks", self.repository, self.checkout], cwd=self.path)
        self.run("checkout", ["git", "-c", "core.autocrlf=false", "checkout", "--detach", REFERENCE])
        if len(str(self.path / ".s.PGSQL.5432").encode()) >= 100:
            raise ValueError("Choose a shorter --lab-parent for the private Unix socket")
        self.run("initdb", [self.pg_bin / "initdb", "-D", self.path / "db", "-U", "baseline_owner",
                            "--auth-local=trust", "--auth-host=reject", "--encoding=UTF8", "--locale=C"])
        try:
            self.run("start", [self.pg_bin / "pg_ctl", "-D", self.path / "db", "-l", self.path / "postgres.log",
                               "-o", f"-h '' -k '{self.path}' -p 5432", "-w", "start"])
            self.running = True
            self.assert_owned()
        except BaseException:
            self.stop()
            raise

    def stop(self):
        # pg_ctl checks this owned PGDATA even if startup was interrupted.
        if (self.path / "db/postmaster.pid").exists():
            self.run("stop", [self.pg_bin / "pg_ctl", "-D", self.path / "db", "-m", "fast", "-w", "stop"])
        self.running = False
        dump(self.path / "cli-timings.json", self.samples)

    def migrate(self, label, database, directory, expected=0):
        code = "from pathlib import Path; from pipeline.db.migrations import apply_migrations; import sys; print(apply_migrations(sys.argv[1],Path(sys.argv[2])))"
        dsn = f"host={self.path} port=5432 user=baseline_owner dbname={database}"
        self.assert_owned(database)
        return self.run(label, [sys.executable, "-c", code, dsn, directory], expected=expected)

    def schema(self, database):
        with self.connection(database) as conn:
            versions = [r[0] for r in conn.execute("SELECT version FROM meta.schema_migration ORDER BY version")]
            columns = list(conn.execute("""SELECT table_schema,table_name,column_name,is_nullable,udt_name
                FROM information_schema.columns WHERE (table_schema,table_name) IN
                (('stage','streets_usrn_input'),('core','streets_usrn'),('stage','open_names_road_feature'),('stage','open_roads_segment'))
                AND column_name IN ('street_class','street_type','street_name','geom_bng','related_toid') ORDER BY 1,2,3"""))
            objects = conn.execute("SELECT to_regclass('stage.v_open_names_features_all')::text,to_regclass('stage.idx_stage_open_roads_geom_gist')::text").fetchone()
            geometries = list(conn.execute("SELECT f_table_schema,f_table_name,f_geometry_column,coord_dimension,srid,type FROM geometry_columns WHERE f_table_schema='stage' ORDER BY 1,2,3"))
        return {"ledger": versions, "columns": columns, "objects": objects, "geometries": geometries}


def migration_cases(lab):
    source = lab.checkout / "pipeline/sql/migrations"
    renamed = lab.path / "renamed-migrations"
    receipt = copy_migrations(source, renamed, rename=True)
    dump(lab.path / "migration-copy.json", receipt)
    cases = {}
    # Exact real CLI failure, then rerun to show how 0019 can hide the other script.
    lab.create_database("collision")
    failed = lab.cli("collision-first", "collision", "db", "migrate", expected=None)
    if failed.returncode == 0 or "23505" not in failed.stderr and "duplicate key" not in failed.stderr:
        raise AssertionError("Pinned duplicate migration did not reproduce")
    cases["fresh_failure"] = {"exit": failed.returncode, "schema": lab.schema("collision")}
    rerun = lab.cli("collision-rerun", "collision", "db", "migrate")
    cases["partial_rerun"] = {"stdout": json.loads(rerun.stdout), "schema": lab.schema("collision")}
    # Both valid partial histories must be inspected, never inferred from ledger.
    for label, omitted in (("expansion_only", "0019_v3_usrn_street_type_metadata.sql"),
                           ("usrn_only", "0019_v3_open_names_feature_expansion_spatial_fallback.sql")):
        directory = lab.path / label
        copy_migrations(source, directory, omit=omitted)
        lab.create_database(label)
        lab.migrate(f"{label}-setup", label, directory)
        rerun = lab.cli(f"{label}-rerun", label, "db", "migrate")
        cases[label] = {"stdout": json.loads(rerun.stdout), "schema": lab.schema(label)}
    lab.create_database("fully_applied")
    applied = lab.migrate("renamed-first", "fully_applied", renamed)
    second = lab.migrate("renamed-second", "fully_applied", renamed)
    if applied.stdout.strip() != "19" or second.stdout.strip() != "0":
        raise AssertionError("Unexpected renamed-copy migration counts")
    cases["renamed_fresh"] = {"first": 19, "second": 0, "schema": lab.schema("fully_applied")}
    validate_migration_cases(cases)
    dump(lab.path / "migration-cases.json", cases)
    return renamed, cases


def smoke(lab, database, label, migrations, *, probe=False):
    lab.create_database(database)
    lab.migrate(f"{label}-migrate", database, migrations)
    ids, imports = {}, []
    for source in SOURCES:
        result = json.loads(lab.cli(f"{label}-ingest-{source}", database, "ingest", "source", "--manifest",
                            f"data/manifests/v3_smoke/{source}_manifest.json", probe=probe).stdout)
        if result["status"] != "ingested" or result["source_name"] != source:
            raise AssertionError("Cold ingest was reused or source mismatched")
        ids[source] = result["ingest_run_id"]
        imports.append(result)
    bundle = lab.path / f"{label}-bundle.json"
    dump(bundle, {"build_profile": "gb_core", "source_runs": ids})
    built_bundle = json.loads(lab.cli(f"{label}-bundle", database, "bundle", "create", "--manifest", bundle).stdout)
    result = lab.cli(f"{label}-build", database, "build", "run", "--bundle-id", built_bundle["bundle_id"], probe=probe, expected=None)
    if result.returncode:
        with lab.connection(database) as conn:
            failure = conn.execute("SELECT current_pass,error_text FROM meta.build_run ORDER BY started_at_utc DESC LIMIT 1").fetchone()
        return {"status": "failed", "exit": result.returncode, "failure": failure, "imports": imports}
    build = json.loads(result.stdout)
    verified = json.loads(lab.cli(f"{label}-verify", database, "build", "verify", "--build-run-id", build["build_run_id"], probe=probe).stdout)
    run_id, version = build["build_run_id"], build["dataset_version"]
    if not re.fullmatch(r"[a-zA-Z0-9_]+", version):
        raise ValueError("Unsafe version table suffix")
    suffix = version.replace("-", "_")
    with lab.connection(database) as conn:
        checkpoints = list(conn.execute("SELECT pass_name,row_count_summary_json FROM meta.build_pass_checkpoint WHERE build_run_id=%s ORDER BY pass_name", (run_id,)))
        hashes = list(conn.execute("SELECT object_name,row_count,sha256 FROM meta.canonical_hash WHERE build_run_id=%s ORDER BY object_name", (run_id,)))
        candidates = list(conn.execute("SELECT candidate_type,count(*) FROM derived.postcode_street_candidates WHERE produced_build_run_id=%s GROUP BY 1 ORDER BY 1", (run_id,)))
        final = list(conn.execute("SELECT postcode,street_name,usrn,confidence,frequency_score::text,probability::text FROM derived.postcode_streets_final WHERE produced_build_run_id=%s ORDER BY postcode,street_name", (run_id,)))
        # Compare all public fields, excluding execution-only identities. Keep
        # source arrays, names, nulls, numeric values, and ordered streets intact.
        outputs = {"final": final}
        outputs["candidate_evidence"] = list(conn.execute("""SELECT c.postcode,c.street_name_raw,c.street_name_canonical,c.usrn,
            c.candidate_type,c.confidence,c.evidence_ref,c.source_name,i.file_set_sha256,c.evidence_json
            FROM derived.postcode_street_candidates c JOIN meta.ingest_run i ON i.run_id=c.ingest_run_id
            WHERE c.produced_build_run_id=%s""", (run_id,)))
        outputs["promotion_lineage"] = list(conn.execute("""SELECT p.postcode,p.evidence_ref,p.candidate_type,
            c.evidence_ref,c.candidate_type,l.relation_type FROM derived.postcode_street_candidate_lineage l
            JOIN derived.postcode_street_candidates p ON p.candidate_id=l.parent_candidate_id
            JOIN derived.postcode_street_candidates c ON c.candidate_id=l.child_candidate_id
            WHERE l.produced_build_run_id=%s""", (run_id,)))
        outputs["final_sources"] = list(conn.execute("""SELECT f.postcode,f.street_name,s.source_name,
            i.file_set_sha256,s.candidate_type,s.contribution_weight::text FROM derived.postcode_streets_final_source s
            JOIN derived.postcode_streets_final f ON f.final_id=s.final_id
            JOIN meta.ingest_run i ON i.run_id=s.ingest_run_id WHERE s.produced_build_run_id=%s""", (run_id,)))
        outputs["final_candidates"] = list(conn.execute("""SELECT f.postcode,f.street_name,c.evidence_ref,
            c.candidate_type,c.source_name,l.link_rank FROM derived.postcode_streets_final_candidate l
            JOIN derived.postcode_streets_final f ON f.final_id=l.final_id
            JOIN derived.postcode_street_candidates c ON c.candidate_id=l.candidate_id
            WHERE l.produced_build_run_id=%s""", (run_id,)))
        for role in ("postcode_lookup", "postcode_street_lookup"):
            table = f"api.{role}__{suffix}"
            outputs[role] = [r[0] for r in conn.execute(f"SELECT to_jsonb(t)-'dataset_version'-'produced_build_run_id' FROM {table} t")]
        publication_count = conn.execute("SELECT count(*) FROM meta.dataset_publication").fetchone()[0]
        version_info = conn.execute("SELECT version(),PostGIS_Full_Version()").fetchone()
    if len(imports) != 7 or sum(r["rows_loaded"] for r in imports) != 9 or len(checkpoints) != 10 or len(hashes) != 3 or not final:
        raise AssertionError("Smoke counts differ from 7 imports / 9 rows / 10 checkpoints / 3 hashes / final street")
    if publication_count != 0 or verified["status"] != "verified":
        raise AssertionError("Unexpected publication or verification status")
    semantic = {role: digest(("\n".join(canonical_rows(rows)) + "\n").encode()) for role, rows in outputs.items()}
    receipt = {"status": "verified", "imports": imports, "build": build, "verify": verified,
               "checkpoints": checkpoints, "canonical_hashes": hashes, "candidates": candidates,
               "outputs": outputs, "semantic_hashes": semantic, "publication_count": publication_count,
               "database_versions": version_info}
    dump(lab.path / f"{label}-receipt.json", receipt)
    return receipt


def execute(lab, trials):
    environment = {"python": platform.python_version(), "platform": platform.platform(), "machine": platform.machine(),
                   "logical_cpus": os.cpu_count(), "disk_free_bytes_at_start": shutil.disk_usage(lab.path).free,
                   "dependencies": {package: metadata.version(package) for package in ("psycopg", "psycopg-binary", "pytest")},
                   "external_load": "Uncontrolled; no exclusive machine reservation", "os_cache": "Not flushed",
                   "harness_files": [{"path": str(path.relative_to(lab.repository)), "sha256": digest(path.read_bytes())}
                                     for path in sorted((lab.repository / "scripts/v4_baseline").glob("*.py"))]}
    if sys.platform == "darwin":
        for key in ("hw.model", "hw.ncpu", "hw.memsize"):
            environment[key] = subprocess.check_output(["sysctl", "-n", key], text=True).strip()
    dump(lab.path / "environment.json", environment)
    lab.start()
    inventory = smoke_inventory(lab.checkout)
    dump(lab.path / "smoke-inputs.json", inventory)
    migrations, cases = migration_cases(lab)
    pristine = (lab.checkout / WORKFLOW).read_text()
    repairs = []
    for level, label in enumerate(("pristine", "geometry", "filter", "jsonb")):
        repaired = repair_text(pristine, level)
        (lab.checkout / WORKFLOW).write_text(repaired)
        diff = "".join(difflib.unified_diff(pristine.splitlines(True), repaired.splitlines(True),
                                          fromfile=str(WORKFLOW), tofile=str(WORKFLOW)))
        (lab.path / f"repair-{level}.patch").write_text(diff)
        receipt = smoke(lab, f"repair_{level}", label, migrations)
        repairs.append({"label": label, "patch_sha256": digest(diff.encode()),
                        "workflow_sha256": digest(repaired.encode()), "result": receipt})
        if level < 3 and receipt["status"] != "failed":
            raise AssertionError("Expected intermediate baseline failure was absent")
        expected_failures = ("could not determine data type of parameter $10", 'syntax error at or near "FILTER"', "could not determine data type of parameter $2")
        if level < 3 and expected_failures[level] not in receipt["failure"][1]:
            raise AssertionError(f"Unexpected first error in {label}")
        if level == 3 and receipt["status"] != "verified":
            raise AssertionError("Fully patched reference did not verify")
    dump(lab.path / "repair-cases.json", repairs)
    warmup = smoke(lab, "warmup", "warmup", migrations, probe=True)
    if warmup["status"] != "verified":
        raise AssertionError("Warmup did not verify")
    comparison = []
    expected = repairs[-1]["result"]["semantic_hashes"]
    for trial in range(trials):
        # Alternate order; fresh databases are application-cold, OS cache unknown.
        for arm in (("control", "timed") if trial % 2 == 0 else ("timed", "control")):
            label = f"trial{trial + 1}_{arm}"
            receipt = smoke(lab, label, label, migrations, probe=arm == "timed")
            if receipt["status"] != "verified" or receipt["semantic_hashes"] != expected:
                raise AssertionError(f"Output mismatch in {label}")
            comparison.append({"trial": trial + 1, "arm": arm, "semantic_hashes": receipt["semantic_hashes"],
                               "build_run_id": receipt["build"]["build_run_id"]})
    node_samples = []
    for path in sorted(lab.path.glob("trial*_timed-*.nodes.jsonl")):
        for line in path.read_text().splitlines():
            node_samples.append(dict(json.loads(line), command=path.name.removesuffix(".nodes.jsonl")))
    dump(lab.path / "node-timings.json", node_samples)
    aggregate = []
    for sample in lab.samples:
        match = re.fullmatch(r"trial\d+_(control|timed)-(ingest-.+|build|verify)", sample["node"])
        if match:
            aggregate.append(dict(sample, node="-".join(match.groups())))
    dump(lab.path / "timing-summary.json", {"cli": timing_summary(aggregate), "nodes": timing_summary(node_samples)})
    summary = {"reference_revision": REFERENCE, "implementation_base": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=lab.repository, text=True).strip(),
               "trials_per_arm": trials, "smoke_inputs": inventory, "migration_cases": cases,
               "repairs": repairs, "comparison": comparison,
               "limitations": ["Synthetic smoke only", "No national processing or rights validation", "OS caches not flushed", "CPU samples exclude PostgreSQL server CPU", "Peak RAM/scratch, WAL and spill unmeasured", "No live database or publication"]}
    dump(lab.path / "summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--pg-bin", type=Path, required=True, help="One matching PostgreSQL/PostGIS installation's bin directory")
    parser.add_argument("--lab-parent", type=Path, default=Path(tempfile.gettempdir()))
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args()
    if args.trials < 3:
        parser.error("At least three trials per arm are required")
    for executable in ("initdb", "pg_ctl", "createdb"):
        if not (args.pg_bin / executable).is_file():
            parser.error(f"Missing {executable} in --pg-bin")
    lab = Lab(args.repository, args.pg_bin, args.lab_parent)
    def terminate(_signum, _frame):
        raise KeyboardInterrupt("Terminated; stopping owned lab")
    signal.signal(signal.SIGTERM, terminate)
    print(f"Private baseline lab: {lab.path}", flush=True)
    try:
        execute(lab, args.trials)
        print("Baseline complete; summary.json and raw receipts retained in the private lab.")
    finally:
        lab.stop()


if __name__ == "__main__":
    main()
