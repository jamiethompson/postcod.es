# Reproduce the M0 lab

Run from the repository root as a non-root user. Use Python 3.11+ with a working venv module, matching PostgreSQL server/client binaries, and installed PostGIS for that server. The recorded environment used Python 3.14, PostgreSQL 18.2 and PostGIS 3.6.2. The reference Git commit must be available locally. No dataset download or existing database is needed.

```bash
V3_ENV="$(mktemp -d -t p3env)"
python3.14 -m venv "$V3_ENV"
"$V3_ENV/bin/python" -m pip install -r scripts/v4_baseline/requirements.txt
PYTHONPATH=pipeline/src "$V3_ENV/bin/python" -m unittest discover -s tests -p 'test_*.py' -v
PYTHONPATH=pipeline/src "$V3_ENV/bin/python" -m pytest -q pipeline/tests
PG_BIN="$(brew --prefix postgresql@18)/bin"
"$V3_ENV/bin/python" scripts/v4_baseline/run.py --pg-bin "$PG_BIN" --trials 5
```

On other systems set `PG_BIN` to one matching installation's binary directory. Do not select a different PostgreSQL version merely because its commands appear first on `PATH`. Prepopulate a wheel cache and add `--no-index --find-links` to the install command when reproducing offline. Runtime and fixture tests do not download inputs.

The driver creates a new private lab, prints its location and retains it after stopping PostgreSQL. It accepts no DSN, source manifest override, real input profile or publication command. It strips inherited PostgreSQL/Python/pipeline routing, selects its own socket/user/database, disables TCP and verifies both `data_directory` and `listen_addresses` before destructive DDL. A long temporary parent is rejected before startup; use `--lab-parent "$V3_LAB_PARENT"` with an operator-selected short private temporary parent if needed. Do not point this procedure at a shared cluster or reuse an existing PGDATA.

The lab clones the pinned revision, verifies smoke hashes, reproduces pristine and partially applied migration histories, uses a byte-identical renamed migration copy only on fresh databases, and runs pristine plus three incremental diagnostic repair cases. It then runs a warm-up and alternating fresh-database control/timed pairs, requiring matching outputs. Exceptions, Ctrl-C and SIGTERM stop the owned cluster in `finally`; an uncatchable process/host failure still requires operator inspection. Inspect the owned lab's `postmaster.pid` and `postgres.log` before manual cleanup; never issue a global PostgreSQL stop command.

Set `V3_LAB` to the printed private lab location. After a successful run and server shutdown, export only the allowlisted, redacted receipts to a **new** evidence directory:

```bash
"$V3_ENV/bin/python" scripts/v4_baseline/export_evidence.py \
  "$V3_LAB" docs/spec/pipeline_v4/m0/reproduction-evidence --pg-bin "$PG_BIN"
"$V3_ENV/bin/python" scripts/v4_baseline/alias_benchmark.py --help
```

Do not copy the whole lab into Git: it contains PGDATA, private source checkout and raw logs. The exporter refuses a running lab or unredacted local paths. Keep raw evidence privately until review; remove only the owned temporary environment/lab when no longer needed. Exported `environment.json` fingerprints the executed harness source, and the artifact manifest hashes each exported receipt. Bind them to the tested delivery commit when publishing the PR.

For the optional alias benchmark, follow its CLI help and the committed receipt's parameters. It compares pure Python field lookup against a precompiled candidate cache, validates complete tuple equality, and excludes database work. It is separate from the real CLI baseline.

Failure triage begins with `commands.jsonl`, the named command's stderr and the latest successful receipt. Expected pristine defects are asserted by the harness; an unexpected failure stops the run. Do not continue on a valuable database, hide a different first error, apply a broad patch, manufacture migration history or label incomplete output verified. A future production repair should cover both single-migration historical states independently and preserve original migration provenance.
