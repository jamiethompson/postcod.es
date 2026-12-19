# M1b isolated registry and command infrastructure

Owner: Grace; issue [#17](https://github.com/jamiethompson/postcod.es/issues/17).
Base: `95c32df4abf05dc590fbe7662e2e05f021150b7f`, branch
`develop/v4-17-registry-cli`. The preserved r1 handover, C0 contracts and M0
receipts are the specification. Shared canonical implementation and relation
bundle arrive from M1a and the lead contract checkpoint. This change owns V4
registry/CLI modules, packaged SQL, the minimal parent dispatch, installation
and disposable PostgreSQL tests. It does not repair historical V3 migrations.

## Supported environment and installation

M1 supports **lab only**, PostgreSQL major 18, PostGIS 3.6, UTF8, and Unicode
17.0.0. The tested installation lock is macOS arm64 CPython 3.15. The main
package retains `requires-python >=3.11`: importing or running V3 does not
activate the V4 Unicode guard. Other platforms/version families require their
own dependency lock and tested matrix before a support claim.

From the repository root, with working CPython 3.14/pip as a download-only
bootstrap and CPython 3.15 selected explicitly:

```bash
python3.14 scripts/v4_registry/install.py --python "$(command -v python3.15)" --venv "$PWD/.venv-v4"
.venv-v4/bin/pipeline v4 --help
```

`requirements-macos-arm64-py315.lock` pins every runtime/build/test wheel and
SHA-256. Download uses `--require-hashes`, binary wheels and the explicit target
platform/ABI. `--wheelhouse DIR` supports a predownloaded offline wheel cache;
the same hash checks still run. The installer creates a new venv without pip,
installs locked wheels using the target interpreter and `installer`, builds the
package in a temporary source copy, installs its wheel, then checks metadata
dependency closure, actual console help and bundled resources outside the
checkout. Nothing installs globally. This avoids an observed CPython 3.15 pip
bootstrap failure in the constrained lab, where macOS version detection returned
an empty string. Both psycopg and its binary extra are installed at 3.3.10.

The [M3 CI prerequisite](../m3/ci.md) automates this same installation and owned
database test path. Optional `--evidence-dir DIR` retains the built application
wheel and install receipt; actual arm64 execution is also accepted from an
official universal2 interpreter.

V4 SQL is package data at `pipeline.v4/sql/migrations`; relation contracts are
package data at `pipeline.v4/contracts`. Neither depends on the caller's working
directory. V3 continues to discover only `pipeline/sql/migrations`.

## Explicit target designation

`doctor` and `migrate` require a reviewed `v4-target.json` in the selected data
root. It is a closed JSON object, provisioned by the operator or disposable test
harness, with exactly these keys:

```json
{"schema":"v4.target/1","environment":"lab","database":"dedicated_lab","user":"migration_owner","system_identifier":"123456789","host":"lab-db.example.invalid","port":5432,"allow_initialise":true}
```

The host value is an illustrative operator-selected endpoint. Do not copy the
example identity. The actual database, authenticated role, `pg_control_system`
cluster identifier, resolved connection host and port must all match. Checking
the control-system identity requires the migration owner's database permission;
permission failures are safe engine failures. `allow_initialise` is a strict
boolean. Root and target file must belong to the current OS user, cannot be
group/world writable, and cannot traverse symlinks. Unknown or duplicate keys,
partial schemas, missing designation, incorrect identity and unsupported
versions fail before DDL.

Use one complete explicit DSN (`host`, `port`, `dbname`, `user`) or one reviewed
libpq service. Supply it as the existing global `--dsn` before `v4`, or as
`PIPELINE_DSN`; an explicit flag takes precedence. No V3 default DSN is consulted.
Multi-endpoint DSNs and inherited routing/session overrides are refused. Passwords
may come from the operator's secure libpq setup; diagnostics never echo the DSN
or server error. Environment and root come from command flags or
`POSTCODES_V4_ENV` / `POSTCODES_V4_ROOT`.

Initialisation requires an explicitly designated clean database. PostGIS's own
extension objects are allowed. Other application schemas, public tables and
functions are refused. The four schemas are `v4_meta`, `v4_work`, `v4_release` and
`api_v4`. Public receives no V4 schema/table/function grants. This is infrastructure
for the dedicated migration owner; M1 does not provision production service roles
or claim the later sealing/publisher procedures exist.

## Migration transaction and registry

Every packaged SQL file has a unique numeric version, safe filename and exact
SHA-256. The ledger stores version, filename, digest, application time and full
40-character source checkout. A changed filename or applied digest, unsupported
history, empty ledger or non-prefix history fails before executing pending SQL.
The reviewed SQL guard rejects top-level transaction control while permitting
quoted PL/pgSQL bodies; it is not an untrusted SQL sandbox.

One transaction-scoped advisory lock serializes the complete preflight and all
pending migrations. A finite lock timeout (default 5000 ms, supported 1–60000)
and 120-second statement timeout bound work. The runner owns the transaction;
failed DDL rolls back schemas, ledger and all pending objects. A second identical
run verifies history and returns zero applied migrations. A valid new migration
is an additive upgrade. Migration SQL never references V3 schemas.

The registry retains full grant JSON plus queryable scope/decision metadata,
input file identity and nullable layer, immutable input locks and role-labelled lock membership binding independent grant revisions, run/attempt provenance, complete node
metadata, role-labelled parent edges, release metadata, separate verification
and revocation receipts, and activation history/current pointer. Foreign keys
bind these relations. The reserved lease row is keyed by node and references the
exact `(run_id,node_key,try_number)` attempt, with positive fence and ordered
issue/expiry timestamps. M1 validates the lease contract only; acquisition,
heartbeat and fenced commit concurrency belong to the M2 executor. Completed nodes, sealed release metadata, grants, source
files and receipts reject updates/deletes. Node completion requires physical,
semantic and lineage digests. Graph writes serialize, reject cycles and require
READ COMMITTED to avoid stale repeatable-read snapshots. Full release digests
are primary keys; the generated `v4_` plus 24-hex dataset label is independently
unique, so a suffix collision fails.

## Public unavailable state

Migration creates five named views with explicit field lists derived from the
[frozen relation bundle](relations.md): `postcode_lookup`,
`postcode_street_lookup`, `release_capability`, `release_status`, `notices`.
Physical SQL uses `text[]` for reason codes, sources, territories and copyright years; their canonical descriptor uses ordered JSON arrays. `streets_json` remains JSONB. Postcode eastings/northings and street rank are integers, UPRN/USRN/counts are bigint, country codes use character(2)/(3), latitude/longitude use numeric(9,6), frequency uses numeric(20,4), and share uses numeric(6,4). Before activation the first, second, third and fifth are typed empty views.
`release_status` has exactly one lab row: unavailable, generation zero, null
release/version/capability/verification references, unknown health/eligibility,
and public `lookup_unavailable` (the private policy cause remains `not_activated`). Its non-null effective policy digest hashes the canonical
claim:

```json
{"decision":"deny","environment":"lab","reason_codes":["not_activated"],"schema":"v4.initial-policy/1"}
```

The digest is `870391f664b329995ee3f9f4e18a7e5933028436aebc47c6780ea683e9f3e741`.
This is an explicit deny-all initial state, not permission to publish. Atomic
activation, real output tables, reader roles and revocation remain later
milestones. Public projections only acquire actual dataset/run labels after
sealing; M1's empty projections expose null labels on zero rows.

## Commands and receipts

```bash
pipeline v4 doctor --environment lab --root "$POSTCODES_V4_ROOT"
pipeline v4 migrate --environment lab --root "$POSTCODES_V4_ROOT" --checkout "$REVIEWED_GIT_REVISION"
pipeline v4 lock --environment lab --root "$POSTCODES_V4_ROOT" --spec request.json --out resolved-lock.json
pipeline v4 plan --environment lab --root "$POSTCODES_V4_ROOT" --lock resolved-lock.json --engine postgres
```

Each operational command emits exactly one JSON document on stdout, with common
`schema=v4.command/1`, `command`, `status`, `run_id`, `release_id`, `report_path`.
No release is produced in M1. `--help` emits conventional help. Argument errors
are structured without echoing supplied values. Failures contain stable `code`,
safe `detail` and `recovery`. Exit classes are 0 success/no-op, 2 contract/config,
3 rights/target refusal, 4 verification, 5 engine/storage, 6 concurrent conflict.
Future ingest/build/verify/coverage/diff/explain/publish/rollback/status commands
return `command_unsupported`, never success. No progress is currently emitted;
stdout remains machine-readable and stderr is reserved for progress.

Operational receipts are private files under `runs/<run_id>/command.json`,
created exclusively with mode 0600. They contain common identity/status fields
and an error code only: no DSN, source content, SQL, filenames or error details.
`report_path` is root-relative. Invalid/missing roots cannot produce a receipt.
Doctor uses a read-only database transaction and checks the selected writable
root, 64 MiB lab reserve, versions, target and migration state. The reserve is a
bounded M1 infrastructure check, not a national build capacity estimate.

Lock and plan use the M1a [policy/planning contracts](policy-planning.md).
Planning with an explicit DSN validates the same target and reads catalogue
metadata and explicit current grant pointers in one read-only repeatable-read
snapshot. Revision strings have no inferred ordering. Missing current pointers
require review; the immutable grant snapshot alone is not current permission.
Every current record is schema-validated and its canonical digest, stable ID,
revision, decision, exact permission-scope projection, purposes, territories,
effective dates, terms digest and reviewer must match queryable metadata. Duplicated JSON uses exact raw canonical bytes, preserving boolean
versus integer types and rejecting non-NFC text; Python equality is insufficient. A
contradiction fails with `grant_registry_integrity_mismatch` (exit 4) before
authorization or node catalogue reads. No rights registration/refresh command
exists in M1; fixture tests seed reviewed
records directly. Without a DSN the planner records unchecked catalogue/current
grant state and can produce an intent plan only. A predicted cache hit remains pending physical checks;
no command materialises nodes or reports physical verification in M1.

## Reproducible checks and determinism

```bash
V4_TEST_POSTGRES_BIN="$(pg_config --bindir)" .venv-v4/bin/python -m pytest tests/test_v4_registry.py tests/test_v4_cli.py tests/test_cli_v3_contract.py -q
.venv-v4/bin/python -m pytest tests pipeline/tests -q
python3 docs/spec/pipeline_v4/contracts/validate_vectors.py
```

Select PostgreSQL **18** tools explicitly; do not rely on another installed
major's `pg_config`. The opt-in registry tests create their own temporary cluster,
remove inherited libpq routes, disable TCP, enable PostGIS only inside new test
databases and stop only their owned cluster. No existing DSN is accepted by the
harness and no fixture downloads are required.

Before this change there were zero executable V4 registry schemas/public views.
After migration there are four V4 schemas, five public projections and a verified
ledger; the first run applies the packaged migrations and the second applies
zero. Tests exercise duplicate versions, altered digest/filename, missing
prerequisites, dirty/partial targets, full failed-DDL rollback, concurrent
serialization/timeout, graph cycles/isolation, metadata immutability, suffix
collision, help/JSON/redaction and V3 dispatch. Exact run counts and integration
commit evidence are recorded in the PR.

Migration ordering and identities are deterministic for identical SQL and C0
inputs. Operational UUIDs, timestamps and receipt paths remain outside semantic
and release identities. V3 SQL, defaults, command semantics and source snapshots
are unchanged.

## Executed M1b evidence

Final executable revision: `cfea175d275a2224a3e2a3fb9e016f9f7896d98b`, including
M1a dependency `b07b32d96f7b678242c0a21756d97dab8f3bc791`.
[PR #30](https://github.com/jamiethompson/postcod.es/pull/30) is stacked on
[M1a PR #29](https://github.com/jamiethompson/postcod.es/pull/29).

The fresh hash-locked wheel installation completed with binary psycopg 3.3.10,
Unicode 17.0.0, 11 checked dependency requirements and SQL/relation resources
present outside the checkout. Actual installed CLI calls, real disposable
PostgreSQL 18/PostGIS 3.6 and the complete root/identifier suites passed:
**146 tests and 327 subtests in 11.20 seconds**. Independent integration passed
the same counts in 10.31 seconds on equivalent executable tree
`7905a5e971cfbbe25d9e1e7c441990d75dbef80c`.

Thirteen real PostgreSQL current-grant corruption variants fail before the
authorization callback, including an old allowed JSON record behind revoked
metadata, boolean/integer substitutions and non-NFC duplicated scope text.
Valid current grants still predict 15 pending-check cache reuses across the
16-node graph; revoked current grants refuse. No plan writes attempts or leases.

C0 golden/rejection vectors, all 51 local links and all 16 preserved handover
source hashes pass. Whitespace checks pass. Original V3 workflow and source
snapshots remain unchanged.

A separate CPython 3.14 invocation without psycopg returned structured
`unicode_runtime_unsupported` exit 2 while V3 root help remained usable. A
no-site-packages subprocess verifies V4 help and dependency failure reach their
safe boundary before V3 workflow imports. No national build or activation ran.
