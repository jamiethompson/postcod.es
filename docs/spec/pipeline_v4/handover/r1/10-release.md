# 10 · Command contract and operating runbook

[Start](README.md) · [V3 commands that already exist](01-v3-baseline.md) · [Model](05-model.md) · [Evidence ledger](14-evidence.md)

**Everything under `pipeline v4` below is a proposed interface to implement.** Keep existing V3 flags and entry points functional. A checkout at the pinned commit cannot run these commands yet. Command names double as black-box integration tests.

## 1. Provision without touching V3

Use an isolated PostGIS database and a dedicated data root per environment. Have the administrator install the correct PostGIS extension and create the roles. In the lab, the owner may do so. Use local PostgreSQL services or environment-managed credentials. Never store a secret in a manifest, command history or log.

- A migration owner creates the four V4 schemas and owns static objects. Apply DDL via an independent ledger with unique version, filename, SHA-256, applied time and checkout. Reject duplicate versions, edits to applied files, unsupported schemas and partial prerequisites **before** execution. Use explicit transaction control and one migration lock. Test fresh install, reapply, upgrade and a deliberately failed migration.
- A builder writes scratch and candidate objects. A separate sealing operation validates and freezes release tables under a restricted owner. A verifier reads sealed data and appends signed evidence. A publisher can activate or restore authorised release IDs through a constrained procedure. A reader can select only explicitly published views and notices. Revoke default public schema grants where applicable within V4. No service role owns mutable build tables.
- Use a fixed trusted `search_path`, fully qualified relations, bound values and strictly derived, quoted SQL identifiers. Verify that the caller and actual cluster match the intended environment. Reject missing DSNs, ambiguous targets and development test commands on live databases. Avoid server-side shell commands for imports.
- V4 defaults to durable commits for manifests, verified data and activation. Log scratch objects as rebuildable. Keep a disk reserve, backup current data, record source availability and rehearse restoring into another cluster.

## 2. CLI surface

`pipeline --dsn "service=postcodes_v4_lab" v4 …` is the shape. Keep global flags before the namespace. Support `PIPELINE_DSN` as an alternative, with no auto-selection of the V3 default database. Emit one JSON document to stdout, progress to stderr and a redacted structured log under the run ID. Document the package lock and command help for every shipped option.

| Command after `v4` | Result and safety |
|---|---|
| `doctor` | Check service identity, profile, versions, writable paths, dependencies, reserve and schema state. A missing V4 schema is reported as initialisable only on a designated clean target. |
| `migrate` | Transactional V4 migrations only, with receipt and applied count |
| `lock --spec FILE --out FILE` | Resolve authorised local sources into a new [input lock](05-model.md), after acquisition. Never overwrite a frozen lock. |
| `plan --lock FILE --engine postgres` | Validate permissions and manifest. Print ordered nodes, predicted reuse, invalidation reasons, byte estimates and pending physical checks. No materialisation. |
| `ingest --lock FILE` | Validate original bytes and acquire typed source artefacts per configured engine. Accept `--engine postgres` or `--engine duckdb` where supported. |
| `build --lock FILE --engine postgres` | Require valid staged inputs. Produce an unpublished candidate. `--resume RUN_ID` reuses only validated checkpoints for the same plan. `--rebuild` recomputes in a new attempt without destroying prior data. Mutually exclusive. |
| `verify --release ID` | Check sealed outputs and lineage, emit report and eligibility by environment. Reject a changed file or table. |
| `coverage --release ID` | Output active populations, unresolved reasons, confidence, manual, rejection and accuracy metrics with unknowns explicit |
| `diff --from ID --to ID` | Compare two accessible candidates by semantic keys. Import V3 receipts and snapshots through a private control adapter. |
| `explain --release ID --postcode CODE` | Privileged trace of winners, alternatives, declined paths, source keys, grant IDs and hashes. Audit access and redact restricted details. |
| `publish --release ID --expect-current ID_OR_NONE --actor NAME --environment lab` | Authorised compare-and-switch. Refuse partial, stale or failed candidates. Actor also bound to authenticated identity. |
| `rollback --to ID --expect-current ID --actor NAME --environment lab` | Same gate against a retained verified release and a new history event |
| `status` | Environment, active full ID, previous ID, supported territories, output hashes, freshness and last successful verification |

Use common JSON fields `schema`, `command`, `status`, `run_id`, `release_id` and `report_path` with nulls when inapplicable. `status` adds `active_release_id`. Exit 0 for success or verified no-op, 2 for contract/config errors, 3 for rights or target refusal, 4 for failed verification, 5 for engine or storage failure and 6 for concurrent-state conflict. Failures include a stable error code, safe detail and recovery step. Never include a password.

## 3. First sandbox rehearsal

Run the [fixture generator](12-fixtures.md) first. The generated lock's parent is its input root. Supply a real **lab-only** service definition or use the approved local connection. This script is an acceptance test **after** implementation. It expects a fresh lab with no active release. The fixture profile must never activate outside that lab.

```bash
set -euo pipefail
umask 077
export PIPELINE_DSN="service=postcodes_v4_lab"
export POSTCODES_V4_ENV=lab
POSTCODES_V4_ROOT="$(mktemp -d)"
export POSTCODES_V4_ROOT
V4=(pipeline v4)
LOCK=golden-1/lock.json
test -r "$LOCK"
"${V4[@]}" doctor
"${V4[@]}" migrate
"${V4[@]}" migrate
"${V4[@]}" plan --lock "$LOCK" --engine postgres
"${V4[@]}" ingest --lock "$LOCK" --engine postgres
"${V4[@]}" build --lock "$LOCK" --engine postgres > "$POSTCODES_V4_ROOT/build.json"
A=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["release_id"])' \
    "$POSTCODES_V4_ROOT/build.json")
[[ "$A" =~ ^[0-9a-f]{64}$ ]]
"${V4[@]}" verify --release "$A"
"${V4[@]}" coverage --release "$A"
"${V4[@]}" explain --release "$A" --postcode 'LN1 1AA'
"${V4[@]}" publish --release "$A" --expect-current NONE --actor "$USER" --environment lab
"${V4[@]}" status
```

Record A. Keep the same shell. The commands assume a sandbox operator with explicit rights to exercise the roles. Where roles use separate credentials, switch to the appropriate local service for each command. Regenerate B with a name for the existing USRN 106 by adding an Open Names row and its LIDS 10 relationship. Preserve the synthetic identity of the other sources. The following uses a copy of the generator from [12](12-fixtures.md) saved as `make_golden.py`.

```bash
python3 - <<'PY'
from pathlib import Path
s = Path("make_golden.py").read_text()
assert s.count('104:"A390"') == 1 and s.count('[*names,106]') == 1
s = s.replace('104:"A390"', '104:"A390", 106:"Orchard Way"')
s = s.replace('[*names,106]', 'list(dict.fromkeys([*names,106]))')
with open("make_golden_b.py", "x") as f:
    f.write(s)
PY
python3 make_golden_b.py golden-2
LOCK=golden-2/lock.json
"${V4[@]}" plan --lock "$LOCK" --engine postgres
"${V4[@]}" ingest --lock "$LOCK" --engine postgres
"${V4[@]}" build --lock "$LOCK" --engine postgres > "$POSTCODES_V4_ROOT/build-b.json"
B=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["release_id"])' \
    "$POSTCODES_V4_ROOT/build-b.json")
[[ "$B" =~ ^[0-9a-f]{64}$ ]]
test "$A" != "$B"
"${V4[@]}" verify --release "$B"
"${V4[@]}" diff --from "$A" --to "$B"
"${V4[@]}" explain --release "$B" --postcode 'LN1 1AH'
```

Expect only AH to gain a visible street, with nine street rows in B. Dataset labels change across the release. The U result must remain a cache hit because only LIDS 10 changed alongside the name file. Record input roles independently inside a source. Once the diff and evidence agree, exercise both switches.

```bash
"${V4[@]}" publish --release "$B" --expect-current "$A" --actor "$USER" --environment lab
"${V4[@]}" status
"${V4[@]}" rollback --to "$A" --expect-current "$B" --actor "$USER" --environment lab
"${V4[@]}" status
```

Check both views and their common version after each switch. Compare the actual restored hashes and query results with A. Do a second drill with a different role and a stale expected ID. It must fail without switching anything.

## 4. Physical publication

Build logged `v4_release.p_<24hex>` and `v4_release.s_<24hex>` tables alongside active ones. Use one contract version per pair. Enforce postcode uniqueness on the first table, `(postcode_norm, rank)` and `(postcode_norm, candidate_id)` uniqueness on the second, non-null keys and foreign keys. Index display postcode where consumed. Add only measured secondary indexes. Run `ANALYZE` and capture actual plans for both dense and empty lookups. Seal tables against post-verification writes. Apply the [same-identity replay rule](02-architecture.md) before any final table creation. A shortened ID collision or any change to a sealed object must fail.

```mermaid
flowchart TD
    B["Build candidate tables"] --> C["Seal and verify"]
    C --> G{"Eligible for target?"}
    G -->|No| H["Hold candidate"]
    G -->|Yes| T["Lock and recheck active ID"]
    T --> K{"Checks still pass?"}
    K -->|No| X["Abort and retain active release"]
    K -->|Yes| S["Replace views and pointer"]
    S --> M["Commit and check lookups"]
    M -->|Failure| R["Reactivate verified predecessor"]
    M -->|Success| F["Record healthy release"]
```

In one bounded transaction acquire an environment advisory lock and row lock on the active pointer. Re-read the expected ID, actor, grants, verification seal, scope, contract and retained predecessor. Use finite lock and statement timeouts. Replace both `api_v4` views with **explicit column lists**, preserve the view types and order, update the pointer and notices and append the activation event. Commit only if all operations succeed. Force an exception between view changes in a test. A successful activation leaves no window for one view to refer to an uncommitted version.

[PostgreSQL view replacement](https://www.postgresql.org/docs/current/sql-createview.html) constrains the existing column contract. Use a new namespace for a breaking version. Do not use `DROP … CASCADE` in this workflow. Keep the original `api` views until a separately authorised compatibility cutover. For two dependent reads use a single statement, a read-only repeatable-read transaction, or an explicit version pin. Separate read-committed queries may straddle a successful release.

## 5. Routine refresh and recovery

1. Discover new releases on the source cadence. Review terms and schemas, freeze the new lock, plan the delta, check space and run explicit ingest. Never update a release in place.
2. Build and verify. Review area changes, lost answers, sample precision, cost, rights and attribution with the named owner. Prepare the previous eligible release before activation.
3. After the switch check the active pointer, both versions, positive, empty and terminated results, unknown inputs, BT behaviour, latency, reader grants and notices. Invalidate caches by version. Record time to restore.
4. On a failed check stop serving the bad candidate. Restore the last still-authorised release atomically. When none is eligible, disable affected capabilities, return an honest unavailable state and preserve the incident. A withdrawal can invalidate the predecessor too.
5. On interrupted building, reacquire abandoned locks safely, discard only proven uncommitted scratch and resume validated nodes. Never resume against a changed lock. A corrupted object requires recomputation and downstream validation.
6. Keep the active release, at least one permitted rollback release, evidence and restorable sources under the agreed retention terms. Garbage-collect only unreachable, unleased objects after a dry-run inventory and retention review. Check backups, operator grants and restore time regularly. Emergency rights restrictions take precedence.

A green lab drill confers no production authority. Deliver the [evidence ledger](14-evidence.md) with the unpublished national candidate.
