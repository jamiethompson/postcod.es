"""Explicit, operator-designated V4 lab database targets (never V3 defaults)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
from contextlib import contextmanager
from dataclasses import dataclass

from .errors import V4Error

SCHEMAS = ('v4_meta', 'v4_work', 'v4_release', 'api_v4')
TARGET_FIELDS = {'schema', 'environment', 'database', 'user', 'system_identifier', 'host', 'port', 'allow_initialise'}


def fail(code, detail, recovery, exit_code=3):
    raise V4Error(code, detail, recovery, exit_code=exit_code)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            fail('target_invalid', 'Target designation has duplicate keys.', 'Replace the target designation with a reviewed JSON object.')
        result[key] = value
    return result


@dataclass(frozen=True)
class Target:
    environment: str
    root: Path
    designation: dict


def target(environment: str | None, root: Path | None) -> Target:
    if environment != 'lab':
        fail('target_environment_unsupported', 'M1 supports an explicitly selected lab environment only.', 'Select the dedicated lab environment; later environments are not implemented.')
    if root is None or not root.is_absolute() or root.is_symlink() or not root.is_dir() or root.resolve() != root or root.stat().st_mode & 0o022 or root.stat().st_uid != os.getuid():
        fail('target_root_unsafe', 'An existing absolute data root without symlink components is required.', 'Create a dedicated lab data root and select it explicitly.')
    path = root / 'v4-target.json'
    try:
        metadata=path.stat()
        if path.is_symlink() or not path.is_file() or metadata.st_mode & 0o022 or metadata.st_uid != os.getuid():
            fail('target_invalid', 'Target designation must be a regular, privately writable file.', 'Remove symlinks and group/world write permissions.')
        designation = json.loads(path.read_text(encoding='utf-8'), object_pairs_hook=unique_object)
    except (OSError, ValueError, UnicodeError):
        fail('target_missing', 'A readable target designation is required.', 'Have the lab operator provision v4-target.json under the selected root.')
    if (not isinstance(designation, dict) or set(designation) != TARGET_FIELDS or designation['schema'] != 'v4.target/1'
            or designation['environment'] != environment or type(designation['allow_initialise']) is not bool
            or type(designation['port']) is not int or not 1 <= designation['port'] <= 65535
            or any(not isinstance(designation[k], str) or not designation[k] for k in ('database', 'user', 'system_identifier', 'host'))
            or not re.fullmatch(r'[0-9]+', designation['system_identifier'])):
        fail('target_invalid', 'Target designation does not match the closed v4.target/1 contract.', 'Review all target identity fields and the strict initialisation flag.')
    if not os.access(root, os.W_OK) or shutil.disk_usage(root).free < 64 * 1024 * 1024:
        fail('storage_unavailable', 'The selected root is unwritable or has less than the M1 64 MiB reserve.', 'Restore permissions and the lab disk reserve.', 5)
    return Target(environment, root, designation)


@contextmanager
def connection(dsn: str | None):
    if not dsn or not dsn.strip():
        fail('target_dsn_missing', 'V4 requires an explicit DSN or PIPELINE_DSN.', 'Select a dedicated lab DSN; V3 defaults are never selected.')
    try:
        import psycopg
        from psycopg.conninfo import conninfo_to_dict
    except ImportError:
        fail('dependency_missing', 'The locked psycopg dependency is unavailable.', 'Install the V4 dependency lock in an isolated environment.', 2)
    try:
        config = conninfo_to_dict(dsn)
    except psycopg.Error:
        fail('target_dsn_invalid', 'The DSN is invalid.', 'Check the dedicated lab DSN without logging credentials.', 2)
    # libpq lists/failover, inherited routes and arbitrary session options obscure
    # the intended target. Services are supported only through their resolved
    # identity, checked below against the actual connection and cluster.
    if any(',' in config.get(k, '') for k in ('host', 'hostaddr', 'port')) or config.get('options'):
        fail('target_ambiguous', 'Multi-target DSNs and session options are refused.', 'Use one dedicated service or explicit host, port, database and user.')
    forbidden = ('PGHOSTADDR', 'PGOPTIONS', 'PGTARGETSESSIONATTRS')
    if any(os.environ.get(k) for k in forbidden):
        fail('target_ambiguous', 'Inherited libpq routing or session overrides are refused.', 'Remove routing and session overrides before retrying.')
    if 'service' not in config and any(not config.get(k) for k in ('host', 'port', 'dbname', 'user')):
        fail('target_ambiguous', 'The DSN must identify one complete connection or named service.', 'Supply host, port, dbname and user explicitly, or one reviewed service.')
    try:
        with psycopg.connect(dsn, connect_timeout=5, options='-c search_path=pg_catalog -c timezone=UTC') as conn:
            yield conn
    except V4Error:
        raise
    except psycopg.errors.LockNotAvailable:
        fail('migration_lock_timeout', 'The V4 migration lock was not acquired within the timeout.', 'Wait for the other migration attempt and retry.', 6)
    except psycopg.Error:
        # Never echo a libpq/server exception: it can contain credentials, source
        # records, SQL text, hostnames or other restricted data.
        fail('engine_failure', 'The database operation failed; no uncommitted migration state was retained.', 'Check private database diagnostics and prerequisites, then retry.', 5)


def inspect(conn, selected: Target) -> dict:
    with conn.cursor() as cur:
        cur.execute('SELECT current_database(), current_user, system_identifier::text FROM pg_catalog.pg_control_system()')
        database, user, cluster = cur.fetchone()
        actual_host, actual_port = conn.info.host, conn.info.port
        expected = selected.designation
        if (database, user, cluster, actual_host, actual_port) != tuple(expected[k] for k in ('database', 'user', 'system_identifier', 'host', 'port')):
            fail('target_identity_mismatch', 'The connected cluster, database, role or endpoint differs from the designated lab.', 'Review the designation and connection settings with the lab operator.')
        cur.execute("SELECT current_setting('server_version_num')::int, current_setting('server_encoding')")
        version, encoding = cur.fetchone()
        cur.execute("SELECT extversion FROM pg_catalog.pg_extension WHERE extname='postgis'")
        row = cur.fetchone()
        postgis = row[0] if row else None
        if version // 10000 != 18 or not postgis or not postgis.startswith('3.6.') or encoding != 'UTF8':
            fail('prerequisite_unsupported', 'M1 requires PostgreSQL 18, PostGIS 3.6 and UTF8.', 'Provision the tested lab versions and install PostGIS before V4 migrations.', 2)
        cur.execute('SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname = ANY(%s) ORDER BY nspname', (list(SCHEMAS),))
        schemas = [r[0] for r in cur.fetchall()]
        if schemas and set(schemas) != set(SCHEMAS):
            fail('schema_partial', 'Only some V4 schemas exist.', 'Investigate the partial installation without changing or dropping existing objects.', 2)
        cur.execute("SELECT pg_catalog.to_regclass('v4_meta.schema_migration')")
        ledger = cur.fetchone()[0]
        if schemas and ledger is None:
            fail('schema_unsupported', 'Existing V4 schemas have no supported migration ledger.', 'Inspect the target; do not initialise over unknown schemas.', 2)
        if not schemas:
            if not expected['allow_initialise']:
                fail('target_initialisation_refused', 'This target is not designated for initialisation.', 'Have the operator explicitly approve a clean lab target.')
            cur.execute("SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname NOT IN ('pg_catalog','information_schema','public') AND nspname NOT LIKE 'pg_toast%' AND nspname NOT LIKE 'pg_temp_%'")
            if cur.fetchall():
                fail('target_not_clean', 'The designated initialisation target contains other application schemas.', 'Select a dedicated clean lab database.')
            cur.execute("""SELECT c.oid FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f') AND NOT EXISTS
                    (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid='pg_catalog.pg_class'::regclass
                     AND d.objid=c.oid AND d.deptype='e')
                UNION ALL
                SELECT p.oid FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
                WHERE n.nspname='public' AND NOT EXISTS
                    (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid='pg_catalog.pg_proc'::regclass
                     AND d.objid=p.oid AND d.deptype='e')""")
            if cur.fetchall():
                fail('target_not_clean', 'The designated target contains public application objects.', 'Select a dedicated clean lab database.')
        return {'postgres_version_num': version, 'postgis_version': postgis, 'encoding': encoding,
                'schema_state': 'installed' if schemas else 'initialisable', 'environment': selected.environment}


def grant_scope(record: dict) -> dict:
    """Exact queryable permission scope duplicated from the full grant claim."""
    return {key:record[key] for key in ('fixture_only','products','source_releases','roles','fields','territories','environments')}


def locked_grant_versions(conn, identifiers):
    """Lock live pointers and their exact immutable records in grant ID order.

    The primary key and digest identify the grant. PostgreSQL row version
    metadata only detects replacement within this invocation, including an
    administrative edit that left the declared digest untouched. A change
    requires reading and checking the complete record again.
    """
    identifiers = sorted(set(identifiers))
    query = """SELECT p.grant_id, p.revision, p.grant_digest,
                      r.tableoid, r.xmin::text, r.ctid::text
               FROM v4_meta.grant_current p JOIN v4_meta.grant_record r
                 USING (grant_id, revision, grant_digest)
               WHERE p.grant_id = ANY(%s)
               ORDER BY p.grant_id COLLATE "C" FOR SHARE OF p, r"""
    # A replacement committed while waiting for the pointer lock can leave
    # the new pointer without a matching record in this statement's snapshot.
    # Only a short result needs a fresh READ COMMITTED snapshot. Never use
    # partial rows or retry indefinitely if a permission really is missing.
    for _ in range(2):
        rows = conn.execute(query, (identifiers,)).fetchall()
        if len(rows) == len(identifiers):
            return rows
    fail('grant_review_required', 'A referenced grant has no current registry revision.',
         'Register an authoritative reviewed grant revision before admission.', 3)


def locked_current_grants(conn, identifiers) -> dict:
    """Hold referenced current pointers stable through the caller's transaction."""
    identifiers = set(identifiers)
    rows = conn.execute('SELECT grant_id FROM v4_meta.grant_current WHERE grant_id=ANY(%s) ORDER BY grant_id COLLATE "C" FOR SHARE',
                        (sorted(identifiers),)).fetchall()
    # A missing pointer can be registered before the next READ COMMITTED read.
    # Only pointers returned above are protected for this transaction.
    if {row[0] for row in rows} != identifiers:
        fail('grant_review_required', 'A referenced grant has no current registry revision.',
             'Register an authoritative reviewed grant revision before admission.', 3)
    return current_grants(conn)


def current_grants(conn) -> dict:
    from . import canonical as c
    from .policy import validate_grant
    rows=conn.execute('''SELECT r.grant_id,r.revision,r.grant_digest,r.record,r.decision,r.scope,r.purposes,
                        r.territories,r.effective_from,r.effective_to,r.terms_digest,r.reviewer
                        FROM v4_meta.grant_current p JOIN v4_meta.grant_record r
                        ON (r.grant_id,r.revision,r.grant_digest)=(p.grant_id,p.revision,p.grant_digest)
                        ORDER BY r.grant_id COLLATE "C"''').fetchall()
    grants={}
    for identifier,revision,digest,record,decision,scope,purposes,territories,start,end,terms,reviewer in rows:
        try:
            validate_grant(record)
            expected=(record['id'],record['revision'],c.canonical_digest(record),record['decision'],grant_scope(record),
                      record['purposes'],record['territories'],c.instant(record['valid_from']),
                      None if record['valid_until'] is None else c.instant(record['valid_until']),record['terms_sha256'],record['reviewer'])
            actual=(identifier,revision,digest,decision,scope,purposes,territories,start,end,terms,reviewer)
            # Python equality conflates True with 1; raw canonical JSON bytes
            # preserve scalar types and reject non-NFC duplicated metadata.
            exact=lambda value,wanted: json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode('utf-8') == c.canonical_bytes(wanted)
            valid=(actual[:4]==expected[:4] and actual[7:]==expected[7:]
                   and exact({'scope':scope,'purposes':purposes,'territories':territories},
                             {'scope':expected[4],'purposes':expected[5],'territories':expected[6]})
                   and exact(record,record))
        except (V4Error,KeyError,TypeError,ValueError):
            valid=False
        if not valid:
            fail('grant_registry_integrity_mismatch','A current grant record conflicts with its reviewed identity or queryable metadata.',
                 'Investigate the current grant pointer and immutable grant evidence before planning.',4)
        grants[identifier]=record
    return grants


def planning_records(dsn: str, selected: Target, *, authorize=None) -> tuple[dict,dict]:
    """One read-only snapshot; catalogue predictions never certify physical data."""
    from .migrations import discover, verify_ledger
    with connection(dsn) as conn:
        conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        state=inspect(conn,selected)
        verify_ledger(conn,discover())
        if state['schema_state']=='initialisable':
            if authorize is not None:
                authorize({})
            return {},{}
        grants=current_grants(conn)
        if authorize is not None:
            authorize(grants)
        rows=conn.execute('''SELECT node_key,manifest,semantic_hash,lineage_hash,physical_hash,storage_uri,durability
                            FROM v4_meta.node WHERE state='complete' ORDER BY node_key COLLATE "C"''').fetchall()
        records={key:{'state':'committed','envelope':manifest,
                     'semantic_sha256':semantic,'lineage_sha256':lineage,'physical_sha256':physical,
                     'storage_uri':uri,'durability':durability,'physical_state':'unchecked'}
                for key,manifest,semantic,lineage,physical,uri,durability in rows}
        return records,grants


def cache_records(dsn: str, selected: Target) -> dict:
    return planning_records(dsn,selected)[0]
