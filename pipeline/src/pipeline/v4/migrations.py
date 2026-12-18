"""Checksummed, transactionally serialized migrations independent of V3."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from importlib.resources import files
from pathlib import Path
import re

from .registry import connection, fail, inspect, Target

LOCK_KEY = 6925814439012041


@dataclass(frozen=True)
class Migration:
    version: int
    filename: str
    sha256: str
    sql: str


def has_transaction_control(sql: str) -> bool:
    """Inspect statement heads, ignoring SQL strings, comments and function bodies.

    This is a review guard for trusted packaged SQL, not an untrusted SQL sandbox.
    Unterminated quoted/comment blocks are rejected by PostgreSQL transactionally.
    """
    tokens = re.findall(r"--[^\n]*|/\*[\s\S]*?\*/|\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$|'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|;|[A-Za-z_]+|.", sql)
    dollar = None
    head = []
    statements = []
    for token in tokens:
        if dollar:
            if token == dollar:
                dollar = None
            continue
        if token.startswith('$'):
            dollar = token
        elif token == ';':
            statements.append(head)
            head = []
        elif token.startswith(('--', '/*', "'", '"')):
            continue
        elif re.fullmatch('[A-Za-z_]+', token) and len(head) < 2:
            head.append(token.upper())
    statements.append(head)
    return any(h and (h[0] in {'BEGIN','COMMIT','ROLLBACK','END','ABORT'}
                      or h[:2] in (['START','TRANSACTION'],['PREPARE','TRANSACTION'])) for h in statements)


def discover(directory: Path | None = None) -> list[Migration]:
    directory = directory if directory is not None else files('pipeline.v4').joinpath('sql/migrations')
    result = []
    for path in sorted(directory.iterdir(), key=lambda p: p.name):
        if not path.name.endswith('.sql'):
            continue
        match = re.fullmatch(r'([0-9]{4})_([a-z][a-z0-9_]*)\.sql', path.name)
        if not match or path.is_symlink():
            fail('migration_filename_invalid', 'Migration filenames must have a unique four-digit version and safe name.', 'Restore the reviewed packaged migration bundle.', 2)
        data = path.read_bytes()
        try:
            sql = data.decode('utf-8')
        except UnicodeError:
            fail('migration_encoding_invalid', 'A migration is not UTF8.', 'Restore the reviewed migration bundle.', 2)
        # Transaction control is owned exclusively by this runner. SQL comes
        # from the reviewed package, never a command-line or manifest path.
        if has_transaction_control(sql):
            fail('migration_transaction_control', 'Migration SQL contains top-level transaction control.', 'Remove transaction statements; the runner owns the transaction.', 2)
        result.append(Migration(int(match[1]), path.name, hashlib.sha256(data).hexdigest(), sql))
    if not result or len({m.version for m in result}) != len(result):
        fail('migration_versions_invalid', 'Migration versions must be nonempty and unique.', 'Restore the reviewed migration bundle before any database mutation.', 2)
    return result


def verify_ledger(conn, migrations: list[Migration]) -> set[int]:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_catalog.to_regclass('v4_meta.schema_migration')")
        if cur.fetchone()[0] is None:
            return set()
        cur.execute('SELECT version, filename, sha256, checkout FROM v4_meta.schema_migration ORDER BY version')
        rows = cur.fetchall()
    known = {m.version: m for m in migrations}
    for version, filename, checksum, checkout in rows:
        expected = known.get(version)
        if not expected or (expected.filename, expected.sha256) != (filename, checksum) or not re.fullmatch(r'[0-9a-f]{40}', checkout):
            fail('migration_ledger_mismatch', 'An applied migration differs from the reviewed bundle or checkout contract.', 'Restore the exact applied file and investigate the ledger; never rewrite history.', 2)
    if not rows:
        fail('migration_ledger_empty', 'Existing schemas have an empty unsupported migration ledger.', 'Investigate the partial installation before retrying.', 2)
    applied = {r[0] for r in rows}
    if applied != {m.version for m in migrations[:len(applied)]}:
        fail('migration_ledger_order', 'The applied migration set is not an ordered prefix.', 'Investigate the incomplete or unsupported migration history.', 2)
    return applied


def migrate(dsn: str, selected: Target, *, checkout: str, directory: Path | None = None, lock_timeout_ms: int = 5000) -> dict:
    migrations = discover(directory)
    if not re.fullmatch(r'[0-9a-f]{40}', checkout):
        fail('checkout_invalid', 'A full 40-character reviewed Git checkout revision is required.', 'Pass the exact source checkout used to build this package.', 2)
    if type(lock_timeout_ms) is not int or not 1 <= lock_timeout_ms <= 60000:
        fail('timeout_invalid', 'Migration lock timeout must be 1..60000 milliseconds.', 'Choose a finite supported timeout.', 2)
    with connection(dsn) as conn:
        with conn.transaction():
            conn.execute("SELECT pg_catalog.set_config('lock_timeout', %s, true)", (f'{lock_timeout_ms}ms',))
            conn.execute("SELECT pg_catalog.set_config('statement_timeout', '120s', true)")
            conn.execute('SELECT pg_catalog.pg_advisory_xact_lock(%s)', (LOCK_KEY,))
            state = inspect(conn, selected)
            applied = verify_ledger(conn, migrations)
            # All filesystem, target, prerequisite and ledger checks precede DDL.
            if not applied:
                for schema in ('v4_meta', 'v4_work', 'v4_release', 'api_v4'):
                    conn.execute(f'CREATE SCHEMA IF NOT EXISTS {schema}')
                    conn.execute(f'REVOKE ALL ON SCHEMA {schema} FROM PUBLIC')
                conn.execute('''CREATE TABLE v4_meta.schema_migration (
                    version integer PRIMARY KEY CHECK(version > 0), filename text UNIQUE NOT NULL,
                    sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
                    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                    checkout text NOT NULL CHECK(checkout ~ '^[0-9a-f]{40}$'))''')
            count = 0
            for migration in migrations:
                if migration.version in applied:
                    continue
                conn.execute(migration.sql)
                conn.execute('INSERT INTO v4_meta.schema_migration(version,filename,sha256,checkout) VALUES (%s,%s,%s,%s)',
                             (migration.version, migration.filename, migration.sha256, checkout))
                count += 1
            return {**state, 'schema_state': 'installed', 'migrations_applied': count,
                    'migrations_verified': len(migrations), 'checkout': checkout,
                    'migration_bundle': [{'version': m.version, 'filename': m.filename, 'sha256': m.sha256} for m in migrations]}


def doctor(dsn: str, selected: Target) -> dict:
    migrations = discover()
    with connection(dsn) as conn:
        conn.execute('SET TRANSACTION READ ONLY')
        state = inspect(conn, selected)
        applied = verify_ledger(conn, migrations)
        return {**state, 'migrations_verified': len(applied), 'migrations_pending': len(migrations) - len(applied),
                'disk_reserve_bytes': 64 * 1024 * 1024}
