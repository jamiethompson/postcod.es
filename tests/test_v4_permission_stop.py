"""Permission or roster failures stop queued work. Local failures do not."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
import uuid
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import canonical, policy, service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class PermissionStopTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.resources = ExitStack()
        cls.addClassCleanup(cls.resources.close)
        cls.lab = cls.resources.enter_context(harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])))

    def fixture(self):
        temp = tempfile.TemporaryDirectory(prefix='permission-stop-')
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        dsn, target = database(self.lab, root)
        store = PostgresStore(dsn, target)
        with store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        generate_fixture(root)
        request = root / 'request.json'
        request.write_text(json.dumps(refresh_request(root, engine_fingerprint=fingerprint)))
        lock = service.resolve_lock(request, environment='lab', root=root)
        path = root / 'lock.json'
        service.write_lock(lock, path)
        with store.connect() as conn:
            register_grants(conn, lock)
        return dsn, target, store, path, lock

    def fail_at_first_probe(self, dsn, target, path, workers, on_first):
        """Count actual input starts, independently of thread scheduling."""
        starts = []
        guard = threading.Lock()
        reuse = PostgresStore.reuse_if_verified

        def probe(instance, run_id, node, value):
            if node['stage'] == 'I':
                with guard:
                    starts.append(node['role'])
                    if len(starts) == 1:
                        on_first()
            return reuse(instance, run_id, node, value)

        run_id = str(uuid.uuid4())
        with patch.object(PostgresStore, 'reuse_if_verified', probe), self.assertRaises(V4Error) as caught:
            run_lock(dsn, target, path, checkout='a' * 40, workers=workers, through='I', run_id=run_id)
        return run_id, starts, caught.exception

    def test_permission_refusal_stops_queued_probes_and_resume_is_safe(self):
        for workers in (1, 2):
            with self.subTest(workers=workers):
                dsn, target, store, path, lock = self.fixture()
                refusal = V4Error('grant_revoked', 'Invented revoked permission.', 'Restore permission.', 3)
                def revoke():
                    raise refusal
                run_id, starts, error = self.fail_at_first_probe(dsn, target, path, workers, revoke)
                self.assertIs(error, refusal)
                self.assertGreater(len(starts), 0)
                self.assertLessEqual(len(starts), workers, starts)
                with store.connect() as conn:
                    running = conn.execute(
                        "SELECT count(*) FROM v4_meta.attempt WHERE run_id=%s AND state='running'",
                        (run_id,),
                    ).fetchone()[0]
                    self.assertEqual(running, 0)
                # The injected refusal is gone. Resume must check the unchanged
                # fixture permissions and complete the original roster.
                resumed = run_lock(dsn, target, path, checkout='a' * 40, workers=workers, through='I', resume=run_id)
                self.assertCountEqual([n['role'] for n in resumed['nodes'] if n['stage'] == 'I'],
                                      ['I:' + item['role'] for item in lock['inputs']])

    def test_shared_directory_change_stops_probes_and_restoration_allows_resume(self):
        for workers in (1, 2):
            for code in ('unexpected_part', 'required_part_missing'):
                with self.subTest(workers=workers, code=code):
                    dsn, target, store, path, lock = self.fixture()
                    extra = path.parent / lock['input_directory'] / 'undeclared.csv'
                    member = path.parent / lock['inputs'][0]['acquisition']['path']
                    parked = path.parent / 'outside-inputs.csv'

                    def change_directory():
                        if code == 'unexpected_part':
                            extra.touch()
                        else:
                            member.rename(parked)

                    run_id, starts, error = self.fail_at_first_probe(dsn, target, path, workers, change_directory)
                    self.assertEqual((error.code, error.exit_code), (code, 2))
                    self.assertGreater(len(starts), 0)
                    self.assertLessEqual(len(starts), workers, starts)
                    with store.connect() as conn:
                        self.assertFalse(conn.execute(
                            "SELECT EXISTS(SELECT 1 FROM v4_meta.attempt WHERE run_id=%s AND state='running')",
                            (run_id,)
                        ).fetchone()[0])
                    if code == 'unexpected_part':
                        extra.unlink()
                    else:
                        parked.rename(member)
                    resumed = run_lock(dsn, target, path, checkout='a' * 40, workers=workers, through='I', resume=run_id)
                    self.assertCountEqual([n['role'] for n in resumed['nodes'] if n['stage'] == 'I'],
                                          ['I:' + item['role'] for item in lock['inputs']])

    def test_file_local_failure_does_not_drop_unrelated_inputs(self):
        for code in ('input_digest_mismatch', 'required_part_missing'):
            with self.subTest(code=code):
                dsn, target, store, path, lock = self.fixture()
                refusal = V4Error(code, 'Invented local file damage.', 'Restore file.')
                def damage_member():
                    raise refusal
                run_id, starts, error = self.fail_at_first_probe(dsn, target, path, 2, damage_member)
                self.assertIs(error, refusal)
                self.assertCountEqual(starts, ['I:' + item['role'] for item in lock['inputs']])
                with store.connect() as conn:
                    recorded = conn.execute('SELECT node_role FROM v4_meta.run_node WHERE run_id=%s', (run_id,)).fetchall()
                self.assertCountEqual([row[0] for row in recorded if row[0].startswith('I:')], starts[1:])

    def test_permission_deadline_at_last_reuse_rolls_back_only_that_record(self):
        dsn, target, store, path, lock = self.fixture()
        cold = run_lock(dsn, target, path, checkout='a' * 40, through='I')
        copies = {n['role']: n['materialization_id'] for n in cold['nodes'] if n['stage'] == 'I'}
        record = PostgresStore.record_run_node

        for field, code in [('review_due', 'grant_review_required'), ('valid_until', 'grant_expired')]:
            with self.subTest(deadline=field):
                run_id = str(uuid.uuid4())
                now = policy.operation_time()
                recorded = []

                def advance_after_insert(instance, conn, run_id, result):
                    nonlocal now
                    record(instance, conn, run_id, result)
                    if result['decision'] == 'verified_reuse':
                        recorded.append(result['role'])
                        if len(recorded) == len(copies):
                            now = canonical.instant(lock['grants'][0][field])

                with patch.object(PostgresStore, 'record_run_node', advance_after_insert), \
                     patch.object(policy, 'operation_time', side_effect=lambda: now):
                    with self.assertRaises(V4Error) as caught:
                        run_lock(dsn, target, path, checkout='a' * 40, through='I', run_id=run_id)
                self.assertEqual(caught.exception.code, code)
                self.assertCountEqual(recorded, copies)
                with store.connect() as conn:
                    self.assertEqual(conn.execute(
                        'SELECT state,error_code FROM v4_meta.run WHERE run_id=%s', (run_id,)
                    ).fetchone(), ('failed', code))
                    saved = conn.execute(
                        "SELECT node_role,materialization_id::text FROM v4_meta.run_node "
                        "WHERE run_id=%s AND decision='verified_reuse'", (run_id,)
                    ).fetchall()
                    self.assertEqual(dict(saved), {role: copies[role] for role in recorded[:-1]})
                    self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident').fetchone()[0], 0)

        resumed = run_lock(dsn, target, path, checkout='a' * 40, through='I', resume=run_id, workers=2)
        self.assertEqual({n['role']: n['materialization_id'] for n in resumed['nodes']
                          if n['decision'] == 'verified_reuse'}, copies)

    def test_permission_deadline_at_fresh_record_rolls_back_admission_and_history(self):
        dsn, target, store, path, lock = self.fixture()
        run_id = str(uuid.uuid4())
        record = PostgresStore.record_run_node
        now = policy.operation_time()
        attempted = []

        def advance_after_insert(instance, conn, run_id, result):
            nonlocal now
            record(instance, conn, run_id, result)
            if result['stage'] == 'I':
                attempted.append(result['node_key'])
                now = canonical.instant(lock['grants'][0]['review_due'])

        with patch.object(PostgresStore, 'record_run_node', advance_after_insert), \
             patch.object(policy, 'operation_time', side_effect=lambda: now):
            with self.assertRaises(V4Error) as caught:
                run_lock(dsn, target, path, checkout='a' * 40, through='I', run_id=run_id)
        self.assertEqual(caught.exception.code, 'grant_review_required')
        self.assertEqual(len(attempted), 1)
        with store.connect() as conn:
            for table in ('node_admission', 'materialization', 'run_node'):
                self.assertIsNone(conn.execute(
                    f'SELECT 1 FROM v4_meta.{table} WHERE node_key=%s', (attempted[0],)
                ).fetchone())
            self.assertEqual(conn.execute(
                'SELECT state,error_code FROM v4_meta.attempt WHERE run_id=%s AND node_key=%s',
                (run_id, attempted[0])
            ).fetchone(), ('failed', 'grant_review_required'))

    def test_reuse_keeps_current_permission_locked_until_recorded(self):
        from psycopg.errors import LockNotAvailable

        dsn, target, store, path, lock = self.fixture()
        run_lock(dsn, target, path, checkout='a' * 40, through='I')
        record = PostgresStore.record_run_node
        checked = []
        grant = lock['grants'][0]['id']
        query = 'SELECT grant_id FROM v4_meta.grant_current WHERE grant_id=%s FOR UPDATE NOWAIT'

        def try_to_replace_grant(instance, conn, run_id, result):
            if result['decision'] == 'verified_reuse' and not checked:
                with store.connect() as other:
                    with self.assertRaises(LockNotAvailable), other.transaction():
                        other.execute(query, (grant,))
                checked.append(result['role'])
            record(instance, conn, run_id, result)

        with patch.object(PostgresStore, 'record_run_node', try_to_replace_grant):
            run_lock(dsn, target, path, checkout='a' * 40, through='I')
        self.assertEqual(len(checked), 1)
        with store.connect() as other:
            self.assertEqual(other.execute(query, (grant,)).fetchone(), (grant,))

    def test_later_permission_refusal_stops_work_without_replacing_first_file_error(self):
        dsn, target, store, path, _ = self.fixture()
        damage = V4Error('input_digest_mismatch', 'Invented local damage.', 'Restore file.')
        refusal = V4Error('grant_revoked', 'Invented revoked permission.', 'Restore permission.', 3)
        run_id = str(uuid.uuid4())
        with patch.object(PostgresStore, 'reuse_if_verified', side_effect=[damage, refusal]) as probe:
            with self.assertRaises(V4Error) as caught:
                run_lock(dsn, target, path, checkout='a' * 40, workers=1, through='I', run_id=run_id)
        self.assertEqual(probe.call_count, 2)
        self.assertIs(caught.exception, damage)
        with store.connect() as conn:
            run = conn.execute('SELECT state,error_code FROM v4_meta.run WHERE run_id=%s', (run_id,)).fetchone()
            self.assertEqual(run, ('failed', damage.code))

    def test_permission_failure_after_acquiring_lease_cleans_attempt_and_resumes(self):
        from pipeline.v4.engines import postgres

        dsn, target, store, path, lock = self.fixture()
        materialize = postgres.materialize
        refusal = V4Error('grant_revoked', 'Invented revoked permission.', 'Restore permission.', 3)
        failed_key = []

        def fail_input(conn, **kwargs):
            if kwargs['node']['stage'] == 'I' and not failed_key:
                failed_key.append(kwargs['node']['node_key'])
                raise refusal
            return materialize(conn, **kwargs)

        run_id = str(uuid.uuid4())
        with patch.object(postgres, 'materialize', fail_input), self.assertRaises(V4Error) as caught:
            run_lock(dsn, target, path, checkout='a' * 40, workers=1, through='I', run_id=run_id)
        self.assertIs(caught.exception, refusal)
        with store.connect() as conn:
            self.assertEqual(conn.execute('SELECT state,error_code FROM v4_meta.attempt WHERE run_id=%s AND node_key=%s',
                                          (run_id, failed_key[0])).fetchone(), ('failed', 'grant_revoked'))
            self.assertFalse(conn.execute('SELECT expires_at>clock_timestamp() FROM v4_meta.lease WHERE run_id=%s AND node_key=%s',
                                          (run_id, failed_key[0])).fetchone()[0])
        resumed = run_lock(dsn, target, path, checkout='a' * 40, workers=1, through='I', resume=run_id)
        self.assertEqual(len([n for n in resumed['nodes'] if n['stage'] == 'I']), len(lock['inputs']))
