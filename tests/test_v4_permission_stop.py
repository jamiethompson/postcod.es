"""Run-wide permission refusal stops queued work; local failures do not."""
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
from pipeline.v4 import service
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

    def fail_first_probe(self, dsn, target, path, workers, refusal):
        """Count actual input starts, independently of thread scheduling."""
        starts = []
        guard = threading.Lock()
        cached = PostgresStore.cached

        def probe(instance, node, value):
            if node['stage'] == 'I':
                with guard:
                    starts.append(node['role'])
                    if len(starts) == 1:
                        raise refusal
            return cached(instance, node, value)

        run_id = str(uuid.uuid4())
        with patch.object(PostgresStore, 'cached', probe), self.assertRaises(V4Error) as caught:
            run_lock(dsn, target, path, checkout='a' * 40, workers=workers, through='I', run_id=run_id)
        self.assertIs(caught.exception, refusal)
        return run_id, starts

    def test_permission_refusal_stops_queued_probes_and_resume_is_safe(self):
        for workers in (1, 2):
            with self.subTest(workers=workers):
                dsn, target, store, path, lock = self.fixture()
                refusal = V4Error('grant_revoked', 'Invented revoked permission.', 'Restore permission.', 3)
                run_id, starts = self.fail_first_probe(dsn, target, path, workers, refusal)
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

    def test_file_local_failure_does_not_drop_unrelated_inputs(self):
        dsn, target, store, path, lock = self.fixture()
        refusal = V4Error('input_digest_mismatch', 'Invented local file damage.', 'Restore file.')
        run_id, starts = self.fail_first_probe(dsn, target, path, 2, refusal)
        self.assertCountEqual(starts, ['I:' + item['role'] for item in lock['inputs']])
        with store.connect() as conn:
            recorded = conn.execute('SELECT node_role FROM v4_meta.run_node WHERE run_id=%s', (run_id,)).fetchall()
        self.assertCountEqual([row[0] for row in recorded if row[0].startswith('I:')], starts[1:])

    def test_later_permission_refusal_stops_work_without_replacing_first_file_error(self):
        dsn, target, store, path, _ = self.fixture()
        damage = V4Error('input_digest_mismatch', 'Invented local damage.', 'Restore file.')
        refusal = V4Error('grant_revoked', 'Invented revoked permission.', 'Restore permission.', 3)
        run_id = str(uuid.uuid4())
        with patch.object(PostgresStore, 'cached', side_effect=[damage, refusal]) as probe:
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
