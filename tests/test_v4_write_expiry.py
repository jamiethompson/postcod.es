"""Real PostgreSQL rollback when validated grants expire during verification."""
from datetime import timedelta
from unittest.mock import patch

from test_v4_m2_store import StoreTests as BaseStoreTests
from pipeline.v4 import canonical, policy, stage_validation
from pipeline.v4.errors import V4Error


class WriteExpiryTests(BaseStoreTests):
    def test_expiry_during_validation_rolls_back_admission(self):
        for field, code in [('valid_until', 'grant_expired'), ('review_due', 'grant_review_required')]:
            with self.subTest(field=field):
                grant = self.lock['grants'][0]
                boundary = grant[field] or grant['review_due']
                future = canonical.instant(boundary) + timedelta(seconds=1)
                original = stage_validation.validate
                clock = [policy.operation_time()]
                def validate(*args, **kwargs):
                    original(*args, **kwargs)
                    clock[0] = future
                claim = self.store.acquire(self.run, self.node, owner='expiry')
                with patch.object(stage_validation, 'validate', side_effect=validate), patch.object(policy, 'operation_time', side_effect=lambda: clock[0]):
                    with self.assertRaises(V4Error) as caught:
                        self.commit(claim)
                self.assertEqual(caught.exception.code, code)
                with self.store.connect() as conn:
                    self.store.check_fence(conn, claim)
                    self.assertIsNone(conn.execute('SELECT materialization_id FROM v4_meta.node_admission WHERE node_key=%s', (self.node['node_key'],)).fetchone())
                    self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.release').fetchone()[0], 0)
                self.store.fail_attempt(claim, code)

    def test_expiry_after_real_coverage_hash_rolls_back_candidate(self):
        import json
        from pipeline.v4 import candidate, service
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request
        from pipeline.v4.store import PostgresStore, engine_fingerprint
        from v4_m2_store_fixture import database, register_grants
        root = self.root / 'candidate'; root.mkdir()
        dsn, target = database(self.lab, root)
        store = PostgresStore(dsn, target)
        with store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        generate_fixture(root)
        request = root / 'request.json'
        request.write_text(json.dumps(make_request(root, engine_fingerprint=fingerprint)))
        lock = service.resolve_lock(request, environment='lab', root=root)
        path = root / 'lock.json'; service.write_lock(lock, path)
        with store.connect() as conn:
            register_grants(conn, lock)
        original = candidate.coverage_digest
        for field in ('valid_until', 'review_due'):
            clock = [policy.operation_time()]
            def coverage(*args, **kwargs):
                digest = original(*args, **kwargs)
                clock[0] = canonical.instant(lock['grants'][0][field]) + timedelta(seconds=1)
                return digest
            with patch.object(candidate, 'coverage_digest', side_effect=coverage), patch.object(policy, 'operation_time', side_effect=lambda: clock[0]):
                with self.assertRaises(V4Error) as caught:
                    run_lock(dsn, target, path, checkout='a'*40)
            self.assertEqual(caught.exception.code, 'grant_expired' if field == 'valid_until' else 'grant_review_required')
            with store.connect() as conn:
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.release').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.run WHERE candidate_release_id IS NOT NULL').fetchone()[0], 0)
