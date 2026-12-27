"""Invocation-owned definitions never replace live permission or package checks."""
from contextlib import ExitStack
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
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
class RunAuthorityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.resources = ExitStack()
        cls.addClassCleanup(cls.resources.close)
        cls.lab = cls.resources.enter_context(harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])))

    def fixture(self):
        temp = tempfile.TemporaryDirectory(prefix='run-authority-')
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

    def refuse_before_first_input_admission(self, fixture, change, expected_code):
        dsn, target, store, path, lock = fixture
        original = PostgresStore.reuse_if_verified
        starts = []
        run_id = str(uuid.uuid4())

        def first_probe(instance, current_run, node, value):
            if node['stage'] == 'I':
                starts.append(node['node_key'])
                if len(starts) == 1:
                    change(store, lock)
            return original(instance, current_run, node, value)

        with patch.object(PostgresStore, 'reuse_if_verified', first_probe):
            with self.assertRaises(V4Error) as caught:
                run_lock(dsn, target, path, checkout='a' * 40, workers=1,
                         through='I', run_id=run_id)
        self.assertEqual(caught.exception.code, expected_code)
        self.assertEqual(len(starts), 1)
        with store.connect() as conn:
            for key in starts:
                for table in ('node_admission', 'materialization', 'run_node'):
                    self.assertIsNone(conn.execute(
                        f'SELECT 1 FROM v4_meta.{table} WHERE node_key=%s', (key,)
                    ).fetchone())
            self.assertEqual(conn.execute(
                'SELECT state,error_code FROM v4_meta.run WHERE run_id=%s', (run_id,)
            ).fetchone(), ('failed', expected_code))

    def test_new_allowed_revision_and_revocation_are_observed_after_invocation_validation(self):
        for decision, expected in (('allow', 'grant_revision_changed'), ('revoked', 'grant_revoked')):
            with self.subTest(decision=decision):
                def replace_grant(store, lock):
                    grant = deepcopy(lock['grants'][0])
                    grant.update(revision='independent-new-revision', decision=decision)
                    # This transaction commits before the worker begins its probe.
                    with store.connect() as other:
                        register_grants(other, {'grants': [grant]})

                self.refuse_before_first_input_admission(self.fixture(), replace_grant, expected)

    def test_administrative_grant_metadata_damage_is_observed_after_invocation_validation(self):
        def damage_grant(store, lock):
            with store.connect() as other:
                other.execute('ALTER TABLE v4_meta.grant_record DISABLE TRIGGER grant_record_immutable')
                other.execute('UPDATE v4_meta.grant_record SET reviewer=%s WHERE grant_id=%s',
                              ('changed-without-new-digest', lock['grants'][0]['id']))
                other.execute('ALTER TABLE v4_meta.grant_record ENABLE TRIGGER grant_record_immutable')

        self.refuse_before_first_input_admission(
            self.fixture(), damage_grant, 'grant_registry_integrity_mismatch')

    def test_packaged_parser_byte_change_is_observed_after_invocation_validation(self):
        original = Path.read_bytes
        changed = False

        def read_bytes(path):
            body = original(path)
            return body + b'\n# changed packaged parser\n' if changed and path.name == 'csv_parser.py' else body

        def change_parser(_store, _lock):
            nonlocal changed
            changed = True

        fixture = self.fixture()
        with patch.object(Path, 'read_bytes', read_bytes):
            self.refuse_before_first_input_admission(fixture, change_parser, 'semantic_dependency_mismatch')

    def test_lost_folder_backend_forces_listing_and_refuses_new_undeclared_file(self):
        from pipeline.v4 import folder_changes, manifest

        fixture = self.fixture()
        checks = manifest.check_roster
        after_loss = []
        resources = ExitStack()
        self.addCleanup(resources.close)

        def lose_backend(_store, _lock):
            for backend in (folder_changes._MacEvents, folder_changes._LinuxEvents):
                resources.enter_context(patch.object(backend, 'changed', side_effect=OSError('lost observer')))
            (fixture[3].parent / 'inputs' / 'undeclared.csv').write_bytes(b'undeclared')

            def record_listing(*args, **kwargs):
                after_loss.append(True)
                return checks(*args, **kwargs)

            resources.enter_context(patch.object(manifest, 'check_roster', record_listing))

        self.refuse_before_first_input_admission(fixture, lose_backend, 'unexpected_part')
        self.assertTrue(after_loss, 'A lost event backend must force an actual directory inventory.')


    def test_checked_declarations_are_isolated_from_edits_and_shared_read_only(self):
        from pipeline.v4.folder_changes import FolderChanges

        _, _, store, _, original = self.fixture()
        with FolderChanges() as watch, store.connect() as conn:
            checked = store.prepare_run(conn, original, watch)
            before = deepcopy(checked)
            original['grants'][0]['roles'].clear()
            original['inputs'][0]['envelope']['records'] = -1
            with self.assertRaises(TypeError):
                checked['grants'][0]['roles'].append('extra')
            with self.assertRaises(TypeError):
                checked['inputs'][0]['envelope']['records'] = -1
            with self.assertRaises(TypeError):
                checked['inputs'].reverse()
            with self.assertRaises(TypeError):
                checked['grants'][0].update(decision='deny')
            self.assertEqual(checked, before)
            store.authorize(conn, checked)
            with self.assertRaises(V4Error):
                store.authorize(conn, original)
