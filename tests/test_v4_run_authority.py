"""Invocation-owned definitions never replace live permission or package checks."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import manifest, service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.folder_changes import FolderChanges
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

    def test_replacement_committed_while_authorizing_stops_run(self):
        for decision, expected in (('revoked', 'grant_revoked'), ('allow', 'grant_revision_changed')):
            with self.subTest(decision=decision), FolderChanges() as watch:
                _, _, store, _, lock = self.fixture()
                with store.connect() as conn:
                    checked = store.prepare_run(conn, lock, watch)
                replacement = deepcopy(lock['grants'][0])
                replacement.update(revision='replacement-during-authorization', decision=decision)

                with store.connect() as writer, store.connect() as reader:
                    register_grants(writer, {'grants': [replacement]})
                    reader.execute("SET LOCAL statement_timeout = '10s'")
                    reader_pid = reader.info.backend_pid
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        pending = pool.submit(store.authorize, reader, checked)
                        try:
                            self.wait_for_blocked_reader(writer, reader_pid)
                        finally:
                            # Release the reader even if the wait assertion fails.
                            writer.commit()
                        with self.assertRaises(V4Error) as caught:
                            pending.result(timeout=10)
                        self.assertEqual(caught.exception.code, expected)
                        self.assertTrue(caught.exception.stops_run)

    def wait_for_blocked_reader(self, writer, reader_pid):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            blockers = writer.execute('SELECT pg_blocking_pids(%s)', (reader_pid,)).fetchone()[0]
            if writer.info.backend_pid in blockers:
                return
            time.sleep(0.01)
        self.fail('Authorization did not wait for the replacement transaction')

    def test_missing_current_pointer_still_stops_the_run(self):
        def remove_pointer(store, lock):
            with store.connect() as other:
                other.execute('DELETE FROM v4_meta.grant_current WHERE grant_id=%s',
                              (lock['grants'][0]['id'],))

        self.refuse_before_first_input_admission(self.fixture(), remove_pointer, 'grant_review_required')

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

    def test_unreadable_unicode_library_stops_before_input_admission(self):
        def remove_library(_store, _lock):
            self.enterContext(patch.object(manifest, 'sha256_file', side_effect=OSError('private-path')))

        self.refuse_before_first_input_admission(self.fixture(), remove_library, 'semantic_dependency_mismatch')

    def directory_copy(self):
        dsn, target, store, path, lock = self.fixture()
        result = run_lock(dsn, target, path, checkout='a' * 40)
        admitted = next(item for item in result['nodes'] if item['stage'] == 'D')
        plan = service.plan_lock(path, environment='lab', root=path.parent)
        node = next(item for item in plan['nodes'] if item['node_key'] == admitted['node_key'])
        return store, lock, node, admitted['materialization_id']

    def test_shared_refusal_checking_parent_preserves_healthy_directory_copy(self):
        for change in ('non_nfc_filename', 'adapter_bytes'):
            with self.subTest(change=change), FolderChanges() as watch:
                store, lock, node, copy_id = self.directory_copy()
                run_id = str(uuid.uuid4())
                with store.connect() as conn:
                    checked = store.prepare_run(conn, lock, watch)
                    store.register_run(conn, checked, run_id=run_id, checkout='a' * 40, actor='fixture_owner')

                verify = store.verified
                with ExitStack() as changes:
                    def verify_with_change(conn, current, *args, **kwargs):
                        # The outer directory copy is already known when its
                        # first parent needs its own live permission check.
                        if current['node_key'] != node['node_key']:
                            if change == 'non_nfc_filename':
                                extra = store.selected.root / 'inputs' / 'cafe\u0301.csv'
                                extra.touch()
                                changes.callback(extra.unlink)
                                self.assertIn(extra.name, os.listdir(extra.parent))
                            else:
                                read = Path.read_bytes

                                def changed(path):
                                    body = read(path)
                                    return body + b' ' if path.name == 'fixture_directory.py' else body

                                changes.enter_context(patch.object(Path, 'read_bytes', changed))
                        return verify(conn, current, *args, **kwargs)

                    changes.enter_context(patch.object(store, 'verified', verify_with_change))
                    with self.assertRaises(V4Error) as caught:
                        store.reuse_if_verified(run_id, node, checked)
                    error = caught.exception
                    self.assertEqual((error.code, error.exit_code, error.stops_run),
                                     ('schema_mismatch', 2, True))

                with store.connect() as conn:
                    self.assertEqual(conn.execute(
                        'SELECT materialization_id::text,state,incident_id FROM v4_meta.node_admission WHERE node_key=%s',
                        (node['node_key'],)).fetchone(), (copy_id, 'admitted', None))
                    self.assertEqual(conn.execute(
                        'SELECT count(*) FROM v4_meta.materialization_incident').fetchone()[0], 0)
                reused = store.reuse_if_verified(run_id, node, checked)
                self.assertEqual((reused['decision'], reused['materialization_id']),
                                 ('verified_reuse', copy_id))

    def test_wrong_stored_output_roster_still_quarantines_observed_copy(self):
        store, lock, node, copy_id = self.directory_copy()
        with store.connect() as conn:
            # Simulate administrative storage damage without changing inputs.
            conn.execute('ALTER TABLE v4_meta.materialized_relation DISABLE TRIGGER USER')
            conn.execute('DELETE FROM v4_meta.materialized_relation WHERE materialization_id=%s',
                         (copy_id,))
            conn.execute('ALTER TABLE v4_meta.materialized_relation ENABLE TRIGGER USER')
        with self.assertRaises(V4Error) as caught:
            store.reuse_if_verified(str(uuid.uuid4()), node, lock)
        self.assertEqual((caught.exception.code, caught.exception.exit_code),
                         ('cache_integrity_mismatch', 4))
        with store.connect() as conn:
            self.assertEqual(conn.execute(
                'SELECT materialization_id::text,state FROM v4_meta.node_admission WHERE node_key=%s',
                (node['node_key'],)).fetchone(), (copy_id, 'quarantined'))
            self.assertEqual(conn.execute(
                'SELECT materialization_id::text,code FROM v4_meta.materialization_incident WHERE node_key=%s',
                (node['node_key'],)).fetchall(), [(copy_id, 'cache_integrity_mismatch')])

    def test_lost_folder_backend_forces_listing_and_refuses_new_undeclared_file(self):
        from pipeline.v4 import folder_changes

        fixture = self.fixture()
        checks = manifest.check_roster
        after_loss = []
        resources = ExitStack()
        self.addCleanup(resources.close)

        def lose_backend(_store, _lock):
            for backend in (folder_changes._MacEvents, folder_changes._LinuxEvents):
                resources.enter_context(patch.object(backend, 'change_reason', side_effect=OSError('lost observer')))
            (fixture[3].parent / 'inputs' / 'undeclared.csv').write_bytes(b'undeclared')

            def record_listing(*args, **kwargs):
                after_loss.append(True)
                return checks(*args, **kwargs)

            resources.enter_context(patch.object(manifest, 'check_roster', record_listing))

        self.refuse_before_first_input_admission(fixture, lose_backend, 'unexpected_part')
        self.assertTrue(after_loss, 'A lost event backend must force an actual directory inventory.')


    def test_checked_declarations_are_isolated_from_edits_and_shared_read_only(self):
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
