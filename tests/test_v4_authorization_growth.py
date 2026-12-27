"""Whole-entry authorization grows with files, including setup and cache reuse."""
from collections import Counter
from contextlib import ExitStack
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import folder_changes, manifest, policy, registry, service
from pipeline.v4.folder_changes import FolderChanges
from pipeline.v4.executor import inspect_run, run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class AuthorizationGrowthTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.resources = ExitStack()
        cls.addClassCleanup(cls.resources.close)
        cls.lab = cls.resources.enter_context(harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])))

    def fixture(self, input_count, rows_per_added_file, grant_count):
        # Only the small source fixture goes on hosted Linux tmpfs. The owned
        # PostgreSQL cluster remains in harness.postgres's /tmp directory.
        hosted_linux = sys.platform == 'linux' and os.environ.get('GITHUB_ACTIONS') == 'true'
        temp = tempfile.TemporaryDirectory(prefix='authorization-growth-',
                                           dir='/dev/shm' if hosted_linux else None)
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        dsn, target = database(self.lab, root)
        store = PostgresStore(dsn, target)
        with store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        generate_fixture(root)
        request = refresh_request(root, engine_fingerprint=fingerprint)
        example = next(item for item in request['inputs'] if item['envelope']['product'] == 'lids_10')
        lines = (root / example['acquisition']['path']).read_bytes().splitlines(keepends=True)
        while len(request['inputs']) < input_count:
            item = deepcopy(example)
            name = f'growth{len(request["inputs"]):04d}'
            item['role'] = 'lids_10.' + name
            item['envelope'].update(role=name, member=name + '.csv')
            item['acquisition']['path'] = 'inputs/' + name + '.csv'
            (root / item['acquisition']['path']).write_bytes(lines[0] + lines[1] * rows_per_added_file)
            request['inputs'].append(item)
        request['inputs'].sort(key=lambda item: item['role'])
        template = request['grants'][0]
        grants = [dict(deepcopy(template), id=f'grant_{index:04d}', roles=[])
                  for index in range(grant_count)]
        for index, item in enumerate(request['inputs']):
            grant = grants[index % grant_count]
            item['grant_id'] = grant['id']
            grant['roles'].append(item['role'])
        request['grants'] = grants
        request_path = root / 'request.json'
        request_path.write_text(json.dumps(request))
        lock = service.resolve_lock(request_path, environment='lab', root=root)
        path = root / 'lock.json'
        service.write_lock(lock, path)
        with store.connect() as conn:
            register_grants(conn, lock)
        return dsn, target, path, lock

    def measure(self, invoke, input_count, live_checks, expected_walks, expected_clock_reads,
                *, transient_marker=None):
        # Forward immediately: no mocks retaining national-sized argument lists.
        counts = Counter()
        guard = threading.Lock()

        def counted(label, original):
            def forward(*args, **kwargs):
                with guard:
                    counts[label] += 1
                return original(*args, **kwargs)
            return forward

        unchanged = FolderChanges.unchanged
        invalidation_reason = None
        # The diagnostic retains only the first signal. Observe the original
        # Linux poll once, including its return value, without polling again.
        linux_poll = threading.local()
        change_reason = folder_changes._LinuxEvents.change_reason

        def observe_linux(events):
            linux_poll.reason = change_reason(events)
            return linux_poll.reason

        def observe(watch):
            nonlocal invalidation_reason
            if transient_marker is not None:
                # This is the single-worker command. Leave the roster intact
                # but let the real observer see both directory mutations.
                counts['event_polls'] += 1
                if counts['event_polls'] == input_count:
                    transient_marker.touch(exist_ok=False)
                    transient_marker.unlink()
            # Discard any previous signal, including a refresh's final poll.
            linux_poll.reason = None
            clean = unchanged(watch)
            if (transient_marker is not None and counts['event_polls'] == input_count
                    and sys.platform == 'linux' and os.environ.get('GITHUB_ACTIONS') == 'true'):
                self.assertIn('inotify=', linux_poll.reason or '')
            with guard:
                # POLLPRI, with or without POLLERR. A combined directory
                # and mount event is one directory change, never two walks.
                if not clean and linux_poll.reason in ('mount_table=0x2', 'mount_table=0xa'):
                    counts['mount_changes'] += 1
                counts['clean'] += int(clean)
                if not clean:
                    invalidation_reason = watch.invalidation_reason
            return clean

        with ExitStack() as patches:
            patches.enter_context(patch.object(folder_changes._LinuxEvents, 'change_reason', observe_linux))
            patches.enter_context(patch.object(FolderChanges, 'unchanged', observe))
            for module, name in ((manifest, 'validate_input'), (policy, '_evaluate'),
                                 (policy, '_check_grant_time'), (policy, 'operation_time'),
                                 (manifest, 'check_roster'), (registry, 'current_grants'),
                                 (registry, 'locked_grant_versions')):
                patches.enter_context(patch.object(module, name, counted(name, getattr(module, name))))
            result = invoke()
        if transient_marker is not None:
            self.assertGreaterEqual(counts['event_polls'], input_count, dict(counts))
        self.assertEqual(counts['validate_input'], input_count, dict(counts))
        self.assertEqual(counts['_evaluate'], 2 * input_count, dict(counts))
        # The two full policy evaluations still check each input. All later
        # checkpoints read the clock again without re-evaluating each grant.
        self.assertEqual(counts['_check_grant_time'], 2 * input_count, dict(counts))
        self.assertEqual(counts['operation_time'], expected_clock_reads, dict(counts))
        self.assertEqual(counts['current_grants'], 1, dict(counts))
        self.assertEqual(counts['locked_grant_versions'], live_checks, dict(counts))
        # Each operation must either prove the tree is unchanged or list it.
        self.assertEqual(counts['check_roster'] + counts['clean'], live_checks, dict(counts))
        if expected_walks is not None:
            details = dict(counts, invalidation_reason=invalidation_reason)
            self.assertEqual(counts['check_roster'], expected_walks + counts['mount_changes'], details)
            if expected_walks < live_checks:
                self.assertGreater(counts['clean'], 0, details)
        print('authorization growth:', input_count, dict(counts), flush=True)
        return result

    @staticmethod
    def intake_receipts(result):
        fields = ('materialization_id', 'node_key', 'semantic_sha256',
                  'lineage_sha256', 'physical_sha256')
        return {node['role']: tuple(node[field] for field in fields)
                for node in result['nodes'] if node['stage'] == 'I'}

    def check_commands(self, input_count, rows_per_added_file, grant_count, *,
                       fallback=False, transient_event=False):
        dsn, target, path, lock = self.fixture(input_count, rows_per_added_file, grant_count)
        known_supported = (sys.platform == 'darwin' or
                           (sys.platform == 'linux' and os.environ.get('GITHUB_ACTIONS') == 'true'))

        def ingest(workers):
            return run_lock(dsn, target, path, checkout='a' * 40, through='I', workers=workers)

        def walks(live_checks, native_walks):
            if fallback:
                return live_checks
            return native_walks if known_supported else None

        # Each live authorization checks twice except initial setup.
        # A completed job checks three more times. A reused job checks
        # once after recording its use. The policy job always runs.
        n = input_count
        cold_checks, reuse_checks, inspect_checks = 3 * n + 4, n + 4, n + 3
        marker = None
        if transient_event:
            marker = path.parent / lock['input_directory'] / 'transient-marker.csv'
        cold = self.measure(lambda: ingest(1), n, cold_checks,
                            walks(cold_checks, 2 if transient_event else 1), 11 * n + 10,
                            transient_marker=marker)
        reused = self.measure(lambda: ingest(2), n, reuse_checks, walks(reuse_checks, 1), 5 * n + 10)
        inspected = self.measure(lambda: inspect_run(dsn, target, path, reused['run_id']),
                                 n, inspect_checks, walks(inspect_checks, 2), 4 * n + 6)
        original = self.intake_receipts(cold)
        self.assertCountEqual(original, ['I:' + item['role'] for item in lock['inputs']])
        self.assertEqual(original, self.intake_receipts(reused))
        self.assertEqual(original, self.intake_receipts(inspected))
        self.assertTrue(all(node['decision'] == 'verified_reuse'
                            for node in reused['nodes'] if node['stage'] == 'I'))

    def test_setup_reuse_and_inspection_validate_each_input_once(self):
        # Hold files and rows fixed while varying the number of grants.
        for input_count, rows, grant_count in ((10, 1, 1), (10, 1, 10), (100, 10, 1), (100, 10, 100)):
            with self.subTest(inputs=input_count, rows_per_added_file=rows, grants=grant_count):
                self.check_commands(input_count, rows, grant_count)

    def test_one_transient_change_requires_one_more_inventory_and_preserves_receipts(self):
        for input_count in (10, 100):
            with self.subTest(inputs=input_count):
                self.check_commands(input_count, 1, 1, transient_event=True)

    def test_two_linux_mount_notifications_require_two_extra_inventories(self):
        # Two independent signals, each followed by a quiet post-walk poll.
        # Keep the actual folder, both workers, database and receipt checks.
        signals = iter(('mount_table=0xa', None, 'mount_table=0xa', None))

        class LinuxEvents:
            def __init__(self, resources, device):
                pass

            def add(self, directory):
                pass

            def change_reason(self):
                return next(signals, None)

        with patch.object(folder_changes, 'sys', SimpleNamespace(platform='linux')), \
                patch.object(folder_changes, '_LinuxEvents', LinuxEvents):
            self.check_commands(10, 1, 1)
        self.assertEqual(list(signals), [])

    def test_disabled_observer_walks_every_live_check_and_preserves_receipts(self):
        # One small whole-command case proves the conservative fallback without
        # repeating the growth fixtures or depending on the host filesystem.
        with patch.object(FolderChanges, 'watch', lambda self, directory: self.disable()):
            self.check_commands(10, 1, 1, fallback=True)
