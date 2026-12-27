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
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import manifest, policy, registry, service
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

    def fixture(self, input_count, rows_per_added_file):
        temp = tempfile.TemporaryDirectory(prefix='authorization-growth-')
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
        request['grants'][0]['roles'] = [item['role'] for item in request['inputs']]
        request_path = root / 'request.json'
        request_path.write_text(json.dumps(request))
        lock = service.resolve_lock(request_path, environment='lab', root=root)
        path = root / 'lock.json'
        service.write_lock(lock, path)
        with store.connect() as conn:
            register_grants(conn, lock)
        return dsn, target, path, lock

    def measure(self, invoke, input_count, live_checks, expected_walks):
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

        def observe(watch):
            clean = unchanged(watch)
            with guard:
                counts['clean'] += int(clean)
            return clean

        with ExitStack() as patches:
            patches.enter_context(patch.object(FolderChanges, 'unchanged', observe))
            for module, name in ((manifest, 'validate_input'), (policy, '_evaluate'),
                                 (manifest, 'check_roster'), (registry, 'current_grants'),
                                 (registry, 'locked_grant_versions')):
                patches.enter_context(patch.object(module, name, counted(name, getattr(module, name))))
            result = invoke()
        self.assertEqual(counts['validate_input'], input_count, dict(counts))
        self.assertEqual(counts['_evaluate'], 2 * input_count, dict(counts))
        self.assertEqual(counts['current_grants'], 1, dict(counts))
        self.assertEqual(counts['locked_grant_versions'], live_checks, dict(counts))
        # Each operation must either prove the tree is unchanged or list it.
        self.assertEqual(counts['check_roster'] + counts['clean'], live_checks, dict(counts))
        if counts['clean']:
            self.assertEqual(counts['check_roster'], expected_walks, dict(counts))
        print('authorization growth:', input_count, dict(counts), flush=True)
        return result

    @staticmethod
    def intake_receipts(result):
        fields = ('materialization_id', 'node_key', 'semantic_sha256',
                  'lineage_sha256', 'physical_sha256')
        return {node['role']: tuple(node[field] for field in fields)
                for node in result['nodes'] if node['stage'] == 'I'}

    def test_setup_reuse_and_inspection_validate_each_input_once(self):
        # Tenfold file growth; added files also cover one and ten rows. This
        # checks operation counts, not national throughput or memory acceptance.
        for input_count, rows_per_added_file in ((10, 1), (100, 10)):
            with self.subTest(inputs=input_count, rows_per_added_file=rows_per_added_file):
                dsn, target, path, lock = self.fixture(input_count, rows_per_added_file)

                def ingest(workers):
                    return run_lock(dsn, target, path, checkout='a' * 40, through='I', workers=workers)

                cold = self.measure(lambda: ingest(1), input_count, 3 * input_count + 4, 1)
                reused = self.measure(lambda: ingest(2), input_count, input_count + 4, 1)
                inspected = self.measure(lambda: inspect_run(dsn, target, path, reused['run_id']),
                                         input_count, input_count + 3, 2)
                original = self.intake_receipts(cold)
                self.assertCountEqual(original, ['I:' + item['role'] for item in lock['inputs']])
                self.assertEqual(original, self.intake_receipts(reused))
                self.assertEqual(original, self.intake_receipts(inspected))
                self.assertTrue(all(node['decision'] == 'verified_reuse'
                                    for node in reused['nodes'] if node['stage'] == 'I'))
