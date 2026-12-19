"""Native directory projection keeps source-only facts in relational evidence."""
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.engines import postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_ons import csv_bytes, record
from test_v4_native_ons_intake import native_ons_request
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeDirectoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='v4-native-directory-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)

    def project(self, directory_rows):
        with self.store.connect() as conn:
            request = native_ons_request(self.root, engine_fingerprint(conn))
        item = next(item for item in request['inputs'] if item['envelope']['product'] == 'onspd')
        (self.root / item['acquisition']['path']).write_bytes(csv_bytes(directory_rows, 'onspd'))
        path = self.root / 'request.json'; path.write_text(json.dumps(request))
        lock = service.resolve_lock(path, environment='lab', root=self.root)
        lock_path = self.root / 'lock.json'; service.write_lock(lock, lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)
        admitted = run_lock(self.dsn, self.target, lock_path, checkout='a' * 40, through='I')
        parents = {node['role']: {role: (value['table_schema'], value['table_name'])
                   for role, value in node['outputs'].items()}
                   for node in admitted['nodes'] if node['role'].startswith('I:onspd.')}
        tables = {role: ('v4_work', 'directory_review_' + role)
                  for role in relation_bundle()['stage_outputs']['D']}
        # Test the D component on truly admitted native I outputs. The public
        # full-build gate stays closed until the remaining U/N/E work is tested.
        with self.store.connect() as conn:
            postgres.materialize(conn, node={'stage': 'D', 'role': 'D'}, lock=lock,
                                 root=self.root, tables=tables, parents=parents)
            result = {role: rows(conn, ref) for role, ref in tables.items()}
        with self.assertRaises(V4Error) as caught:
            run_lock(self.dsn, self.target, lock_path, checkout='a' * 40)
        self.assertEqual(caught.exception.code, 'execution_unsupported')
        return result

    def test_native_directory_only_projects_contract_fields_and_retains_source_facts(self):
        native = record('onspd')
        native.update(usrtypind='1', gridind='9', lat='99.999999', long='0')
        result = self.project([native])
        directory = result['directory_base']
        self.assertEqual(len(directory), 1)
        self.assertEqual(directory[0]['status'], 'active')
        self.assertIsNone(directory[0]['lat']); self.assertIsNone(directory[0]['easting'])
        self.assertNotIn('user_type', directory[0])
        source = next(row for row in result['evidence'] if row['input_id'] is not None)
        self.assertEqual(source['facts']['fields']['typed']['user_type'], 'large_user')
        self.assertEqual(source['facts']['fields']['typed']['grid_missing_reason'], 'grid_unavailable')
        self.assertEqual(source['facts']['fields']['native']['usrtypind'], '1')
        self.assertEqual(len(result['parent']), 1)

    def test_distinct_native_only_facts_keep_both_parents_without_inventing_directory_conflict(self):
        first = record('onspd'); second = dict(first, usrtypind='1')
        result = self.project([first, second])
        self.assertEqual(len(result['directory_base']), 1)
        self.assertEqual(len([row for row in result['evidence'] if row['input_id'] is not None]), 2)
        self.assertEqual(len(result['parent']), 2)

    def test_native_terminated_status_and_bt_exclusion_survive_directory_projection(self):
        terminated = record('onspd'); terminated.update(dointr='202001', doterm='202101')
        excluded = record('onspd', 'BT1 1ZZ', 'N92000002')
        result = self.project([terminated, excluded])
        self.assertEqual(len(result['directory_base']), 1)
        self.assertEqual(result['directory_base'][0]['status'], 'terminated')
        self.assertNotIn('BT1', json.dumps(result, default=str))

    def test_conflicting_consumed_directory_coordinates_remain_a_hard_failure(self):
        first = record('onspd'); second = dict(first, east1m=str(int(first['east1m']) + 1))
        with self.assertRaises(V4Error) as caught:
            self.project([first, second])
        self.assertEqual(caught.exception.code, 'directory_lifetime_overlap')

