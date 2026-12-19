"""Project native property pairs without losing unresolved or duplicate sources."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import canonical, manifest, service
from pipeline.v4.executor import run_lock
from pipeline.v4.engines import postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_ons import csv_bytes as ons_bytes, record as ons_record
from test_v4_native_ons_intake import native_ons_request
from test_v4_native_lids import HEADER, csv_bytes as lids_bytes, record as lids_record, versions
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativePropertyPairsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='v4-native-pairs-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)

    def project(self, *, unassigned_only=False):
        with self.store.connect() as conn:
            request = native_ons_request(self.root, engine_fingerprint(conn))
        if unassigned_only:
            for item in request['inputs']:
                if item['envelope']['product'] == 'nsul':
                    (self.root / item['acquisition']['path']).write_bytes(ons_bytes([ons_record('nsul', '')], 'nsul'))
        item = next(item for item in request['inputs'] if item['envelope']['product'] == 'lids_11')
        (self.root / item['acquisition']['path']).write_bytes(lids_bytes([lids_record()] * 3))
        sidecar = item['acquisition']['path'].removesuffix('.csv') + '_versions.json'
        data = json.dumps(versions()).encode()
        (self.root / sidecar).write_bytes(data)
        item['acquisition'].update(versions_path=sidecar, expected_header=HEADER)
        item['parser'] = manifest.native_lids_parser_descriptor('lids_11', hashlib.sha256(data).hexdigest())
        item['mapping'] = manifest.native_lids_mapping()
        item['selection']['fields'] = sorted(HEADER)
        for key in ('bytes', 'records', 'member_sha256'):
            item['envelope'][key] = None
        for key in ('parser', 'mapping', 'selection'):
            item['envelope'][key + '_digest'] = canonical.canonical_digest(item[key])
        request['grants'][0]['fields'] = sorted(set(request['grants'][0]['fields']) | set(HEADER))
        path = self.root / 'request.json'; path.write_text(json.dumps(request))
        lock = service.resolve_lock(path, environment='lab', root=self.root)
        lock_path = self.root / 'lock.json'; service.write_lock(lock, lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)
        admitted = run_lock(self.dsn, self.target, lock_path, checkout='a' * 40, through='I')
        parents = {node['role']: {role: (value['table_schema'], value['table_name']) for role, value in node['outputs'].items()}
                   for node in admitted['nodes'] if node['role'].startswith(('I:nsul.', 'I:lids_11.'))}
        tables = {role: ('v4_work', 'pair_review_' + role) for role in relation_bundle()['stage_outputs']['U']}
        with self.store.connect() as conn:
            postgres.materialize(conn, node={'stage': 'U', 'role': 'U'}, lock=lock,
                                 root=self.root, tables=tables, parents=parents)
            return {role: rows(conn, ref) for role, ref in tables.items()}

    def test_native_duplicates_deduplicate_pairs_and_keep_every_member_parent(self):
        result = self.project()
        self.assertEqual({(row['uprn'], row['postcode_norm']) for row in result['property_postcode']},
                         {(123456789012, 'AB12AA'), (123456789012, 'AB12AB')})
        self.assertEqual([(row['uprn'], row['usrn']) for row in result['property_street']], [(123456789012, 123456)])
        source = [row for row in result['evidence'] if row['input_id'] is not None]
        self.assertEqual(len(source), 47)
        self.assertEqual(len({(row['input_id'], row['source_record']) for row in source}), 47)
        by_method = {}
        for row in result['evidence']:
            by_method.setdefault(row['method'], []).append(row)
        assignments = {row['facts']['postcode_norm']: row for row in by_method['property_postcode_pair/1']}
        self.assertEqual(len(assignments['AB12AA']['parents']), 22)
        self.assertEqual(len(assignments['AB12AB']['parents']), 11)
        self.assertEqual(len(by_method['property_street_pair/1'][0]['parents']), 3)
        self.assertEqual(len(by_method['property_unassigned/1']), 11)
        self.assertTrue(all(row['facts'] == {'uprn': 123456789012, 'postcode_missing_reason': 'absent_from_code_point_open'}
                            for row in by_method['property_unassigned/1']))

    def test_unassigned_native_properties_never_create_a_postcode_pair(self):
        result = self.project(unassigned_only=True)
        self.assertEqual(result['property_postcode'], [])
        self.assertEqual(len(result['property_street']), 1)
        unresolved = [row for row in result['evidence'] if row['method'] == 'property_unassigned/1']
        self.assertEqual(len(unresolved), 11)
        self.assertTrue(all(len(row['parents']) == 1 for row in unresolved))
        self.assertEqual(len([row for row in result['evidence'] if row['input_id'] is not None]), 14)

