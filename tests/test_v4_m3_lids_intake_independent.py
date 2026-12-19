"""Independent native-intake checks using invented audited-layout LIDS records."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from psycopg import sql
from pipeline.v4 import canonical, manifest, native_lids_intake, service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_lids_independent import HEADER, metadata, payload, row
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IndependentNativeIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-quinn-intake-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            self.fingerprint = engine_fingerprint(conn)
        generate_fixture(self.root)
        self.request = refresh_request(self.root, engine_fingerprint=self.fingerprint)
        self.request['as_of'] = '2026-12-19'
        grant = self.request['grants'][0]
        grant['fields'] = sorted(set(grant['fields']) | set(HEADER))
        for item in self.request['inputs']:
            item['envelope']['coverage']['source_epoch'] = '2026-12-01'
            product = item['envelope']['product']
            if product not in ('lids_10', 'lids_11'):
                continue
            (self.root / item['acquisition']['path']).write_bytes(payload([row(product), row(product)]))
            sidecar = item['acquisition']['path'] + '.versions.json'
            (self.root / sidecar).write_bytes(metadata(product))
            item['acquisition'].update(versions_path=sidecar, expected_header=list(HEADER))
            item['parser'] = manifest.native_lids_parser_descriptor(product, hashlib.sha256(metadata(product)).hexdigest())
            item['mapping'] = manifest.native_lids_mapping()
            item['selection']['fields'] = sorted(HEADER)
            for key in ('bytes', 'records', 'member_sha256'):
                item['envelope'][key] = None
            for key in ('parser', 'mapping', 'selection'):
                item['envelope'][key + '_digest'] = canonical.canonical_digest(item[key])
        self.request_path = self.root / 'request.json'
        self.lock = self.resolve()
        self.lock_path = self.root / 'lock.json'
        service.write_lock(self.lock, self.lock_path)
        with self.store.connect() as conn:
            register_grants(conn, self.lock)

    def resolve(self):
        self.request_path.write_text(json.dumps(self.request))
        return service.resolve_lock(self.request_path, environment='lab', root=self.root)

    def native_item(self, value=None):
        return next(item for item in (value or self.lock)['inputs'] if item['envelope']['product'] == 'lids_11')

    def run_intake(self, **kwargs):
        return run_lock(self.dsn, self.target, self.lock_path, checkout='b43530112b317416bdc51cc6a50884dfbe3a85a0', through='I', **kwargs)

    def assert_code(self, code, action):
        with self.assertRaises(V4Error) as caught:
            action()
        self.assertEqual(caught.exception.code, code)

    def test_empty_and_wrong_declared_count_fail_resolution(self):
        item = self.native_item(self.request)
        path = self.root / item['acquisition']['path']
        path.write_bytes(payload([]))
        self.assert_code('required_part_empty', self.resolve)
        path.write_bytes(payload([row(), row()]))
        item['envelope']['records'] = 1
        self.assert_code('input_digest_mismatch', self.resolve)

    def test_extra_duplicate_and_escaping_sidecars_fail_before_source_bytes(self):
        item = self.native_item()
        sidecar = self.root / item['acquisition']['versions_path']
        original = sidecar.read_bytes()
        with patch.object(native_lids_intake, 'read_member', side_effect=AssertionError('unexpected source read')):
            extra = sidecar.with_suffix('.extra')
            extra.write_bytes(b'not a declared source')
            self.assert_code('unexpected_part', lambda: service.validate_lock(self.lock, environment='lab', root=self.root))
            extra.unlink()
            sidecar.unlink()
            sidecar.hardlink_to(self.root / item['acquisition']['path'])
            self.assert_code('duplicate_file_identity', lambda: service.validate_lock(self.lock, environment='lab', root=self.root))
            sidecar.unlink()
            with tempfile.TemporaryDirectory(prefix='m3-quinn-outside-') as outside:
                external = Path(outside) / 'versions.json'; external.write_bytes(original)
                sidecar.symlink_to(external)
                self.assert_code('unsafe_path', lambda: service.validate_lock(self.lock, environment='lab', root=self.root))
                sidecar.unlink()
            sidecar.write_bytes(original)

    def test_later_build_date_keeps_december_native_epoch_and_member_provenance(self):
        self.request['as_of'] = '2027-01-19'
        for item in self.request['inputs']:
            if not manifest.is_native_lids(item):
                item['envelope']['coverage']['source_epoch'] = '2027-01-01'
        lock = self.resolve()
        self.lock_path = self.root / 'later-lock.json'
        service.write_lock(lock, self.lock_path)
        result = self.run_intake(workers=2)
        native = self.native_item(lock)
        node = next(node for node in result['nodes'] if node['role'] == 'I:' + native['role'])
        source = node['outputs']['source']
        with self.store.connect() as conn:
            actual = conn.execute(sql.SQL('SELECT input_id,row_number,fields FROM {} ORDER BY row_number').format(
                sql.Identifier(source['table_schema'], source['table_name']))).fetchall()
            envelope = conn.execute('SELECT input_envelope FROM v4_meta.source_file WHERE input_id=%s', (native['input_id'],)).fetchone()[0]
        self.assertEqual(envelope['coverage']['source_epoch'], '2026-12-01')
        self.assertEqual(envelope['parser_digest'], canonical.canonical_digest(native['parser']))
        self.assertEqual([(value[0], value[1]) for value in actual], [(native['input_id'], 1), (native['input_id'], 2)])
        self.assertEqual([value[2]['native'] for value in actual], [row(), row()])
        self.assertEqual([value[2]['typed']['usrn'] for value in actual], [123456, 123456])
        self.assertNotIn('release_id', result)

    def test_cached_grant_denial_precedes_every_source_read(self):
        self.run_intake(workers=1)
        grant = deepcopy(self.lock['grants'][0]); grant.update(decision='deny', revision='2')
        with self.store.connect() as conn:
            register_grants(conn, {'grants': [grant]})
        with patch.object(manifest, 'audit_member', side_effect=AssertionError('unexpected source audit')):
            self.assert_code('grant_denied', self.run_intake)

    def test_native_matching_and_nonfixture_execution_are_refused_before_reads(self):
        with patch.object(manifest, 'audit_member', side_effect=AssertionError('unexpected source audit')):
            self.assert_code('execution_unsupported', lambda: run_lock(
                self.dsn, self.target, self.lock_path, checkout='b' * 40, through='L'))
        changed = deepcopy(self.lock)
        self.native_item(changed)['envelope']['publisher'] = 'ordnance-survey'
        self.assert_code('target_scope_forbidden', lambda: manifest.validate_execution(
            changed, environment='lab', engine_fingerprint=self.fingerprint, through='I'))

    def test_sidecar_change_is_bound_to_only_the_changed_input_and_intake_node(self):
        before = service.plan_lock(self.lock_path, environment='lab', root=self.root)
        item = self.native_item(self.request)
        path = self.root / item['acquisition']['versions_path']
        changed = path.read_bytes() + b'\n'; path.write_bytes(changed)
        item['parser'] = manifest.native_lids_parser_descriptor('lids_11', hashlib.sha256(changed).hexdigest())
        item['envelope']['parser_digest'] = canonical.canonical_digest(item['parser'])
        after = self.resolve()
        other_path = self.root / 'changed-lock.json'; service.write_lock(after, other_path)
        after_plan = service.plan_lock(other_path, environment='lab', root=self.root)
        changed_roles = [new['role'] for old,new in zip(self.lock['inputs'],after['inputs'],strict=True) if old['input_id'] != new['input_id']]
        self.assertEqual(changed_roles, [item['role']])
        changed_nodes = [new['role'] for old,new in zip(before['nodes'],after_plan['nodes'],strict=True) if old['node_key'] != new['node_key'] and new['stage']=='I']
        self.assertEqual(changed_nodes, ['I:' + item['role']])

    def test_late_malformed_record_rolls_back_native_tables_and_can_resume(self):
        item = self.native_item(); path = self.root / item['acquisition']['path']; original = path.read_bytes()
        invalid = row(); invalid['CONFIDENCE'] = 'unreviewed confidence'
        materialize = native_lids_intake.materialize
        tables_seen = []
        def corrupt_late(conn, root, current, tables):
            if current['role'] == item['role']:
                tables_seen.extend(tables.values())
                path.write_bytes(payload([row(), invalid]))
            return materialize(conn, root, current, tables)
        with patch.object(native_lids_intake, 'materialize', side_effect=corrupt_late):
            self.assert_code('schema_mismatch', lambda: self.run_intake(workers=1))
        self.assertTrue(tables_seen)
        with self.store.connect() as conn:
            for table in tables_seen:
                self.assertIsNone(conn.execute('SELECT to_regclass(%s)', (sql.Identifier(*table).as_string(conn),)).fetchone()[0])
            run_id = str(conn.execute('SELECT run_id FROM v4_meta.run').fetchone()[0])
        path.write_bytes(original)
        resumed = self.run_intake(workers=2, resume=run_id)
        self.assertEqual(resumed['status'], 'complete')
        self.assertTrue(any(node['decision']=='verified_reuse' for node in resumed['nodes']))

    def test_changed_typed_payload_cannot_be_admitted_even_with_valid_source_bytes(self):
        item = self.native_item(); materialize = native_lids_intake.materialize; tables_seen = []
        def corrupt_stored_row(conn, root, current, tables):
            materialize(conn, root, current, tables)
            if current['role'] == item['role']:
                tables_seen.extend(tables.values())
                conn.execute(sql.SQL("UPDATE {} SET fields=jsonb_set(fields, '{{typed,usrn}}', '654321'::jsonb) WHERE row_number=2").format(sql.Identifier(*tables['source'])))
        with patch.object(native_lids_intake, 'materialize', side_effect=corrupt_stored_row):
            self.assert_code('provenance_broken', self.run_intake)
        self.assertTrue(tables_seen)
        with self.store.connect() as conn:
            for table in tables_seen:
                self.assertIsNone(conn.execute('SELECT to_regclass(%s)', (sql.Identifier(*table).as_string(conn),)).fetchone()[0])
