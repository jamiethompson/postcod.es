"""Invented native GeoPackages through the existing authorized PostgreSQL intake."""
from contextlib import closing, redirect_stdout
from copy import deepcopy
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest.mock import patch

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from pipeline.v4 import canonical as c, cli, manifest, native_geopackage_intake as intake, registry, service
from pipeline.v4.adapters import native_geopackage
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_m3_geopackage_independent import PRODUCTS, invented_feature, write_invented_package
from v4_m2_store_fixture import database, register_grants


def bare_item(product, path):
    _, member, layer, release = PRODUCTS[product]
    return {'input_id': 'invented', 'acquisition': {'path': path},
            'envelope': {'product': product, 'member': member, 'layer': layer,
                         'bytes': None, 'records': None, 'member_sha256': None},
            'parser': {'release': release}}


def native_geopackage_request(root, fingerprint):
    generate_fixture(root)
    request = refresh_request(root, engine_fingerprint=fingerprint)
    request['as_of'] = '2026-12-19'
    for item in request['inputs']:
        item['envelope']['coverage']['source_epoch'] = '2026-12-01'
        product = item['envelope']['product']
        if product not in PRODUCTS:
            continue
        (root / item['acquisition']['path']).unlink()
        _, member, layer, release = PRODUCTS[product]
        publication = release['publication_month']
        item['envelope'].update(member=member, source_release=publication, layer=layer,
                                format='gpkg', encoding=None, crs='EPSG:27700',
                                coverage={'start': None, 'end': None, 'source_epoch': publication + '-01'},
                                bytes=None, records=None, member_sha256=None)
        item['acquisition'].update(path='inputs/' + product + '/' + member,
                                   expected_header=[name for name, _ in native_geopackage.COLUMNS[layer]])
        item['parser'] = manifest.native_geopackage_parser_descriptor(product)
        item['mapping'] = manifest.native_geopackage_mapping(product)
        item['selection']['fields'] = sorted(item['acquisition']['expected_header'])
        for name in ('parser', 'mapping', 'selection'):
            item['envelope'][name + '_digest'] = c.canonical_digest(item[name])
        path = root / item['acquisition']['path']; path.parent.mkdir(parents=True, exist_ok=True)
        features = [invented_feature(product, key) for key in (50, -5, 0, 9)]
        if product == 'os_open_roads':
            features[0]['name_1'] = 'Cafe\u0301 Lane'
            features[0]['length'] = 1.25
        write_invented_package(path, product, features)
    grant = request['grants'][0]
    grant['fields'] = sorted({field for item in request['inputs'] for field in item['selection']['fields']})
    grant['source_releases'] = sorted({item['envelope']['source_release'] for item in request['inputs']})
    return request


class NativeSqliteEncodingTests(unittest.TestCase):
    def test_native_value_classes_binary64_sign_and_non_nfc_text_remain_distinct(self):
        native = {'null': None, 'integer': 2**63 - 1, 'real': 1.0, 'negative_zero': -0.0,
                  'blob': b'\x00\xff', 'text': 'Cafe\u0301'}
        encoded = intake.encode_native(native)
        self.assertEqual(encoded['encoding'], 'v4.sqlite-cells/1')
        cells = encoded['cells']
        self.assertEqual(cells['real'], {'storage_class': 'real', 'value': '3ff0000000000000'})
        self.assertEqual(cells['negative_zero']['value'], '8000000000000000')
        self.assertEqual(cells['integer']['value'], 2**63 - 1)
        self.assertEqual(bytes.fromhex(cells['blob']['value']), native['blob'])
        self.assertEqual(bytes.fromhex(cells['text']['value']).decode(), native['text'])
        self.assertEqual(c.loads(c.canonical_bytes(encoded), sealed=True), encoded)
        for invalid in (float('inf'), float('nan')):
            with self.subTest(value=invalid), self.assertRaises(V4Error):
                intake.encode_native({'bad': invalid})


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeGeoPackageReaderIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-gpkg-'); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)

    def package(self, product='os_open_usrn', features=None):
        path = self.root / (product + '.gpkg')
        write_invented_package(path, product, features)
        return bare_item(product, path.name), path

    def tables(self, conn):
        conn.execute('CREATE TABLE v4_work.gpkg_source(input_id text,row_number bigint,layer text,feature_id text,fields jsonb)')
        conn.execute('CREATE TABLE v4_work.gpkg_quarantine(input_id text)')
        return {'source': ('v4_work', 'gpkg_source'), 'quarantine': ('v4_work', 'gpkg_quarantine')}

    def test_complete_file_receipt_counts_selected_features_and_preserves_original_bytes(self):
        for product in PRODUCTS:
            item, path = self.package(product)
            before = path.read_bytes(); receipt = {}
            with self.store.connect() as conn:
                records = list(intake.read_member(self.root, item, connection=conn, receipt=receipt))
            self.assertEqual(receipt, {'bytes': len(before), 'records': 1, 'member_sha256': hashlib.sha256(before).hexdigest()})
            self.assertEqual(records[0][2]['feature_id'], '17')
            self.assertEqual(path.read_bytes(), before)

    def test_declared_bytes_digest_and_count_are_never_silently_replaced(self):
        item, _ = self.package()
        for field, wrong in (('bytes', 1), ('member_sha256', '0' * 64), ('records', 2)):
            changed = deepcopy(item); changed['envelope'][field] = wrong; receipt = {}
            with self.subTest(field=field), self.store.connect() as conn:
                with self.assertRaises(V4Error) as caught:
                    list(intake.read_member(self.root, changed, connection=conn, receipt=receipt))
                self.assertEqual(caught.exception.code, 'input_digest_mismatch')
            self.assertEqual(receipt, {})

    def test_empty_selected_layer_has_an_explicit_zero_record_receipt(self):
        item, path = self.package(features=[])
        receipt = {}
        with self.store.connect() as conn:
            self.assertEqual(list(intake.read_member(self.root, item, connection=conn, receipt=receipt)), [])
        self.assertEqual(receipt['records'], 0)
        self.assertEqual(receipt['bytes'], path.stat().st_size)

    def test_same_size_late_mutation_and_sidecar_are_rejected_without_receipt(self):
        for mutation in ('bytes', 'sidecar'):
            path = self.root / 'os_open_usrn.gpkg'
            if path.exists(): path.unlink()
            item, path = self.package(features=[invented_feature('os_open_usrn', key) for key in range(34)])
            receipt = {}
            with self.subTest(mutation=mutation), self.store.connect() as conn:
                with closing(intake.read_member(self.root, item, connection=conn, receipt=receipt)) as records:
                    for _ in range(32): next(records)
                    if mutation == 'bytes':
                        with path.open('r+b') as stream:
                            stream.seek(-1, 2); value = stream.read(1); stream.seek(-1, 2)
                            stream.write(bytes([value[0] ^ 1]))
                    else:
                        path.with_name(path.name + '-wal').write_bytes(b'invented')
                    with self.assertRaises(V4Error) as caught:
                        list(records)
                    self.assertIn(caught.exception.code, ('input_changed_during_read', 'source_not_immutable'))
            self.assertEqual(receipt, {})

    def test_geometry_selects_and_copy_batches_share_one_connection_and_reconcile_both_eofs(self):
        item, _ = self.package(features=[invented_feature('os_open_usrn', key) for key in range(65)])
        with self.store.connect() as conn:
            tables = self.tables(conn)
            intake.materialize(conn, self.root, item, tables)
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.gpkg_source').fetchone()[0], 65)
            intake.validate(conn, self.root, item, tables)
            conn.execute("UPDATE v4_work.gpkg_source SET feature_id='changed' WHERE row_number=65")
            with self.assertRaises(V4Error) as caught:
                intake.validate(conn, self.root, item, tables)
            self.assertEqual(caught.exception.code, 'provenance_broken')

    def test_late_count_mismatch_rolls_back_earlier_successful_copy_batches(self):
        item, _ = self.package(features=[invented_feature('os_open_usrn', key) for key in range(65)])
        item['envelope']['records'] = 66
        with self.store.connect() as conn:
            tables = self.tables(conn)
        with self.assertRaises(V4Error) as caught:
            with self.store.connect() as conn:
                intake.materialize(conn, self.root, item, tables)
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.gpkg_source').fetchone()[0], 0)

    def test_missing_connection_or_symlink_fails_before_decoder_access(self):
        item, path = self.package()
        with patch.object(native_geopackage, 'read_rows', side_effect=AssertionError('must not decode')):
            with self.assertRaises(V4Error) as caught:
                list(intake.read_member(self.root, item, connection=None))
            self.assertEqual(caught.exception.code, 'target_connection_required')
            alias = self.root / 'alias.gpkg'; alias.symlink_to(path)
            item['acquisition']['path'] = alias.name
            with self.store.connect() as conn, self.assertRaises(V4Error) as caught:
                list(intake.read_member(self.root, item, connection=conn))
            self.assertEqual(caught.exception.code, 'source_not_immutable')


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeGeoPackageExecutionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-gpkg-run-'); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        self.request = native_geopackage_request(self.root, fingerprint)
        self.request_path = self.root / 'request.json'; self.request_path.write_text(json.dumps(self.request))
        with self.store.connect() as conn:
            register_grants(conn, self.request)
        with self.store.connect() as conn:
            self.lock = service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
        self.lock_path = self.root / 'lock.json'; service.write_lock(self.lock, self.lock_path)

    def run_intake(self, **kwargs):
        return run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40, through='I', **kwargs)

    def spatial_items(self):
        return [item for item in self.lock['inputs'] if manifest.is_native_geopackage(item)]

    def test_fresh_reuse_and_rebuild_keep_original_feature_identity_and_identical_worker_hashes(self):
        original = {item['role']: (self.root / item['acquisition']['path']).read_bytes() for item in self.spatial_items()}
        first = self.run_intake(workers=1)
        reused = self.run_intake(workers=2)
        rebuilt = self.run_intake(workers=2, rebuild=True)
        for item in self.spatial_items():
            role = 'I:' + item['role']
            nodes = [next(row for row in result['nodes'] if row['role'] == role) for result in (first, reused, rebuilt)]
            self.assertEqual(nodes[1]['decision'], 'verified_reuse')
            self.assertEqual(len({node['semantic_sha256'] for node in nodes}), 1)
            output = nodes[0]['outputs']['source']
            with self.store.connect() as conn:
                rows = conn.execute(sql.SQL('SELECT row_number,layer,feature_id,fields FROM {} ORDER BY row_number').format(
                    sql.Identifier(output['table_schema'], output['table_name']))).fetchall()
            self.assertEqual([row[0] for row in rows], [1, 2, 3, 4])
            self.assertEqual([row[2] for row in rows], ['-5', '0', '9', '50'])
            self.assertEqual({row[1] for row in rows}, {item['envelope']['layer']})
            cells = rows[-1][3]['native']['cells']
            self.assertEqual(cells['geometry']['storage_class'], 'blob')
            if item['envelope']['product'] == 'os_open_roads':
                self.assertEqual(cells['length'], {'storage_class': 'real', 'value': struct.pack('>d', 1.25).hex()})
                self.assertEqual(bytes.fromhex(cells['name_1']['value']).decode(), 'Cafe\u0301 Lane')
                self.assertEqual(rows[-1][3]['typed']['display_name'], 'Caf\u00e9 Lane')
            self.assertEqual((self.root / item['acquisition']['path']).read_bytes(), original[item['role']])
        self.assertEqual(self.lock['current_grant_state'], 'pending')
        plan = service.plan_lock(self.lock_path, environment='lab', root=self.root)
        self.assertFalse(plan['execution_supported']); self.assertIn('native_intake_only', plan['reason_codes'])
        with patch.object(intake, 'read_member', side_effect=AssertionError('must refuse before reads')):
            with self.assertRaises(V4Error) as caught:
                run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40)
        self.assertEqual(caught.exception.code, 'execution_unsupported')

    def test_current_denial_precedes_roster_and_source_access_at_resolution_and_reuse(self):
        self.run_intake()
        denied = deepcopy(self.lock['grants'][0]); denied.update(decision='deny', revision='2')
        with self.store.connect() as conn:
            register_grants(conn, {'grants': [denied]})
        with patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan source roster')), \
                patch.object(intake, 'read_member', side_effect=AssertionError('must not read member')):
            with self.store.connect() as conn, self.assertRaises(V4Error) as caught:
                service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
            self.assertEqual(caught.exception.exit_code, 3)
            with self.assertRaises(V4Error) as caught:
                self.run_intake(workers=2)
            self.assertEqual(caught.exception.exit_code, 3)

    def test_spatial_resolution_requires_explicit_connection_and_current_reviewed_grants(self):
        with patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan source roster')):
            with self.assertRaises(V4Error) as caught:
                service.resolve_lock(self.request_path, environment='lab', root=self.root)
            self.assertEqual(caught.exception.code, 'target_connection_required')
            with self.store.connect() as conn:
                conn.execute('DELETE FROM v4_meta.grant_current')
                with self.assertRaises(V4Error) as caught:
                    service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
                self.assertEqual(caught.exception.code, 'grant_review_required')

    def test_resolution_rejects_autocommit_and_wrong_designated_database_before_source_access(self):
        other_root = self.root / 'other-root'; other_root.mkdir(mode=0o700)
        other_dsn, _ = database(self.lab, other_root)
        with patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan source roster')):
            with registry.connection(self.dsn) as conn:
                conn.autocommit = True
                with self.assertRaises(V4Error) as caught:
                    service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
                self.assertEqual(caught.exception.code, 'target_transaction_required')
            with registry.connection(other_dsn) as conn:
                with self.assertRaises(V4Error) as caught:
                    service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
                self.assertEqual(caught.exception.code, 'target_identity_mismatch')

    def test_first_registration_between_grant_reads_requires_retry_and_retry_blocks_revocation(self):
        grant = self.request['grants'][0]
        with self.store.connect() as conn:
            conn.execute('DELETE FROM v4_meta.grant_current WHERE grant_id=%s', (grant['id'],))
        registered = False

        class RegistrationBetweenReads:
            """Run the real first read, then commit registration in session two."""
            def __init__(proxy, conn):
                proxy.conn = conn

            def __getattr__(proxy, name):
                return getattr(proxy.conn, name)

            def execute(proxy, query, params=None):
                nonlocal registered
                cursor = proxy.conn.execute(query, params)
                if 'FOR SHARE' not in query:
                    return cursor
                rows = cursor.fetchall()
                with psycopg.connect(self.dsn) as writer:
                    register_grants(writer, self.request)
                registered = True

                class LockedRows:
                    def fetchall(self):
                        return rows
                return LockedRows()

        with patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan source roster')), \
                patch.object(intake, 'read_member', side_effect=AssertionError('must not read member')):
            with self.store.connect() as conn, self.assertRaises(V4Error) as caught:
                service.resolve_lock(self.request_path, environment='lab', root=self.root,
                                     connection=RegistrationBetweenReads(conn))
            self.assertEqual(caught.exception.code, 'grant_review_required')
        self.assertTrue(registered)

        revoked = deepcopy(grant); revoked.update(revision='2', decision='revoked')
        original = intake.read_member
        checked = False

        def verify_revocation_blocked(root, item, **kwargs):
            nonlocal checked
            if not checked:
                with psycopg.connect(self.dsn) as writer:
                    writer.execute("SET LOCAL lock_timeout='100ms'")
                    with self.assertRaises(psycopg.errors.LockNotAvailable):
                        register_grants(writer, {'grants': [revoked]})
                    writer.rollback()
                checked = True
            yield from original(root, item, **kwargs)

        with self.store.connect() as conn:
            with patch.object(intake, 'read_member', side_effect=verify_revocation_blocked):
                result = service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
            self.assertEqual(result, self.lock)
            # Repeated IDs from a one-shot iterator must still be checked and locked.
            records = registry.locked_current_grants(conn, (grant['id'] for _ in range(2)))
            self.assertEqual(records[grant['id']], grant)
        self.assertTrue(checked)
        with psycopg.connect(self.dsn) as writer:
            register_grants(writer, {'grants': [revoked]})
        with self.store.connect() as conn:
            self.assertEqual(registry.current_grants(conn)[grant['id']], revoked)

    def test_current_grant_pointer_is_held_stable_while_source_is_read(self):
        original = intake.read_member
        checked = False
        def verify_pointer_lock(root, item, **kwargs):
            nonlocal checked
            if not checked:
                with psycopg.connect(self.dsn, autocommit=True) as writer:
                    writer.execute("SET statement_timeout='100ms'")
                    with self.assertRaises(psycopg.errors.QueryCanceled):
                        writer.execute('UPDATE v4_meta.grant_current SET revision=revision WHERE grant_id=%s',
                                       (item['grant_id'],))
                checked = True
            yield from original(root, item, **kwargs)
        with patch.object(intake, 'read_member', side_effect=verify_pointer_lock), self.store.connect() as conn:
            result = service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
        self.assertTrue(checked); self.assertEqual(result, self.lock)

    def test_exact_source_contract_and_full_gb_grant_are_checked_before_member_access(self):
        for mutation in ('layer', 'member', 'release', 'crs', 'format', 'grant', 'publisher', 'profile'):
            request = deepcopy(self.request)
            item = next(item for item in request['inputs'] if manifest.is_native_geopackage(item))
            if mutation in ('layer', 'member', 'crs', 'format'):
                item['envelope'][mutation] = {'layer': 'road_node', 'member': 'other.gpkg', 'crs': 'EPSG:4326', 'format': 'csv'}[mutation]
            elif mutation == 'release':
                item['parser']['release']['publication_month'] = '2026-11'
                item['envelope']['parser_digest'] = c.canonical_digest(item['parser'])
            elif mutation == 'grant':
                request['grants'][0]['territories'].remove('GB-WLS')
            elif mutation == 'publisher':
                item['envelope']['publisher'] = 'ordnance-survey'
            else:
                request['profile'] = 'gb_open'
            self.request_path.write_text(json.dumps(request))
            with self.subTest(mutation=mutation), patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan')):
                with self.store.connect() as conn, self.assertRaises(V4Error):
                    service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)

    def test_late_materialization_failure_admits_no_partial_node_and_resume_reuses_completed_inputs(self):
        target = self.spatial_items()[-1]
        path = self.root / target['acquisition']['path']; path.unlink()
        write_invented_package(path, target['envelope']['product'],
                               [invented_feature(target['envelope']['product'], key) for key in range(65)])
        with self.store.connect() as conn:
            self.lock = service.resolve_lock(self.request_path, environment='lab', root=self.root, connection=conn)
        self.lock_path = self.root / 'late-lock.json'; service.write_lock(self.lock, self.lock_path)
        original = intake.read_member
        reads = 0
        def fail_at_materialization_eof(root, item, **kwargs):
            nonlocal reads
            if item['role'] == target['role']:
                reads += 1
            yield from original(root, item, **kwargs)
            if item['role'] == target['role'] and reads == 2:
                raise V4Error('input_changed_during_read', 'Invented late source change.', 'Restore immutable input.')
        with patch.object(intake, 'read_member', side_effect=fail_at_materialization_eof):
            with self.assertRaises(V4Error) as caught:
                self.run_intake(workers=1)
        self.assertEqual(caught.exception.code, 'input_changed_during_read')
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("""SELECT count(*) FROM v4_meta.materialization m
                JOIN v4_meta.node n USING(node_key) WHERE n.manifest->>'stage'='I'
                AND n.manifest->'dependencies'->0->>'role'=%s""", (target['role'],)).fetchone()[0], 0)
            run_id = str(conn.execute('SELECT run_id FROM v4_meta.run').fetchone()[0])
        resumed = self.run_intake(workers=2, resume=run_id)
        self.assertEqual(resumed['status'], 'complete')
        self.assertTrue(any(row['decision'] == 'verified_reuse' for row in resumed['nodes']))

    def test_corrupted_completed_native_output_is_rejected_on_warm_reuse(self):
        result = self.run_intake()
        role = 'I:' + self.spatial_items()[0]['role']
        node = next(row for row in result['nodes'] if row['role'] == role)
        output = node['outputs']['source']
        table = sql.Identifier(output['table_schema'], output['table_name'])
        with self.store.connect() as conn:
            # Simulate storage damage in this owned test database; ordinary
            # writes are correctly blocked by the immutable-evidence trigger.
            conn.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER USER').format(table))
            conn.execute(sql.SQL("UPDATE {} SET fields=jsonb_set(fields,'{{native,encoding}}','\"corrupt\"') WHERE row_number=4").format(
                table))
            conn.execute(sql.SQL('ALTER TABLE {} ENABLE TRIGGER USER').format(table))
        with self.assertRaises(V4Error) as caught:
            self.run_intake(workers=2)
        self.assertEqual(caught.exception.exit_code, 4)
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident WHERE node_key=%s',
                                          (node['node_key'],)).fetchone()[0], 1)

    def test_cli_lock_uses_the_explicit_designated_database_and_keeps_pending_state(self):
        output = self.root / 'cli-lock.json'
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            code = cli.main(['lock', '--environment', 'lab', '--root', str(self.root), '--spec', str(self.request_path),
                             '--out', str(output)], dsn=self.dsn)
        self.assertEqual(code, 0, stdout.getvalue())
        self.assertEqual(c.loads(output.read_bytes(), sealed=True), self.lock)


if __name__ == '__main__':
    unittest.main()
