"""Lead-review regressions for native spatial admission, using invented packages."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import canonical, manifest, native_geopackage_intake as intake, service
from pipeline.v4.errors import V4Error
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_m3_geopackage_independent import invented_feature, write_invented_package
from test_v4_native_geopackage_intake import bare_item, native_geopackage_request
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class GeoPackageAdmissionReviewTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='v4-spatial-review-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)

    def tables(self, conn):
        from pipeline.v4.engines.common import create_tables
        tables = {'source': ('v4_work', 'review_source'), 'quarantine': ('v4_work', 'review_quarantine')}
        create_tables(conn, tables)
        return tables

    def test_malformed_geometry_after_completed_copy_batch_rolls_back_all_rows(self):
        product = 'os_open_usrn'
        rows = [invented_feature(product, key) for key in range(33)]
        rows[-1]['geometry'] = b'not-a-geopackage-geometry'
        path = write_invented_package(self.root / 'late.gpkg', product, rows)
        item = bare_item(product, path.name)
        with self.store.connect() as conn:
            tables = self.tables(conn)
        copied = []
        original = intake.source_row
        def observed_source(item, record):
            copied.append(record[0])
            return original(item, record)
        with patch.object(intake, 'source_row', side_effect=observed_source):
            with self.assertRaises(V4Error) as caught:
                with self.store.connect() as conn:
                    intake.materialize(conn, self.root, item, tables)
                    self.fail('Malformed final geometry must prevent successful EOF')
        self.assertEqual(caught.exception.code, 'geometry_invalid')
        self.assertEqual(copied, list(range(1, 33)))
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.review_source').fetchone()[0], 0)

    def test_changes_outside_selected_layer_invalidate_full_file_before_decoding(self):
        product = 'os_open_roads'
        path = write_invented_package(self.root / 'roads.gpkg', product)
        item = bare_item(product, path.name)
        item['envelope']['member_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        with closing(sqlite3.connect(path)) as conn, conn:
            conn.execute("UPDATE gpkg_contents SET description='changed unrelated layer' WHERE table_name='road_node'")
            self.assertEqual(conn.execute('SELECT changes()').fetchone()[0], 1)
        with patch.object(intake.native_geopackage, 'read_rows', side_effect=AssertionError('must not decode')):
            with self.store.connect() as conn, self.assertRaises(V4Error) as caught:
                list(intake.read_member(self.root, item, connection=conn))
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')

    def test_extreme_feature_keys_and_original_native_cells_survive_postgres(self):
        product = 'os_open_roads'
        rows = [invented_feature(product, key) for key in (2**63 - 1, -(2**63))]
        rows[0].update(name_1='Cafe\u0301 Lane', length=1.25, name_2=None)
        path = write_invented_package(self.root / 'keys.gpkg', product, rows)
        item = bare_item(product, path.name)
        with self.store.connect() as conn:
            tables = self.tables(conn)
            intake.materialize(conn, self.root, item, tables)
            intake.validate(conn, self.root, item, tables)
            result = conn.execute('SELECT row_number,feature_id,fields FROM v4_work.review_source ORDER BY row_number').fetchall()
        self.assertEqual([(row[0], row[1]) for row in result], [(1, str(-(2**63))), (2, str(2**63 - 1))])
        cells = result[1][2]['native']['cells']
        self.assertEqual(cells['fid'], {'storage_class': 'integer', 'value': 2**63 - 1})
        self.assertEqual(cells['length'], {'storage_class': 'real', 'value': '3ff4000000000000'})
        self.assertEqual(cells['name_2'], {'storage_class': 'null', 'value': None})
        self.assertEqual(bytes.fromhex(cells['name_1']['value']).decode(), rows[0]['name_1'])
        self.assertEqual(bytes.fromhex(cells['geometry']['value']), rows[0]['geometry'])

    def test_extra_or_missing_stored_rows_close_cursor_and_allow_revalidation(self):
        path = write_invented_package(self.root / 'rows.gpkg')
        item = bare_item('os_open_usrn', path.name)
        with self.store.connect() as conn:
            tables = self.tables(conn)
            intake.materialize(conn, self.root, item, tables)
            for mutation in ('extra', 'missing'):
                conn.execute('SAVEPOINT altered')
                if mutation == 'extra':
                    conn.execute('INSERT INTO v4_work.review_source SELECT input_id,2,layer,feature_id,fields FROM v4_work.review_source')
                else:
                    conn.execute('DELETE FROM v4_work.review_source')
                with self.subTest(mutation=mutation), self.assertRaises(V4Error) as caught:
                    intake.validate(conn, self.root, item, tables)
                self.assertEqual(caught.exception.code, 'provenance_broken')
                self.assertEqual(conn.execute("SELECT count(*) FROM pg_cursors WHERE name='v4_native_geopackage_source'").fetchone()[0], 0)
                conn.execute('ROLLBACK TO SAVEPOINT altered')
                intake.validate(conn, self.root, item, tables)
                conn.execute('RELEASE SAVEPOINT altered')

    def request(self):
        with self.store.connect() as conn:
            request = native_geopackage_request(self.root, engine_fingerprint(conn))
            register_grants(conn, request)
        path = self.root / 'request.json'
        path.write_text(json.dumps(request))
        return request, path

    def test_native_encoding_and_mapping_changes_fail_before_source_roster_access(self):
        request, path = self.request()
        for mutation in ('encoding', 'cell_type', 'parser_encoding'):
            altered = deepcopy(request)
            item = next(item for item in altered['inputs'] if manifest.is_native_geopackage(item))
            if mutation == 'encoding':
                item['envelope']['encoding'] = 'utf-8'
            elif mutation == 'cell_type':
                item['mapping']['columns'][0]['type'] = 'text'
                item['envelope']['mapping_digest'] = canonical.canonical_digest(item['mapping'])
            else:
                item['parser']['native_encoding'] = 'invented/2'
                item['envelope']['parser_digest'] = canonical.canonical_digest(item['parser'])
            path.write_text(json.dumps(altered))
            with self.subTest(mutation=mutation), patch.object(manifest, 'check_roster', side_effect=AssertionError('must not scan')):
                with self.store.connect() as conn, self.assertRaises(V4Error):
                    service.resolve_lock(path, environment='lab', root=self.root, connection=conn)

    @unittest.skipUnless(os.environ.get('V4_INSTALLED_CLI'), 'requires fresh installed CLI acceptance')
    def test_installed_spatial_lock_ingest_and_reuse_keep_exact_receipts(self):
        request, path = self.request()
        env = {key: value for key, value in os.environ.items() if not key.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
        env['PIPELINE_DSN'] = self.dsn
        lock_path = self.root / 'installed-lock.json'
        def run(command, *args):
            result = subprocess.run([os.environ['V4_INSTALLED_CLI'], 'v4', command, '--environment', 'lab',
                '--root', str(self.root), *args], cwd=self.root, env=env, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return json.loads(result.stdout)['result']
        run('lock', '--spec', str(path), '--out', str(lock_path))
        args = ('--lock', str(lock_path), '--checkout', 'a' * 40)
        first = run('ingest', *args, '--workers', '1')
        second = run('ingest', *args, '--workers', '2')
        def receipts(result):
            return {row['role']: tuple(row[key] for key in ('node_key', 'semantic_sha256', 'lineage_sha256', 'physical_sha256'))
                    for row in result['nodes'] if row['stage'] == 'I'}
        self.assertEqual(receipts(first), receipts(second))
        self.assertTrue(all(row['decision'] == 'verified_reuse' for row in second['nodes'] if row['stage'] == 'I'))

