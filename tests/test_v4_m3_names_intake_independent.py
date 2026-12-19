"""Independent native Names intake boundaries using only invented source rows."""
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
from pipeline.v4 import canonical, manifest, native_names_intake, service
from pipeline.v4.engines.common import create_tables
from pipeline.v4.errors import V4Error
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_names import header_bytes, record, tile_bytes
from test_v4_native_names_intake import native_names_request
from v4_m2_store_fixture import database


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IndependentNamesIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-quinn-names-intake-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            self.request = native_names_request(self.root, engine_fingerprint(conn))
        self.request_path = self.root / 'request.json'

    @staticmethod
    def item(value):
        return next(item for item in value['inputs'] if manifest.is_native_names(item))

    def resolve(self, request=None):
        self.request_path.write_text(json.dumps(request or self.request))
        return service.resolve_lock(self.request_path, environment='lab', root=self.root)

    def assert_cursors_closed(self, conn):
        self.assertEqual(conn.execute("SELECT count(*) FROM pg_cursors WHERE name IN "
                                      "('v4_native_names_source','v4_native_names_quarantine')").fetchone()[0], 0)

    def test_resource_roster_and_header_member_declarations_fail_before_source_reads(self):
        for mutation in ('missing_resource', 'duplicate_resource', 'reordered_resources',
                         'wrong_resource_digest', 'invented_header_member'):
            request = deepcopy(self.request)
            item = self.item(request)
            parser = item['parser']
            if mutation == 'missing_resource':
                parser['resources'].pop()
            elif mutation == 'duplicate_resource':
                parser['resources'][1] = deepcopy(parser['resources'][0])
            elif mutation == 'reordered_resources':
                parser['resources'].reverse()
            elif mutation == 'wrong_resource_digest':
                parser['resources'][0]['sha256'] = '0' * 64
            else:
                parser['header_member'] = 'Doc/invented_header.csv'
            item['envelope']['parser_digest'] = canonical.canonical_digest(parser)
            with self.subTest(mutation=mutation), patch.object(
                    manifest, 'audit_member', side_effect=AssertionError('invalid parser reached source bytes')):
                with self.assertRaises(V4Error) as raised:
                    self.resolve(request)
                self.assertEqual(raised.exception.code, 'schema_mismatch')

    def test_header_replacement_with_identical_bytes_is_detected_before_receipt(self):
        lock = self.resolve()
        item = self.item(lock)
        header = self.root / item['acquisition']['header_path']
        before = header.stat()
        receipt = {}
        reader = native_names_intake.read_member(self.root, item, receipt=receipt)
        self.assertEqual(next(reader)[0], 1)
        replacement = self.root / 'replacement-header.csv'
        replacement.write_bytes(header.read_bytes())
        os.utime(replacement, ns=(before.st_atime_ns, before.st_mtime_ns))
        replacement.replace(header)
        self.assertNotEqual(before.st_ino, header.stat().st_ino)
        with self.assertRaises(V4Error) as raised:
            list(reader)
        self.assertEqual(raised.exception.code, 'input_changed_during_read')
        self.assertEqual(receipt, {})
        self.assertEqual(len(list(native_names_intake.read_member(self.root, item))), 3)

    def test_rebound_invalid_header_is_rejected_without_opening_tile(self):
        item = deepcopy(self.item(self.request))
        header = self.root / item['acquisition']['header_path']
        tile = self.root / item['acquisition']['path']
        original_open = Path.open
        def no_tile_open(path, *args, **kwargs):
            if path == tile:
                raise AssertionError('invalid header reached tile content')
            return original_open(path, *args, **kwargs)
        for body in (header_bytes().removeprefix(b'\xef\xbb\xbf'),
                     header_bytes().replace(b'NAME1,', b'UNREVIEWED_NAME,'),
                     header_bytes() + b'\n', header_bytes() + b'x' * 4097):
            header.write_bytes(body)
            item['parser'] = manifest.native_names_parser_descriptor(hashlib.sha256(body).hexdigest())
            receipt = {}
            with self.subTest(size=len(body)), patch.object(Path, 'open', no_tile_open):
                with self.assertRaises(V4Error):
                    list(native_names_intake.read_member(self.root, item, receipt=receipt))
            self.assertEqual(receipt, {})

    def test_multilingual_source_cells_and_logical_coordinates_survive_copy(self):
        item = self.item(self.request)
        first = record(NAME1='Heol "Dw\u0302r",\nO’Brien', NAME1_LANG='cym',
                       NAME2='Water Road', NAME2_LANG='eng', COUNTRY='Wales',
                       COUNTRY_URI='http://example.invalid/country/wales')
        excluded = record(ID='private-excluded-id', NAME1='private-excluded-name',
                          POSTCODE_DISTRICT='BT1', COUNTRY='private-excluded-country')
        section = record(ID='ID_12345678-1234-1234-1234-123456789abc',
                         LOCAL_TYPE='Section Of Named Road',
                         RELATED_SPATIAL_OBJECT=first['ID'], NAME1='Segment name',
                         NAME1_LANG='', NAME2='', NAME2_LANG='')
        (self.root / item['acquisition']['path']).write_bytes(tile_bytes([first, excluded, section, first]))
        self.request['scope']['territories'] = sorted(set(self.request['scope']['territories']) | {'GB-WLS'})
        lock = self.resolve()
        item = self.item(lock)
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        with self.store.connect() as conn:
            create_tables(conn, tables)
            native_names_intake.materialize(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            native_names_intake.validate(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            rows = conn.execute('SELECT row_number,fields FROM v4_work.names_source ORDER BY row_number').fetchall()
            self.assertEqual([row[0] for row in rows], [1, 3, 4])
            self.assertEqual([row[1]['native'] for row in rows], [first, section, first])
            self.assertEqual(rows[0][1]['typed']['display_name'], first['NAME1'])
            self.assertEqual(rows[0][1]['typed']['alternative_language'], 'en')
            self.assertEqual(rows[0][1]['typed']['name_language'], 'cy')
            self.assertEqual(rows[1][1]['typed']['whole_road_toid'], first['ID'])
            self.assertEqual(rows[1][1]['typed']['name_language'], 'und')
            self.assertNotIn('usrn', rows[1][1]['typed'])
            exclusions = conn.execute('SELECT * FROM v4_work.names_quarantine').fetchall()
            self.assertEqual(exclusions, [(item['input_id'], 'row:2', 'territory_excluded', 'excluded', 1, None)])
            self.assertNotIn('private-excluded', repr(rows) + repr(exclusions))
            self.assert_cursors_closed(conn)

    def test_country_scope_recheck_closes_cursors_and_valid_retry_succeeds(self):
        item = self.item(self.request)
        welsh = record(COUNTRY='Wales', COUNTRY_URI='http://example.invalid/country/wales')
        (self.root / item['acquisition']['path']).write_bytes(tile_bytes([record(), welsh]))
        self.request['scope']['territories'] = sorted(set(self.request['scope']['territories']) | {'GB-WLS'})
        lock = self.resolve()
        item = self.item(lock)
        scope, grant = lock['scope'], lock['grants'][0]
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        with self.store.connect() as conn:
            create_tables(conn, tables)
            native_names_intake.materialize(conn, self.root, item, tables, scope=scope, grant=grant)
            for restricted in ('scope', 'grant'):
                narrowed_scope, narrowed_grant = deepcopy(scope), deepcopy(grant)
                target = narrowed_scope if restricted == 'scope' else narrowed_grant
                target['territories'].remove('GB-WLS')
                with self.subTest(restricted=restricted), self.assertRaises(V4Error) as raised:
                    native_names_intake.validate(conn, self.root, item, tables,
                                                scope=narrowed_scope, grant=narrowed_grant)
                self.assertEqual(raised.exception.code, 'grant_scope_mismatch')
                self.assert_cursors_closed(conn)
                native_names_intake.validate(conn, self.root, item, tables, scope=scope, grant=grant)


if __name__ == '__main__':
    unittest.main()
