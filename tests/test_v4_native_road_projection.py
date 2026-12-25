"""Admitted native roads retain validated geometry and original name evidence."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import service
from pipeline.v4.engines import names, postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.executor import run_lock
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_m3_geopackage_independent import (
    geopackage_geometry, invented_feature, wkb_line, write_invented_package,
)
from test_v4_native_geopackage_intake import native_geopackage_request
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeRoadProjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def test_native_line_byte_orders_retain_exact_geometry_without_second_decode(self):
        for geometry in (wkb_line(), wkb_line(endian='>')):
            with self.subTest(geometry=geometry[:9].hex()), tempfile.TemporaryDirectory(prefix='v4-native-roads-') as temporary:
                root = Path(temporary).resolve()
                dsn, target = database(self.lab, root)
                store = PostgresStore(dsn, target)
                with store.connect() as conn:
                    request = native_geopackage_request(root, engine_fingerprint(conn))
                item = next(item for item in request['inputs'] if item['envelope']['product'] == 'os_open_roads')
                path = root / item['acquisition']['path']
                features = []
                for key, label in enumerate((None, 'A987', 'Cafe\u0301 Lane')):
                    feature = invented_feature('os_open_roads', key, geopackage_geometry(geometry))
                    feature.update(id=f'11111111-2222-3333-4444-{key:012d}', name_1=label,
                                   name_1_lang=None if label is None else 'cym')
                    features.append(feature)
                path.unlink()  # Replace this freshly generated, invented fixture only.
                write_invented_package(path, 'os_open_roads', features)
                before = hashlib.sha256(path.read_bytes()).hexdigest()
                spec = root / 'request.json'; spec.write_text(json.dumps(request))
                with store.connect() as conn:
                    register_grants(conn, request)
                with store.connect() as conn:
                    lock = service.resolve_lock(spec, environment='lab', root=root, connection=conn)
                lock_path = root / 'lock.json'; service.write_lock(lock, lock_path)
                admitted = run_lock(dsn, target, lock_path, checkout='a' * 40, through='I')
                parents = {node['role']: {role: (value['table_schema'], value['table_name'])
                           for role, value in node['outputs'].items()}
                           for node in admitted['nodes'] if node['role'].startswith('I:os_open_roads.')}
                tables = {role: ('v4_work', 'road_projection_' + role)
                          for role in relation_bundle()['stage_outputs']['N']}
                original_query = names.query
                def no_geometry_decode(conn, statement, params=None):
                    rendered = statement if isinstance(statement, str) else statement.as_string(conn)
                    self.assertNotIn('st_geomfrom', rendered.lower())
                    self.assertNotIn('st_isvalid', rendered.lower())
                    return original_query(conn, statement, params)
                with store.connect() as conn, patch.object(names, 'query', side_effect=no_geometry_decode):
                    source = rows(conn, next(iter(parents.values()))['source'])
                    postgres.materialize(conn, node={'stage': 'N', 'role': 'N'}, lock=lock,
                                         root=root, tables=tables, parents=parents)
                    result = {role: rows(conn, ref) for role, ref in tables.items()}
                projected = sorted(result['road_segment'], key=lambda row: row['segment_id'])
                self.assertEqual(len(projected), 3)
                self.assertEqual([row['display_name'] for row in projected], [None, 'A987', 'Café Lane'])
                self.assertEqual([row['name_key'] for row in projected], [None, 'A987', 'CAFÉ LANE'])
                self.assertEqual([row['quality']['eligible_name'] for row in projected], [False, False, True])
                expected_geometry = {row['fields']['typed']['segment_id']: row['fields']['typed']['geometry_ewkb'] for row in source}
                self.assertEqual({row['segment_id']: row['geometry_ewkb'] for row in projected}, expected_geometry)
                self.assertTrue(all(row['whole_road_toid'] == 'osgb2222222222222222' for row in projected))
                source_evidence = [row for row in result['evidence'] if row['input_id'] is not None]
                self.assertEqual(len(source_evidence), 3)
                self.assertTrue(all(row['facts']['fields']['typed']['numbered_road_toid'] == 'osgb1111111111111111' for row in source_evidence))
                self.assertTrue(all(row['facts']['fields']['typed']['alternative_language'] == 'eng' for row in source_evidence))
                original_name = next(row['facts']['fields']['native']['cells']['name_1']['value']
                                     for row in source_evidence if row['facts']['fields']['typed']['display_name'] == 'Café Lane')
                self.assertEqual(bytes.fromhex(original_name).decode(), 'Cafe\u0301 Lane')
                self.assertEqual(len(result['parent']), 3)
                self.assertEqual(result['street_name'], [])
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)
