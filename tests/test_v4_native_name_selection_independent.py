"""Independent checks of native label selection and its closed execution boundary."""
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
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import canonical, manifest, native_names_intake, service
from pipeline.v4.adapters import native_names
from pipeline.v4.engines import names, postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.errors import V4Error
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import make_request
from pipeline.v4.planner import build_plan
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_names import header_bytes, record, tile_bytes
from test_v4_native_names_intake import native_names_request
from v4_m2_store_fixture import database, register_grants


class NativeNameSelectionIndependentTests(unittest.TestCase):
    def test_supplier_language_translation_preserves_cells_and_never_infers_english(self):
        for supplied, expected in (('', 'und'), ('eng', 'en'), ('cym', 'cy'), ('gla', 'gd')):
            original = record(NAME1_LANG=supplied, NAME2='Other Label', NAME2_LANG=supplied)
            with self.subTest(supplied=supplied):
                before = deepcopy(original)
                typed = native_names.parse_row(original)
                self.assertEqual(original, before)
                self.assertEqual((typed['name_language'], typed['alternative_language']), (expected, expected))
        self.assertIsNone(native_names.parse_row(record())['alternative_language'])
        for tag in ('en', 'cy', 'gd', 'und', 'ENG', 'fra', ' eng '):
            with self.subTest(unsupported=tag), self.assertRaises(V4Error):
                native_names.parse_row(record(NAME1_LANG=tag))

    def test_preferences_choose_only_a_supplied_slot_including_unknown_and_same_language(self):
        cases = [
            ('cy', 'en', ['en', 'cy'], 'alternative'),
            ('cy', 'en', ['gd', 'cy', 'en'], 'primary'),
            ('und', 'en', ['und', 'en'], 'primary'),
            ('en', 'und', ['und', 'en'], 'alternative'),
            ('gd', 'cy', ['en'], 'primary'),
            ('cy', 'cy', ['cy'], 'primary'),
            ('und', 'und', ['en'], 'primary'),
            ('gd', None, ['en', 'cy'], 'primary'),
        ]
        for primary, alternative, preferences, slot in cases:
            typed = {'display_name': 'Primary Lane', 'name_language': primary,
                     'alternative_name': 'Other Lane' if alternative else None, 'alternative_language': alternative}
            with self.subTest(primary=primary, alternative=alternative, preferences=preferences):
                before = deepcopy(typed)
                facts, selected = names.select_native_name(typed, preferences)
                self.assertEqual(selected['slot'], slot)
                self.assertEqual(selected['display_name'], 'Primary Lane' if slot == 'primary' else 'Other Lane')
                self.assertEqual(facts['language_preferences'], preferences)
                self.assertEqual(facts['selected_slot'], slot)
                self.assertEqual(typed, before)

    def test_usable_welsh_label_survives_english_route_alternative(self):
        typed = native_names.parse_row(record(NAME1='Stryd Fawr', NAME1_LANG='cym',
                                             NAME2='A123', NAME2_LANG='eng'))
        for preferences in (['en', 'cy'], ['cy', 'en']):
            facts, selected = names.select_native_name(typed, preferences)
            self.assertEqual(selected['display_name'], 'Stryd Fawr')
            self.assertEqual(len(facts['slots']), 2)
        route = native_names.parse_row(record(NAME1='A123', NAME1_LANG='cym',
                                             NAME2='B456', NAME2_LANG='eng'))
        self.assertFalse(names.plausible(names.select_native_name(route, ['en'])[1]['display_name']))

    def test_invalid_preferences_are_safe_errors_and_input_restrictions_remain_sorted_sets(self):
        for invalid in (None, {}, (), 'en', [True], [0], [[]], [{}], [], ['en', 'en'], ['en', 'eng']):
            config = manifest.default_config()
            config['N']['parameters']['languages'] = invalid
            with self.subTest(invalid=invalid), self.assertRaises(V4Error):
                manifest.validate_config(config)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate_fixture(root)
            fingerprint = {'postgres_version_num': 180002, 'postgis_full_version': 'unit-test-only',
                           'server_encoding': 'UTF8', 'lc_collate': 'C', 'lc_ctype': 'C'}
            request = make_request(root, engine_fingerprint=fingerprint)
            item = next(item for item in request['inputs'] if item['envelope']['product'] == 'os_open_names')
            item['selection']['languages'] = ['cy', 'en']
            item['envelope']['selection_digest'] = canonical.canonical_digest(item['selection'])
            manifest.validate_input(deepcopy(item), resolved=False)
            item['selection']['languages'].reverse()
            item['envelope']['selection_digest'] = canonical.canonical_digest(item['selection'])
            with self.assertRaises(V4Error):
                manifest.validate_input(item, resolved=False)

    def test_language_order_changes_only_the_naming_dependency_closure_and_remains_nonexecutable(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate_fixture(root)
            fingerprint = {'postgres_version_num': 180002, 'postgis_full_version': 'unit-test-only',
                           'server_encoding': 'UTF8', 'lc_collate': 'C', 'lc_ctype': 'C'}
            request = make_request(root, engine_fingerprint=fingerprint)
            path = root / 'request.json'
            path.write_text(json.dumps(request))
            original = service.resolve_lock(path, environment='lab', root=root)
            manifest.validate_execution(original, environment='lab', engine_fingerprint=fingerprint)
            plans = []
            for preferences in (['cy', 'en'], ['en', 'cy']):
                request['config']['N']['parameters']['languages'] = preferences
                request['transforms'] = manifest.executable_transforms(request['config'], fingerprint)
                path.write_text(json.dumps(request))
                lock = service.resolve_lock(path, environment='lab', root=root)
                plans.append({node['role']: node['node_key'] for node in build_plan(lock, environment='lab')['nodes']})
                with self.assertRaises(V4Error) as caught:
                    manifest.validate_execution(lock, environment='lab', engine_fingerprint=fingerprint, through='I')
                self.assertEqual(caught.exception.code, 'unsupported_policy')
            changed = {role for role in plans[0] if plans[0][role] != plans[1][role]}
            self.assertEqual(changed, {'P', 'N', 'E', 'S', 'R', 'L'})
            # A native adapter revision must not leak into the fixture parser's identity.
            fixture = manifest.fixture_parser_descriptor('os_open_names')
            self.assertNotIn(manifest.MODULE_PREFIX + 'adapters/native_names.py', {row['module'] for row in fixture['code']})
            parser = manifest.native_names_parser_descriptor(hashlib.sha256(header_bytes()).hexdigest())
            digest = manifest.semantic_module_digest
            def changed_native(identifier):
                return 'f' * 64 if identifier.endswith('/adapters/native_names.py') else digest(identifier)
            with patch.object(manifest, 'semantic_module_digest', side_effect=changed_native):
                self.assertNotEqual(parser, manifest.native_names_parser_descriptor(hashlib.sha256(header_bytes()).hexdigest()))
                self.assertEqual(fixture, manifest.fixture_parser_descriptor('os_open_names'))
            before = manifest.executable_transforms(manifest.executable_config(), fingerprint)
            with patch.object(manifest, 'semantic_module_digest', side_effect=lambda identifier:
                              'f' * 64 if identifier.endswith('/engines/names.py') else digest(identifier)):
                after = manifest.executable_transforms(manifest.executable_config(), fingerprint)
            self.assertEqual({stage for stage in before if before[stage] != after[stage]}, {'N'})


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeNameClaimsIndependentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def test_explicit_alias_pair_and_single_label_witness_form_one_claim(self):
        # This explicitly bounded I/N component resolves the full mandatory roster
        # but admits only one invented tile, plus fixture USRN/LIDS inputs.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            dsn, target = database(self.lab, root)
            store = PostgresStore(dsn, target)
            with store.connect() as conn:
                request = native_names_request(root, engine_fingerprint(conn))
            item = next(item for item in request['inputs'] if manifest.is_native_names(item))
            source_rows = [record(NAME1='Primary Road', NAME1_LANG='eng', NAME2='Different Road', NAME2_LANG='eng'),
                           record(NAME1='Different Road', NAME1_LANG='eng')]
            source_rows.append(deepcopy(source_rows[0]))
            path = root / item['acquisition']['path']
            path.write_bytes(tile_bytes(source_rows))
            original_bytes = path.read_bytes()
            link = next(item for item in request['inputs'] if item['envelope']['product'] == 'lids_10')
            (root / link['acquisition']['path']).write_text('IDENTIFIER_1,IDENTIFIER_2\nosgb1000000000000001,101\n')
            for key in ('bytes', 'records', 'member_sha256'):
                link['envelope'][key] = None
            spec = root / 'request.json'
            denied = deepcopy(request)
            denied['grants'][0]['purposes']['derivation'] = False
            spec.write_text(json.dumps(denied))
            with patch.object(manifest, 'audit_member', side_effect=AssertionError('denied grant reached source bytes')):
                with self.assertRaises(V4Error) as caught:
                    service.resolve_lock(spec, environment='lab', root=root)
            self.assertEqual(caught.exception.code, 'grant_scope_mismatch')
            spec.write_text(json.dumps(request))
            lock = service.resolve_lock(spec, environment='lab', root=root)
            selected = next(value for value in lock['inputs'] if value['role'] == item['role'])
            with store.connect() as conn:
                register_grants(conn, lock)
                store.authorize(conn, lock)
                parents = {}
                for index, value in enumerate(value for value in lock['inputs'] if value['role'] == item['role']
                                              or value['envelope']['product'] in ('lids_10', 'os_open_usrn')):
                    tables = {role: ('v4_work', f'independent_name_i_{index}_{role}')
                              for role in relation_bundle()['stage_outputs']['I']}
                    postgres.materialize(conn, node={'stage': 'I', 'role': 'I:' + value['role']}, lock=lock,
                                         root=root, tables=tables, parents={})
                    if value['role'] == item['role']:
                        grant = next(grant for grant in lock['grants'] if grant['id'] == value['grant_id'])
                        native_names_intake.validate(conn, root, value, tables, scope=lock['scope'], grant=grant)
                    parents['I:' + value['role']] = tables
                tables = {role: ('v4_work', 'independent_name_n_' + role)
                          for role in relation_bundle()['stage_outputs']['N']}
                postgres.materialize(conn, node={'stage': 'N', 'role': 'N'}, lock=lock,
                                     root=root, tables=tables, parents=parents)
                result = {role: rows(conn, ref) for role, ref in tables.items()}
            self.assertEqual({row['display_name'] for row in result['street_name']}, {'Primary Road'})
            self.assertEqual(len(result['street_name']), 1)
            claims = [row for row in result['evidence'] if row['method'] == 'whole_road_name/1']
            paired = next(row for row in claims if len(row['facts']['name_selection']['slots']) == 2)
            self.assertEqual(paired['grant_digests'], [canonical.canonical_digest(lock['grants'][0])])
            self.assertEqual(paired['facts']['name_selection']['selected_slot'], 'primary')
            self.assertEqual(len([parent for parent in paired['parents'] if parent['role'] == 'whole_road_name']), 3)
            self.assertTrue(all(row['status'] is None and row['valid_from'] is None and row['valid_until'] is None
                                and row['quality'] == {'eligible_name': True, 'paired_name_key': 'PRIMARY ROAD'}
                                for row in result['street_name']))
            self.assertEqual(len([row for row in result['evidence'] if row['input_id'] == selected['input_id']]), 3)
            self.assertEqual(path.read_bytes(), original_bytes)
