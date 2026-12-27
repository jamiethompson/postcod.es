"""Bounded native Names selection using reconciled I source relations."""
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
from pipeline.v4.engines import names, postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.errors import V4Error
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_names import record, tile_bytes
from test_v4_native_names_intake import native_names_request
from v4_m2_store_fixture import database, register_grants


class DisplayLanguageConfigTests(unittest.TestCase):
    def test_ordered_preferences_change_config_identity_and_duplicates_or_unknown_tags_fail(self):
        config = manifest.default_config()
        first = deepcopy(config); first['N']['parameters']['languages'] = ['cy', 'en', 'und']
        second = deepcopy(config); second['N']['parameters']['languages'] = ['en', 'cy', 'und']
        manifest.validate_config(first); manifest.validate_config(second)
        self.assertNotEqual(canonical.canonical_digest(first), canonical.canonical_digest(second))
        for bad in ([], ['en', 'en'], ['eng'], ['fr'], 'en', [None], [['en']]):
            candidate = deepcopy(config); candidate['N']['parameters']['languages'] = bad
            with self.subTest(bad=bad), self.assertRaises(V4Error):
                manifest.validate_config(candidate)

    def test_primary_breaks_language_ties_and_fallback_preserves_unknown_language(self):
        typed = {'display_name': 'Primary Lane', 'name_language': 'und',
                 'alternative_name': 'Alternative Lane', 'alternative_language': 'und'}
        for preferences in (['und'], ['en', 'cy']):
            facts, selected = names.select_native_name(typed, preferences)
            self.assertEqual(selected['slot'], 'primary')
            self.assertEqual(selected['language'], 'und')
            self.assertEqual(len(facts['slots']), 2)
        typed['alternative_name'] = None
        typed['alternative_language'] = None
        facts, selected = names.select_native_name(typed, ['en'])
        self.assertEqual(len(facts['slots']), 1)
        self.assertEqual(selected['language'], 'und')
        typed['alternative_name'] = 'Alternative Lane'
        typed['alternative_language'] = 'gd'
        facts, selected = names.select_native_name(typed, ['gd', 'und'])
        self.assertEqual(selected['slot'], 'alternative')
        self.assertEqual(facts['language_preferences'], ['gd', 'und'])


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeNameProjectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def test_alias_slots_language_order_unknown_language_and_independent_names_remain_traceable(self):
        with tempfile.TemporaryDirectory(prefix='v4-native-name-projection-') as temporary:
            root = Path(temporary).resolve()
            dsn, target = database(self.lab, root)
            store = PostgresStore(dsn, target)
            with store.connect() as conn:
                request = native_names_request(root, engine_fingerprint(conn))
            # Explicit invented linkage matches the existing fixture's USRN 101.
            toid = 'osgb1000000000000001'
            selected = next(item for item in request['inputs'] if manifest.is_native_names(item))
            native_rows = [
                record(NAME1='Heol Dŵr', NAME1_LANG='cym', NAME2='Water Road', NAME2_LANG='eng'),
                record(NAME1='Water Road', NAME1_LANG='eng', NAME2='Heol Dŵr', NAME2_LANG='cym'),
                record(NAME1='Unknown Lane'),
                record(NAME1='Sràid Ùr', NAME1_LANG='gla'),
                record(NAME1='A999', LOCAL_TYPE='Numbered Road'),
                record(ID='ID_12345678-1234-1234-1234-123456789abc', LOCAL_TYPE='Section Of Named Road',
                       NAME1='Section Label', RELATED_SPATIAL_OBJECT=toid),
            ]
            native_rows.append(dict(native_rows[0]))  # duplicate source record retains another lawful parent
            path = root / selected['acquisition']['path']; path.write_bytes(tile_bytes(native_rows))
            link = next(item for item in request['inputs'] if item['envelope']['product'] == 'lids_10')
            (root / link['acquisition']['path']).write_text('IDENTIFIER_1,IDENTIFIER_2\n' + toid + ',101\n')
            for key in ('bytes', 'records', 'member_sha256'):
                link['envelope'][key] = None
            spec = root / 'request.json'; spec.write_text(json.dumps(request))
            lock = service.resolve_lock(spec, environment='lab', root=root)
            originals = {item['acquisition']['path']: hashlib.sha256((root / item['acquisition']['path']).read_bytes()).hexdigest()
                         for item in lock['inputs']}
            selected = next(item for item in lock['inputs'] if item['role'] == selected['role'])
            parents = {}
            with store.connect() as conn:
                register_grants(conn, lock)
                store.authorize(conn, lock)
                # Bound this component to one real native tile and the fixture identifier/link
                # inputs. It does not claim complete-roster executor or installed acceptance.
                for index, item in enumerate(item for item in lock['inputs'] if item['input_id'] == selected['input_id']
                                             or item['envelope']['product'] in ('lids_10', 'os_open_usrn')):
                    tables = {role: ('v4_work', f'name_source_{index}_{role}')
                              for role in relation_bundle()['stage_outputs']['I']}
                    postgres.materialize(conn, node={'stage': 'I', 'role': 'I:' + item['role']}, lock=lock,
                                         root=root, tables=tables, parents={})
                    if item['input_id'] == selected['input_id']:
                        grant = next(grant for grant in lock['grants'] if grant['id'] == item['grant_id'])
                        native_names_intake.validate(conn, root, item, tables, scope=lock['scope'], grant=grant)
                    parents['I:' + item['role']] = tables
                outputs = []
                for index, languages in enumerate((['en', 'cy'], ['cy', 'en'], ['gd'], ['und'], ['en', 'cy'])):
                    component = deepcopy(lock)
                    component['config']['N']['parameters']['languages'] = languages
                    manifest.validate_config(component['config'])
                    tables = {role: ('v4_work', f'name_projection_{index}_{role}')
                              for role in relation_bundle()['stage_outputs']['N']}
                    ordered_sources = list(names.sources(conn, parents))
                    source_order = ordered_sources[::-1] if index == 4 else ordered_sources
                    parent_order = dict(reversed(list(parents.items()))) if index == 4 else parents
                    with patch.object(names, 'sources', return_value=source_order):
                        postgres.materialize(conn, node={'stage': 'N', 'role': 'N'}, lock=component,
                                             root=root, tables=tables, parents=parent_order)
                    outputs.append({role: rows(conn, ref) for role, ref in tables.items()})
            # Physical fetch/parent order is not semantic; source coordinates and
            # all derived claims/parents must be byte-identical after canonical ordering.
            normalize = lambda result: {role: sorted(values, key=canonical.canonical_bytes)
                                        for role, values in result.items()}
            self.assertEqual(normalize(outputs[0]), normalize(outputs[4]))
            for index, (result, expected) in enumerate(zip(outputs, ('Water Road', 'Heol Dŵr', 'Heol Dŵr', 'Heol Dŵr', 'Water Road'))):
                projected_names = result['street_name']
                self.assertEqual(len(projected_names), 4)  # tied display rows retain distinct selection evidence; no section or route label
                expected_names = {expected, 'Unknown Lane', 'Sràid Ùr'}
                if index in (2, 3):
                    expected_names.add('Water Road')  # primary fallback differs between mirrored source slots
                self.assertEqual({row['display_name'] for row in projected_names}, expected_names)
                self.assertTrue(all(row['usrn'] == 101 and row['status'] is None
                                    and row['valid_from'] is None and row['valid_until'] is None
                                    and row['quality'] == ({'eligible_name': True, 'paired_name_key': 'WATER ROAD'}
                                        if row['display_name'] in ('Water Road', 'Heol Dŵr')
                                        else {'eligible_name': True}) for row in projected_names))
                self.assertEqual(next(row['language'] for row in projected_names if row['display_name'] == 'Unknown Lane'), 'und')
                self.assertEqual(next(row['language'] for row in projected_names if row['display_name'] == 'Sràid Ùr'), 'gd')
                claims = [row for row in result['evidence'] if row['method'] == 'whole_road_name/1']
                bilingual = next(row for row in claims if row['facts']['name_selection']['slots'][0]['display_name'] == 'Heol Dŵr')
                self.assertEqual(bilingual['facts']['name_selection']['slots'], [
                    {'slot': 'primary', 'display_name': 'Heol Dŵr', 'language': 'cy'},
                    {'slot': 'alternative', 'display_name': 'Water Road', 'language': 'en'}])
                self.assertEqual(bilingual['facts']['name_selection']['selected_slot'],
                                 'alternative' if expected == 'Water Road' else 'primary')
                self.assertEqual({parent['role'] for parent in bilingual['parents']},
                                 {'street_identifier', 'whole_road_link', 'whole_road_name'})
                self.assertEqual(len([parent for parent in bilingual['parents']
                                      if parent['role'] == 'whole_road_name']), 2)
                source = [row for row in result['evidence'] if row['input_id'] == selected['input_id']]
                self.assertEqual(len(source), 7)
                self.assertTrue(any(row['facts']['fields']['native'] == native_rows[0] for row in source))
            self.assertNotEqual(outputs[0]['street_name'], outputs[1]['street_name'])
            self.assertEqual(originals, {path: hashlib.sha256((root / path).read_bytes()).hexdigest() for path in originals})
