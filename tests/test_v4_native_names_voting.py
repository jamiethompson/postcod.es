"""Bounded native Names votes through real matching, ranking and final lookup."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import manifest, service
from pipeline.v4.engines import postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_names import record, tile_bytes
from test_v4_native_names_intake import native_names_request
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeNamesVotingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def project(self, supplied, reverse=False, *, roads=3, names_only=False, cross_road=False,
                language_orders=(('en', 'cy'), ('cy', 'en'))):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        dsn, target = database(self.lab, root)
        store = PostgresStore(dsn, target)
        with store.connect() as conn:
            request = native_names_request(root, engine_fingerprint(conn))
        selected = next(item for item in request['inputs'] if manifest.is_native_names(item))
        (root / selected['acquisition']['path']).write_bytes(tile_bytes(supplied[::-1] if reverse else supplied))
        replacements = {
            'nsul': ['UPRN,PCDS\n1,LN1 1AA\n2,LN1 1AA\n3,LN1 1AA\n', 'UPRN,PCDS\n'],
            'lids_11': ['IDENTIFIER_1,IDENTIFIER_2\n1,101\n2,102\n3,103\n'],
            'lids_10': ['IDENTIFIER_1,IDENTIFIER_2\n' + ''.join(f'osgb{1000000000000000+i},{100+i}\n' for i in range(1, roads+1))],
        }
        if cross_road:
            replacements['lids_10'][0] += 'osgb1000000000000004,101\n'
        if roads != 3:
            replacements['os_open_usrn'] = ['usrn,street_type\n' + ''.join(
                f'{101+i},1\n' for i in range(roads))]
        for item in request['inputs']:
            product = item['envelope']['product']
            if product in replacements:
                (root / item['acquisition']['path']).write_text(replacements[product].pop(0))
                for field in ('bytes', 'records', 'member_sha256'):
                    item['envelope'][field] = None
        spec = root / 'request.json'
        spec.write_text(json.dumps(request))
        lock = service.resolve_lock(spec, environment='lab', root=root)
        outputs = {}
        with store.connect() as conn:
            register_grants(conn, lock)
            store.authorize(conn, lock)
            admitted = {}
            for index, item in enumerate(lock['inputs']):
                if manifest.is_native_names(item) and item['role'] != selected['role']:
                    continue
                tables = {role: ('v4_work', f'vote_i_{index}_{role}') for role in relation_bundle()['stage_outputs']['I']}
                postgres.materialize(conn, node={'stage': 'I', 'role': 'I:' + item['role']}, lock=lock,
                                     root=root, tables=tables, parents={})
                admitted['I:' + item['role']] = (item['envelope']['product'], tables)
            for index, preferences in enumerate(language_orders):
                component = deepcopy(lock)
                component['config']['N']['parameters']['languages'] = list(preferences)
                stages = {}
                def execute(stage, parents):
                    tables = {role: ('v4_work', f'vote_{index}_{stage.lower()}_{role}')
                              for role in relation_bundle()['stage_outputs'][stage]}
                    postgres.materialize(conn, node={'stage': stage, 'role': stage}, lock=component,
                                         root=root, tables=tables, parents=parents)
                    stages[stage] = tables
                for stage, products in (('D', ('onspd',)), ('U', ('nsul', 'lids_11')),
                                        ('N', ('lids_10', 'os_open_usrn', 'os_open_names', 'os_open_roads'))):
                    execute(stage, {role: tables for role, (product, tables) in admitted.items() if product in products})
                if names_only:
                    return rows(conn, stages['N']['street_name']), rows(conn, stages['N']['evidence'])
                execute('O', {})
                execute('E', {stage: stages[stage] for stage in ('D', 'U', 'N', 'O')})
                execute('S', {stage: stages[stage] for stage in ('D', 'E', 'N')})
                execute('R', {stage: stages[stage] for stage in ('E', 'S')})
                execute('L', stages.copy())
                outputs[tuple(preferences)] = {stage: {role: rows(conn, table) for role, table in tables.items()}
                                               for stage, tables in stages.items()}
        return outputs

    def test_name_comparisons_follow_distinct_joined_rows_and_keep_duplicate_parents(self):
        from unittest.mock import patch
        from pipeline.v4.adapters import native_names
        from pipeline.v4.engines import names
        for count in (100, 1000):
            for roads in (1, count):
                with self.subTest(count=count, roads=roads):
                    supplied = [record(ID=f"osgb{1000000000000001+i%roads}",
                                       NAME1="High Street", NAME1_LANG="eng",
                                       NAME2="Stryd Fawr", NAME2_LANG="cym") for i in range(count)]
                    counts = dict(parse=0, groups=0, keys=0)
                    def count_calls(field, original):
                        def counted(*args, **kwargs):
                            counts[field] += 1
                            return original(*args, **kwargs)
                        return counted
                    with patch.object(native_names, "_route", count_calls("parse", native_names._route)), \
                         patch.object(names, "write_names", count_calls("groups", names.write_names)), \
                         patch.object(names, "name_key", count_calls("keys", names.name_key)):
                        streets, evidence = self.project(supplied, roads=roads, names_only=True)
                    self.assertEqual(len(streets), roads)
                    # Lock resolution visits 818 other one-record tiles.
                    # The changed tile is also decoded in both intake passes.
                    self.assertEqual(counts["parse"], len(native_names.MEMBERS) - 1 + 3*count)
                    self.assertEqual(counts["groups"], roads)
                    self.assertLessEqual(counts["keys"], 3*count + 10*roads + 20)
                    claims = [row for row in evidence if row["method"] == "whole_road_name/1"]
                    self.assertEqual(len(claims), roads)
                    self.assertEqual(sum(parent["role"] == "whole_road_name"
                                         for row in claims for parent in row["parents"]), count)
                    print("Names growth", count, roads, counts)

    def test_translation_preference_preserves_three_way_rank_identity_and_last_share_unit(self):
        supplied = [record(NAME1='Stryd Fawr', NAME1_LANG='cym', NAME2='High Street', NAME2_LANG='eng'),
                    record(NAME1='Stryd Fawr', NAME1_LANG='cym'),
                    record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                    record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')]
        output = self.project(supplied)
        english, welsh = output[('en', 'cy')], output[('cy', 'en')]
        def decisions(result):
            return {tuple(row['usrns']): (row['rank'], row['candidate_id'], row['support_share'], row['property_count'], row['name_key'])
                    for row in result['R']['ranked'] if row['postcode_norm'] == 'LN11AA'}
        self.assertEqual(decisions(english), decisions(welsh))
        def lookup_decisions(result):
            return {row['usrn']: (row['rank'], row['candidate_id'], row['support_share'], row['property_count'])
                    for row in result['L']['street'] if row['postcode_norm'] == 'LN11AA'}
        self.assertEqual(lookup_decisions(english), lookup_decisions(welsh))
        self.assertEqual(str(decisions(english)[(101,)][2]), '0.3334')
        self.assertEqual({str(value[2]) for key, value in decisions(english).items() if key != (101,)}, {'0.3333'})
        for result, label in ((english, 'High Street'), (welsh, 'Stryd Fawr')):
            street = next(row for row in result['L']['street'] if row['postcode_norm'] == 'LN11AA' and row['usrn'] == 101)
            self.assertEqual(street['street_name'], label)
            self.assertEqual(street['rank'], 1)
            self.assertEqual(street['property_count'], 1)
            claims = [row for row in result['N']['evidence']
                      if row['method'] == 'whole_road_name/1' and row['facts']['usrn'] == 101]
            parents = {parent['parent_evidence_id'] for claim in claims for parent in claim['parents']
                       if parent['role'] == 'whole_road_name'}
            self.assertEqual(len(parents), 2)
            serialized = json.dumps(result['L']['lineage'], ensure_ascii=False)
            self.assertIn('High Street', serialized)
            self.assertIn('Stryd Fawr', serialized)

    def test_overlapping_pairs_and_unrelated_name_remain_conflicts_in_both_source_orders(self):
        shared = [record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                  record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')]
        first = record(NAME1='Stryd Fawr', NAME1_LANG='cym', NAME2='High Street', NAME2_LANG='eng')
        for competing in (record(NAME1='Stryd Fawr', NAME1_LANG='cym', NAME2='Unrelated Road', NAME2_LANG='eng'),
                          record(NAME1='Unrelated Road', NAME1_LANG='eng')):
            for reverse in (False, True):
                with self.subTest(competing=competing['NAME2'] or competing['NAME1'], reverse=reverse):
                    outputs = self.project([first, competing, *shared], reverse=reverse)
                    for result in outputs.values():
                        self.assertFalse(any(row['usrns'] == [101] for row in result['R']['ranked']))
                        summary = next(row for row in result['E']['postcode_evidence'] if row['postcode_norm'] == 'LN11AA')
                        self.assertIn('conflicting_names', summary['reason_codes'])
                        serialized = json.dumps(result['L']['lineage'], ensure_ascii=False)
                        for label in ('Stryd Fawr', 'High Street', 'Unrelated Road'):
                            self.assertIn(label, serialized)

    def test_cross_road_incompatible_pairs_withhold_vote(self):
        supplied = [record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym'),
                    record(ID='osgb1000000000000004', NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Newydd', NAME2_LANG='cym'),
                    record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                    record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')]
        for reverse in (False, True):
            for result in self.project(supplied, reverse=reverse, cross_road=True).values():
                self.assertFalse(any(row['usrns'] == [101] for row in result['R']['ranked']))
                self.assertFalse(any(row['usrn'] == 101 for row in result['L']['street']))
                summary = next(row for row in result['E']['postcode_evidence'] if row['postcode_norm'] == 'LN11AA')
                self.assertIn('conflicting_names', summary['reason_codes'])
                self.assertEqual(summary['property_total'], 3)
                self.assertEqual(summary['unresolved_property_total'], 1)
                self.assertEqual(sorted(row['rank'] for row in result['L']['street'] if row['postcode_norm'] == 'LN11AA'), [1, 2])
                serialized = json.dumps(result['L']['lineage'], ensure_ascii=False)
                for label in ('High Street', 'Stryd Fawr', 'Stryd Newydd'):
                    self.assertIn(label, serialized)

    def test_compatible_pairs_absorb_witness_on_each_original_road(self):
        for swapped in (False, True):
            first = record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym')
            second = record(ID='osgb1000000000000004', NAME1='Stryd Fawr' if swapped else 'High Street',
                            NAME1_LANG='cym' if swapped else 'eng', NAME2='High Street' if swapped else 'Stryd Fawr',
                            NAME2_LANG='eng' if swapped else 'cym')
            for witness_road in ('osgb1000000000000001', 'osgb1000000000000004'):
                supplied = [first, second, record(ID=witness_road, NAME1='High Street', NAME1_LANG='eng', NAME2='A123', NAME2_LANG='cym'),
                            record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                            record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')]
                for reverse in (False, True):
                    for preferences, output in self.project(supplied, reverse=reverse, cross_road=True).items():
                        street = next(row for row in output['L']['street'] if row['postcode_norm'] == 'LN11AA' and row['usrn'] == 101)
                        self.assertEqual(street['street_name'], 'Stryd Fawr' if preferences[0] == 'cy' else 'High Street')
                        self.assertEqual(street['property_count'], 1)
                        claims = [row for row in output['N']['evidence'] if row['method'] == 'whole_road_name/1' and row['facts']['usrn'] == 101]
                        self.assertEqual(len(claims), 2)
                        for claim in claims:
                            self.assertEqual(sum(parent['role'] == 'whole_road_name' for parent in claim['parents']),
                                             2 if claim['facts']['whole_road_toid'] == witness_road else 1)

    def test_equal_key_cross_road_display_follows_language_preference(self):
        for route in (False, True):
            for reverse in (False, True):
                supplied = [record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym'),
                            record(ID='osgb1000000000000004', NAME1='High Street', NAME1_LANG='eng',
                                   **({'NAME2':'A123', 'NAME2_LANG':'cym'} if route else {})),
                            record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                            record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')]
                outputs = self.project(supplied, reverse=reverse, cross_road=True)
                identities = []
                original_parents = []
                for preferences, output in outputs.items():
                    street = next(row for row in output['L']['street'] if row['postcode_norm'] == 'LN11AA' and row['usrn'] == 101)
                    self.assertEqual(street['street_name'], 'Stryd Fawr' if preferences[0] == 'cy' else 'High Street')
                    identities.append(tuple(street[field] for field in ('candidate_id', 'rank', 'support_share', 'property_count')))
                    self.assertEqual(street['property_count'], 1)
                    self.assertEqual(str(street['support_share']), '0.3334')
                    claims = [row for row in output['N']['evidence'] if row['method'] == 'whole_road_name/1' and row['facts']['usrn'] == 101]
                    self.assertEqual(len(claims), 2)
                    sources = {row['evidence_id']: row for row in output['N']['evidence']}
                    parents = {}
                    for claim in claims:
                        parent, = [p['parent_evidence_id'] for p in claim['parents'] if p['role'] == 'whole_road_name']
                        road = claim['facts']['whole_road_toid']
                        self.assertEqual(sources[parent]['facts']['fields']['typed']['whole_road_toid'], road)
                        parents[road] = parent
                    self.assertEqual(set(parents), {'osgb1000000000000001', 'osgb1000000000000004'})
                    original_parents.append(parents)
                self.assertEqual(identities[0], identities[1])
                self.assertEqual(original_parents[0], original_parents[1])

    def test_untagged_witness_keeps_its_unknown_language(self):
        supplied = [
            record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym'),
            record(ID='osgb1000000000000004', NAME1='High Street', NAME1_LANG=''),
        ]
        outputs = self.project(supplied, cross_road=True, language_orders=(('cy',), ('und', 'cy')))
        for order, result in outputs.items():
            street, = [row for row in result['L']['street'] if row['usrn'] == 101]
            self.assertEqual(street['street_name'], 'High Street' if order[0] == 'und' else 'Stryd Fawr')
            languages = [row['language'] for row in result['N']['street_name'] if row['usrn'] == 101]
            self.assertCountEqual(languages, ['cy', 'und'])

    def test_equal_keys_across_usrns_keep_preferred_display_and_both_supports(self):
        supplied = [
            record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym'),
            record(ID='osgb1000000000000002', NAME1='High Street', NAME1_LANG='eng'),
            record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng'),
        ]
        identities = set()
        for reverse in (False, True):
            for preferences, output in self.project(supplied, reverse=reverse).items():
                expected = 'Stryd Fawr' if preferences[0] == 'cy' else 'High Street'
                ranked, = [row for row in output['R']['ranked']
                           if row['postcode_norm'] == 'LN11AA' and row['usrns'] == [101, 102]]
                self.assertEqual(ranked['display_name'], expected)
                self.assertIn('multiple_ids', ranked['reason_codes'])
                self.assertEqual(len(ranked['evidence_ids']), 2)
                supports = {row['facts']['usrn']: row['facts']['display_name']
                            for row in output['E']['evidence'] if row['evidence_id'] in ranked['evidence_ids']}
                self.assertEqual(supports, {101: expected, 102: 'High Street'})
                street, = [row for row in output['L']['street'] if row['candidate_id'] == ranked['candidate_id']]
                self.assertIsNone(street['usrn'])
                self.assertEqual(street['street_name'], expected)
                self.assertEqual((street['rank'], str(street['support_share']), street['property_count']), (1, '0.6667', 2))
                identities.add(street['candidate_id'])
        self.assertEqual(len(identities), 1)

    def test_unusable_alternative_does_not_change_paired_display(self):
        for reverse in (False, True):
            result = self.project([
                record(NAME1='High Street', NAME1_LANG='eng', NAME2='Stryd Fawr', NAME2_LANG='cym'),
                record(NAME1='High Street', NAME1_LANG='eng', NAME2='A123', NAME2_LANG='cym'),
                record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
                record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')], reverse=reverse)
            for preferences, output in result.items():
                street = next(row for row in output['L']['street'] if row['postcode_norm'] == 'LN11AA' and row['usrn'] == 101)
                self.assertEqual(street['street_name'], 'Stryd Fawr' if preferences[0] == 'cy' else 'High Street')
                self.assertEqual(street['property_count'], 1)
                self.assertEqual(str(street['support_share']), '0.3334')

    def test_incompatible_bilingual_pairs_across_usrns_keep_separate_votes(self):
        # Each source order reuses intake across both display preferences.
        # A third record with only the shared word must never bridge both pairs.
        for language, tag, first_label, second_label in (
                ('cy', 'cym', 'Stryd Fawr', 'Stryd Newydd'),
                ('gd', 'gla', 'Sràid Mhòr', 'Sràid Ùr')):
            identities = []
            supplied = [
                record(NAME1='High Street', NAME1_LANG='eng', NAME2=first_label, NAME2_LANG=tag),
                record(ID='osgb1000000000000002', NAME1='High Street', NAME1_LANG='eng',
                       NAME2=second_label, NAME2_LANG=tag),
                record(ID='osgb1000000000000003', NAME1='High Street', NAME1_LANG='eng'),
            ]
            for reverse in (False, True):
                outputs = self.project(supplied, reverse=reverse,
                                       language_orders=(('en', language), (language, 'en')))
                for preferences, output in outputs.items():
                    with self.subTest(language=language, reverse=reverse, preferences=preferences):
                        ranked = {tuple(row['usrns']): row for row in output['R']['ranked']
                                  if row['postcode_norm'] == 'LN11AA'}
                        self.assertEqual(set(ranked), {(101,), (102,), (103,)})
                        self.assertEqual(ranked[(103,)]['property_count'], 1)
                        identities.append({key: tuple(row[field] for field in
                                           ('candidate_id', 'rank', 'support_share', 'property_count'))
                                           for key, row in ranked.items()})
                        for usrn, label in ((101, first_label), (102, second_label)):
                            row = ranked[(usrn,)]
                            self.assertEqual(row['property_count'], 1)
                            self.assertEqual(len(row['evidence_ids']), 1)
                            self.assertNotIn('multiple_ids', row['reason_codes'])
                            street, = [s for s in output['L']['street']
                                       if s['postcode_norm'] == 'LN11AA' and s['usrn'] == usrn]
                            self.assertEqual(street['street_name'], label if preferences[0] == language else 'High Street')
                            self.assertEqual(street['property_count'], 1)
                            claim, = [e for e in output['N']['evidence']
                                      if e['method'] == 'whole_road_name/1' and e['facts']['usrn'] == usrn]
                            self.assertEqual(sum(p['role'] == 'whole_road_name' for p in claim['parents']), 1)
                        self.assertEqual(sorted(str(row['support_share']) for row in ranked.values()),
                                         ['0.3333', '0.3333', '0.3334'])
                        serialized = json.dumps(output['L']['lineage'], ensure_ascii=False)
                        for label in ('High Street', first_label, second_label):
                            self.assertIn(label, serialized)
            self.assertTrue(all(identity == identities[0] for identity in identities[1:]))

    def test_untagged_nonminimum_pair_label_across_usrns_merges_both_votes(self):
        for language, tag, label in (('cy', 'cym', 'Stryd Fawr'), ('gd', 'gla', 'Sràid Mhòr')):
            identities = []
            supplied = [
                record(NAME1='High Street', NAME1_LANG='eng', NAME2=label, NAME2_LANG=tag),
                record(ID='osgb1000000000000002', NAME1=label, NAME1_LANG=''),
                record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng'),
            ]
            for reverse in (False, True):
                outputs = self.project(supplied, reverse=reverse,
                                       language_orders=(('en', language), (language, 'en')))
                for preferences, output in outputs.items():
                    with self.subTest(language=language, reverse=reverse, preferences=preferences):
                        self.assertEqual({tuple(row['usrns']) for row in output['R']['ranked']
                                          if row['postcode_norm'] == 'LN11AA'}, {(101, 102), (103,)})
                        ranked, = [row for row in output['R']['ranked']
                                   if row['postcode_norm'] == 'LN11AA' and row['usrns'] == [101, 102]]
                        expected = label if preferences[0] == language else 'High Street'
                        self.assertEqual(ranked['display_name'], expected)
                        self.assertIn('multiple_ids', ranked['reason_codes'])
                        self.assertEqual(len(ranked['evidence_ids']), 2)
                        supports = {row['facts']['usrn']: row['facts']['display_name']
                                    for row in output['E']['evidence'] if row['evidence_id'] in ranked['evidence_ids']}
                        self.assertEqual(supports, {101: expected, 102: label})
                        street, = [row for row in output['L']['street']
                                   if row['postcode_norm'] == 'LN11AA' and row['candidate_id'] == ranked['candidate_id']]
                        self.assertIsNone(street['usrn'])
                        self.assertEqual(street['street_name'], expected)
                        self.assertEqual((street['rank'], str(street['support_share']), street['property_count']),
                                         (1, '0.6667', 2))
                        identities.append(tuple(street[field] for field in
                                          ('candidate_id', 'rank', 'support_share', 'property_count')))
                        witness, = [row for row in output['N']['street_name'] if row['usrn'] == 102]
                        self.assertEqual(witness['language'], 'und')
                        serialized = json.dumps(output['L']['lineage'], ensure_ascii=False)
                        self.assertIn(label, serialized)
                        self.assertIn('High Street', serialized)
            self.assertTrue(all(identity == identities[0] for identity in identities[1:]))

    def test_welsh_road_and_route_alternative_keep_one_vote_and_both_source_parents(self):
        outputs = self.project([
            record(NAME1='Stryd Fawr', NAME1_LANG='cym', NAME2='A123', NAME2_LANG='eng'),
            record(NAME1='Stryd Fawr', NAME1_LANG='cym'),
            record(ID='osgb1000000000000002', NAME1='Market Road', NAME1_LANG='eng'),
            record(ID='osgb1000000000000003', NAME1='Park Lane', NAME1_LANG='eng')])
        for result in outputs.values():
            support = next(row for row in result['E']['support'] if row['usrn'] == 101)
            self.assertEqual(support['property_count'], 1)
            street = next(row for row in result['L']['street'] if row['postcode_norm'] == 'LN11AA' and row['usrn'] == 101)
            self.assertEqual(street['street_name'], 'Stryd Fawr')
            claims = [row for row in result['N']['evidence'] if row['method'] == 'whole_road_name/1' and row['facts']['usrn'] == 101]
            parents = {parent['parent_evidence_id'] for claim in claims for parent in claim['parents'] if parent['role'] == 'whole_road_name'}
            self.assertEqual(len(parents), 2)
