"""Compare identical inputs to the frozen 70cb84f Python loops and count work.

The reference files are test-only historical oracles, never a selectable engine.
"""
from collections import defaultdict
from copy import deepcopy
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'tests')]
from pipeline.v4.engines import common, evidence, ranking, projection
from pipeline.v4.canonical import canonical_digest


def reference(name):
    path = ROOT / 'tests/fixtures/v4_matching_before' / (name + '.py')
    spec = importlib.util.spec_from_file_location('pipeline.v4.engines.before_' + name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if name == 'evidence':
        # The old loop expected all grants up front. Limit this eager adapter
        # to the historical test oracle, never the running pipeline.
        class OriginalEvidence(common.Evidence):
            def __init__(self, conn, lock, parents):
                super().__init__(conn, lock, parents)
                for ref in self.parents:
                    for row in common.rows(conn, ref):
                        self.known[row['evidence_id']] = row
        module.Evidence = OriginalEvidence
    return module


def postcode(i):
    letters = 'ABDEFGHJLNPQRSTUWXYZ'
    return 'LN' + str(i // 100) + str(i % 10) + letters[(i // 10) % 19] + letters[i % 19]


class CountedRows(list):
    def __init__(self, values):
        super().__init__(values)
        self.visits = 0

    def __iter__(self):
        for row in super().__iter__():
            self.visits += 1
            yield row


class CountedRow(dict):
    reads = 0

    def __getitem__(self, key):
        CountedRow.reads += 1
        return super().__getitem__(key)


class MatchingScaleTests(unittest.TestCase):
    def exercise_evidence(self, module, keys, skew):
        summaries, joined, supports = [], [], []
        for i in range(keys):
            pc = postcode(i)
            summaries.append(dict(postcode_norm=pc, evidence_ids=['directory'+pc], territory='ENG', status='active', property_total=skew, named_total=skew))
            for j in range(skew):
                # Shared parent has both invalid and valid uses; direct directory
                # fact also occurs in an invalid row and must stay included.
                valid = j % 3 != 1
                joined.append(CountedRow(postcode_norm=pc, uprn=j, postcode_eligible=valid, postcode_reasons=[],
                    postcode_evidence=['assignment'+pc+str(j), 'shared'+pc], current_count=1, unresolved_assignment=False,
                    assignment_context=[dict(assignment_evidence=['history'+pc+str(j)], directory_evidence=['directory'+pc])],
                    usrn=j if valid else None, link_eligible=valid, link_reasons=[], link_evidence=['link'+pc+str(j), 'directory'+pc],
                    name_count=1 if valid else 0, name_evidence=['name'+pc+str(j)] if valid else [],
                    name_rows=[dict(name_key='ROAD', display_name='Road', language='en', evidence_id='name'+pc+str(j))]))
                if valid:
                    supports.append(dict(postcode_norm=pc, usrn=j, property_count=1, uprns=[j]))
        for row in joined:
            for field in ('postcode_evidence','link_evidence','name_evidence'):
                row[field] = [canonical_digest(value) for value in row[field]]
            for context in row['assignment_context']:
                for field in ('assignment_evidence','directory_evidence'):
                    context[field] = [canonical_digest(value) for value in context[field]]
            for name in row['name_rows']:
                name['evidence_id'] = canonical_digest(name['evidence_id'])
        for summary in summaries:
            summary['evidence_ids'] = [canonical_digest(value) for value in summary['evidence_ids']]
        for records in (joined, summaries, supports):
            records.sort(key=lambda row: row["postcode_norm"])
        joined = CountedRows(joined)
        if module is evidence:
            # The real SQL now delivers name arrays once per postcode and
            # USRN. The historical oracle still receives them per assignment.
            by_street = {(row["postcode_norm"], row["usrn"]): row for row in joined[:] if row["usrn"] is not None}
            for street in supports:
                row = by_street[street["postcode_norm"], street["usrn"]]
                street.update({field: row[field] for field in ("name_count", "name_rows", "name_evidence")})
            for row in joined[:]:
                for field in ("name_count", "name_rows", "name_evidence"):
                    del row[field]
        queries = iter([joined, summaries, supports])
        output, calls = defaultdict(list), defaultdict(list)
        def insert(conn, tables, relation, values):
            if values:
                calls[relation].append(len(values))
                output[relation].extend(deepcopy(values))
        # Use real canonical Evidence claims/parents and grants, without DB I/O.
        class Evidence(common.Evidence):
            def load_grants(self, identifiers):
                self.known = {key: {"grant_digests": ["a"*64]} for key in identifiers}
            def __init__(self, *args):
                self.items = {}
                if module is evidence:
                    self.known = {}
                    return
                identifiers = {parent for row in joined[:] for field in ('postcode_evidence','link_evidence','name_evidence') for parent in row[field]}
                identifiers.update(canonical_digest('history'+s['postcode_norm']+str(j)) for s in summaries for j in range(skew))
                self.known = {identifier: {'grant_digests':['a'*64]} for identifier in identifiers}
        CountedRow.reads = 0
        with patch.object(module, 'query', side_effect=lambda *a: next(queries)), patch.object(module, 'Evidence', Evidence), patch.object(common, 'insert', side_effect=insert):
            with patch.object(module, 'insert', side_effect=insert, create=True):
                module.materialize(None, node={}, lock={'scope':{'complete':True}, 'config':{'N':{'parameters':{'languages':['en']}}}}, root=None, tables={},
                    parents={'D':{'directory_base':('x','d')},'U':{'property_postcode':('x','p'),'property_street':('x','s')},'N':{'street_name':('x','n')}})
        return dict(output), dict(calls), joined.visits, CountedRow.reads

    def test_evidence_distinct_keys_and_skew_preserve_all_claims_and_excluded_lineage(self):
        counts = []
        for keys, skew in ((100,1),(1000,1),(1,100),(1,1000)):
            with self.subTest(keys=keys, skew=skew):
                before = self.exercise_evidence(reference('evidence'), keys, skew)
                after = self.exercise_evidence(evidence, keys, skew)
                # Streaming emits support claims alongside each postcode.
                # Compare every row in logical order, independent of insert order.
                self.assertEqual(before[0].keys(), after[0].keys())
                for role, rows in before[0].items():
                    self.assertEqual(sorted(map(canonical_digest, rows)),
                                     sorted(map(canonical_digest, after[0][role])), role)
                self.assertTrue(all(size <= 500 for relation, sizes in after[1].items() if relation in ('support','postcode_evidence','influence') for size in sizes))
                self.assertEqual(after[2], keys * skew)
                self.assertGreater(before[3], after[3])
                counts.append((keys,skew,before[2:],after[2:], {k:len(v) for k,v in after[1].items()}))
        print('E scale (keys,skew,before visits/reads,after visits/reads,batch calls):', counts)
        self.assertLess(counts[1][3][1], counts[0][3][1] * 11)
        self.assertLess(counts[3][3][1], counts[2][3][1] * 11)

    def test_ranking_and_projection_group_each_candidate_relation_once(self):
        for name, module in (('ranking', ranking), ('projection', projection)):
            counts = []
            for keys in (100, 1000):
                results = []
                for engine in (reference(name), module):
                    candidates = CountedRows([dict(postcode_norm=postcode(i),rank=1,usrns=[i+1], name_key='ROAD',display_name='Road',
                        aliases=['Road'],property_count=1,support_share='1.0000',evidence_ids=['claim'+str(i)], candidate_id='candidate'+str(i),
                        confidence='medium',frequency_score='1.0000',independent_site_count=0,evidence_class='property',reason_codes=[]) for i in range(keys)])
                    summaries = [dict(postcode_norm=postcode(i),directory_status='active',street_mode='property',evidence_complete=True,
                        non_geographic=None,confirmed_streetless=None,reason_codes=[],property_total=1,named_property_total=1,unresolved_property_total=0,evidence_ids=['claim'+str(i)]) for i in range(keys)]
                    directories = [dict(postcode_norm=postcode(i),postcode='PC '+str(i),status='active',evidence_ids=['claim'+str(i)]) for i in range(keys)]
                    lineage = [dict(kind='evidence',subject_id='claim'+str(i),parent_ids=[],input_id='input',record_id=str(i)) for i in range(keys)]
                    output, calls = defaultdict(list), defaultdict(list)
                    def insert(conn,tables,relation,values):
                        if values:
                            output[relation].extend(deepcopy(values)); calls[relation].append(len(values))
                    if name == 'ranking':
                        for records in (candidates, summaries):
                            records.sort(key=lambda row: row["postcode_norm"])
                        queries = iter([candidates, summaries])
                        patches = [patch.object(engine,'query',side_effect=lambda *a:next(queries))]
                        parents={'E':{'support':('x','s'),'evidence':('x','e'),'postcode_evidence':('x','p')}}
                    else:
                        relations = {'decision':deepcopy(summaries),'summary':deepcopy(summaries),'ranked':candidates,'directory':directories}
                        for row in relations['decision']:
                            row.update(street_enrichment_available=True,multi_street=False,street_state='suggested',decision='offer')
                        if engine is projection:
                            for records in (directories, candidates):
                                records.sort(key=lambda row: row['postcode_norm'])
                            for directory in directories:
                                directory.update(products=['nsul'], street_mode='property',
                                    street_enrichment_available=True, multi_street=False, street_state='suggested',
                                    decision='offer', reason_codes=[])
                            streams = iter([directories, candidates])
                            patches=[patch.object(engine,'stream',side_effect=lambda *a:next(streams)),
                                     patch.object(engine,'lineage_rows',return_value=lineage),
                                     patch.object(engine,'coverage_digest',return_value='a'*64),
                                     patch.object(engine,'fixture_capabilities',return_value={'domains':[]})]
                        else:
                            patches=[patch.object(engine,'rows',side_effect=lambda conn,ref:relations[ref]),patch.object(engine,'lineage_rows',return_value=lineage),
                                patch('pipeline.v4.capabilities.fixture_capabilities',return_value={'domains':[]})]
                        parents={'R':{'postcode_decision':'decision','ranked':'ranked'},'E':{'postcode_evidence':'summary'},'D':{'directory_base':'directory'}}
                    from contextlib import ExitStack
                    with ExitStack() as stack:
                        for p in patches:stack.enter_context(p)
                        stack.enter_context(patch.object(common,'insert',side_effect=insert))
                        stack.enter_context(patch.object(engine,'insert',side_effect=insert,create=True))
                        engine.materialize(None,node={},lock={'inputs':[{'input_id':'input','envelope':{'product':'nsul'}}],'grants':[]},root=None,tables={'lineage':('x','lineage')},parents=parents)
                    results.append((dict(output),candidates.visits,dict(calls)))
                self.assertEqual(results[0][0].keys(),results[1][0].keys())
                for role, expected in results[0][0].items():
                    self.assertEqual(sorted(map(canonical_digest,expected)),
                                     sorted(map(canonical_digest,results[1][0][role])),role)
                self.assertEqual(results[0][1],keys*keys)
                self.assertEqual(results[1][1],keys)
                for relation in ('ranked','influence','postcode_decision') if name=='ranking' else ('street','directory'):
                    self.assertEqual(len(results[1][2][relation]),(keys+499)//500)
                    self.assertLessEqual(max(results[1][2][relation]),500)
                counts.append((keys,results[0][1],results[1][1],{k:len(v) for k,v in results[1][2].items()}))
            print(name,'scale (keys,before visits,after visits,batch calls):',counts)


if __name__ == '__main__':
    unittest.main()
