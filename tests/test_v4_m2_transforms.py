"""Invented fixture adapters and actual PostgreSQL transform acceptance."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'pipeline/src'))
sys.path.insert(0,str(ROOT/'scripts/v4_registry'))
from pipeline.v4.adapters.fixture import parse
from pipeline.v4.errors import V4Error
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.canonical import canonical_digest
from pipeline.v4.identity import relation_bytes
from pipeline.v4.relations import relation_schema,relation_bundle


class FixtureAdapterTests(unittest.TestCase):
    def test_generator_is_exact_handover_block(self):
        source=(ROOT/'docs/spec/pipeline_v4/handover/r1/12-fixtures.md').read_text().split('```python\n',1)[1].split('```',1)[0]
        self.assertEqual(source,(ROOT/'pipeline/src/pipeline/v4/fixtures/make_golden.py').read_text())

    def test_sentinel_coordinate_and_territory_fail_closed(self):
        row=dict(zip('pcds ctry26cd dointr doterm east1m north1m osgrdind lat long'.split(),
            ['GY1 1AA','L93000001','202001','','','','9','99.999999','0']))
        value=parse('onspd',row)
        self.assertEqual(value['territory'],'GG');self.assertIsNone(value['lat']);self.assertIsNone(value['lon'])
        row['ctry26cd']='E92000001'
        with self.assertRaises(V4Error) as caught:parse('onspd',row)
        self.assertEqual(caught.exception.code,'territory_prefix_country_conflict')

    def test_invalid_dates_identifiers_and_schema(self):
        with self.assertRaises(V4Error):parse('nsul',{'UPRN':'01','PCDS':'LN1 1AA'})
        with self.assertRaises(V4Error):parse('nsul',{'UPRN':'1','PCDS':'LN1 1AA','extra':'secret'})
        directory=dict(zip('pcds ctry26cd dointr doterm east1m north1m osgrdind lat long'.split(),
                       ['LN1 1AA','E92000001','202001','','','','9','','']))
        for introduced,terminated in [('202013',''),('202101','202001')]:
            directory.update(dointr=introduced,doterm=terminated)
            with self.subTest(introduced=introduced),self.assertRaises(V4Error):parse('onspd',directory)

    def test_stale_exclusion_is_not_current_temporal_conflict(self):
        from pipeline.v4.engines.ranking import decide
        summary={'reason_codes':['temporal_mismatch'],'street_mode':'property','evidence_complete':True,'directory_status':'active',
                 'non_geographic':None,'confirmed_streetless':None,'named_property_total':1,'property_total':2}
        self.assertEqual(decide(summary,1)['street_state'],'suggested')
        summary['reason_codes']=['temporal_uncertain']
        self.assertEqual(decide(summary,1)['street_state'],'ambiguous')

    def test_inapplicable_street_decision_cannot_advertise_choices(self):
        from pipeline.v4.engines.ranking import decide

        summary = dict(directory_status='active', street_mode='property', evidence_complete=True,
                       property_total=2, named_property_total=2, reason_codes=['conflicting_names'],
                       non_geographic=None, confirmed_streetless=None)
        for flags, reason in [
            ({'non_geographic': True}, 'non_geographic'),
            ({'confirmed_streetless': True}, 'no_named_street'),
            ({'non_geographic': True, 'confirmed_streetless': True}, 'non_geographic'),
            ({'directory_status': 'terminated', 'non_geographic': True}, 'retired'),
        ]:
            with self.subTest(flags=flags):
                self.assertEqual(decide({**summary, **flags}, 2, multiple_ids=True), {
                    'street_state': 'not_applicable', 'decision': 'manual',
                    'street_enrichment_available': False, 'multi_street': False,
                    'reason_codes': [reason]})

        # An empty result on an applicable path still has working enrichment.
        summary.update(reason_codes=[], non_geographic=False, confirmed_streetless=False,
                       named_property_total=0)
        self.assertEqual(decide(summary, 0), {
            'street_state': 'insufficient', 'decision': 'manual',
            'street_enrichment_available': True, 'multi_street': False,
            'reason_codes': ['insufficient_evidence']})

    def test_route_labels_and_initial_saint_token(self):
        from pipeline.v4.engines.names import plausible,name_key
        for label in ('M1','A390','A 390','A1(M)','A1 (M)','B 1249','123','Unnamed Road'):
            with self.subTest(label=label):self.assertFalse(plausible(label))
        self.assertTrue(plausible("St Peter's Road"))
        self.assertEqual(name_key("St Peter’s Road"),"ST PETER'S ROAD")

    def test_name_adapters_require_positive_usrn_but_allow_ordinary_zero(self):
        from pipeline.v4.adapters.fixture_common import integer
        for product,row in [('lids_10',{'IDENTIFIER_1':'osgb101','IDENTIFIER_2':'0'}),
                            ('os_open_usrn',{'usrn':'0','street_type':'1'})]:
            with self.subTest(product=product),self.assertRaises(V4Error):parse(product,row)
        self.assertEqual(integer('0'),0)
        self.assertEqual(parse('os_open_usrn',{'usrn':'1','street_type':'0'})['street_type'],0)

    def test_name_district_is_validated_before_bt_exclusion(self):
        row={'ID':'osgb101','LOCAL_TYPE':'Named Road','NAME1':'Alternative Lane','POSTCODE_DISTRICT':'bt1'}
        self.assertEqual(parse('os_open_names',row),{'excluded':True})
        for invalid in (' BT1','BT1 ','BT 1','BT1;','BT1\n','ＢＴ１','BT'):
            row['POSTCODE_DISTRICT']=invalid
            with self.subTest(invalid=invalid),self.assertRaises(V4Error) as caught:parse('os_open_names',row)
            self.assertEqual(caught.exception.code,'invalid_format')
        row['POSTCODE_DISTRICT']='ln1'
        self.assertEqual(parse('os_open_names',row)['postcode_district'],'LN1')

    def test_name_district_scope_has_no_inferred_gb_country(self):
        from pipeline.v4.adapters.fixture import validate_scope
        row={'ID':'osgb101','LOCAL_TYPE':'Named Road','NAME1':'Fixture Road','POSTCODE_DISTRICT':'LN1'}
        with self.assertRaises(V4Error):validate_scope('os_open_names',parse('os_open_names',row),{'territories':['GB-ENG']},{'territories':['GB-ENG']})
        validate_scope('os_open_names',parse('os_open_names',row),{'territories':['GB-ENG']},{'territories':['GB-ENG','GB-SCT','GB-WLS']})
        for district,territory in [('GY1','GY'),('IM1','IM'),('JE1','JE'),('GIR','SPECIAL')]:
            row['POSTCODE_DISTRICT']=district
            typed=parse('os_open_names',row)
            with self.subTest(district=district):
                validate_scope('os_open_names',typed,{'territories':[territory]},{'territories':[territory]})
                with self.assertRaises(V4Error):validate_scope('os_open_names',typed,{'territories':[]},{'territories':[territory]})
                with self.assertRaises(V4Error):validate_scope('os_open_names',typed,{'territories':[territory]},{'territories':[]})


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'),'requires isolated PostgreSQL/PostGIS')
class PostgresTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from harness import postgres
        import psycopg
        cls.cluster=postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab=cls.cluster.__enter__()
        cls.conn=psycopg.connect(cls.lab['dsn'])
        cls.conn.execute('CREATE EXTENSION postgis');cls.conn.execute('CREATE SCHEMA v4_work');cls.conn.execute('SET search_path=pg_catalog');cls.conn.commit()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close();cls.cluster.__exit__(None,None,None)

    def tearDown(self):
        self.conn.rollback()

    def run_fixture(self,mutate=None,request_mutation=None):
        import csv
        from pipeline.v4.engines.postgres import materialize
        from pipeline.v4.manifest import audit_member
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        root=Path(temp.name);legacy=json.loads(generate_fixture(root).read_text())
        if mutate:mutate(root)
        from pipeline.v4.engines.common import query
        from pipeline.v4.fixtures.request import make_request,refresh_request
        from pipeline.v4.service import resolve_lock
        from pipeline.v4.engines.postgres import engine_fingerprint
        fingerprint=engine_fingerprint(self.conn)
        spec=(refresh_request if mutate else make_request)(root,engine_fingerprint=fingerprint)
        if request_mutation:request_mutation(spec)
        request=root/'request.json';request.write_text(json.dumps(spec))
        lock=resolve_lock(request,environment='lab',root=root)
        from pipeline.v4.manifest import validate_execution
        validate_execution(lock,environment='lab',engine_fingerprint=fingerprint)
        prefix='t'+hashlib.sha256(str(root).encode()).hexdigest()[:12]
        outputs={}
        def execute(stage,role,parents):
            tables={name:('v4_work',prefix+'_'+str(len(outputs))+'_'+name) for name in relation_bundle()['stage_outputs'][stage]}
            materialize(self.conn,node={'stage':stage,'role':role},lock=lock,root=root,tables=tables,parents={key:outputs[key] for key in parents})
            outputs[role]=tables
            # Every actual relation is encodable under the frozen typed contract.
            from pipeline.v4.engines.common import rows
            for name,ref in tables.items():
                schema=relation_schema(name)
                encoded=[[str(row[field['name']]) if field['type'].startswith('decimal:') and row[field['name']] is not None else row[field['name']]
                          for field in schema['fields']] for row in rows(self.conn,ref)]
                relation_bytes(schema,encoded)
        for item in lock['inputs']:execute('I','I:'+item['role'],[])
        roles=list(outputs)
        execute('D','D',[role for role in roles if role.startswith('I:onspd.')])
        execute('U','U',[role for role in roles if role.startswith(('I:nsul.','I:lids_11.'))])
        execute('N','N',[role for role in roles if role.startswith(('I:lids_10.','I:os_open_usrn.','I:os_open_names.','I:os_open_roads.'))])
        execute('O','O',[]);execute('E','E',['D','U','N','O']);execute('S','S',['D','E','N']);execute('R','R',['E','S'])
        execute('L','L',['D','U','N','O','E','S','R'])
        from pipeline.v4.engines.common import rows
        return {stage:{name:rows(self.conn,ref) for name,ref in result.items()} for stage,result in outputs.items()},lock,outputs,root

    def test_matching_grouping_preserves_every_sql_output_and_lineage(self):
        from contextlib import ExitStack
        from unittest.mock import patch
        from pipeline.v4.engines import evidence, ranking, projection
        from test_v4_matching_scale import reference
        for additional_properties in (0, 100, 1000):
            def mutate(root):
                with (root/'inputs/part02.csv').open('a') as assignments, (root/'inputs/lids_11.csv').open('a') as links:
                    for offset in range(additional_properties):
                        uprn = 10000 + offset
                        assignments.write(f'{uprn},LN1 1AA\n')
                        # Include unresolved and conflicting uses in the skewed
                        # group; ordinary golden rows also cover empty outputs.
                        if offset % 3:
                            links.write(f'{uprn},101\n')
                        if offset % 3 == 2:
                            links.write(f'{uprn},102\n')
            calls = []
            connection = self.conn
            class CountedCursor:
                def __init__(self, cursor): self.cursor = cursor
                def __enter__(self): self.cursor.__enter__(); return self
                def __exit__(self, *args): return self.cursor.__exit__(*args)
                def __iter__(self): return iter(self.cursor)
                @property
                def itersize(self): return self.cursor.itersize
                @itersize.setter
                def itersize(self, value): self.cursor.itersize = value
                def __getattr__(self, key): return getattr(self.cursor, key)
                def executemany(self, statement, values):
                    calls.append((statement if isinstance(statement,str) else statement.as_string(connection), len(values)))
                    return self.cursor.executemany(statement, values)
            class CountedConnection:
                def __getattr__(self, key): return getattr(connection, key)
                def cursor(self, *args, **kwargs): return CountedCursor(connection.cursor(*args, **kwargs))
            with patch.object(self, 'conn', CountedConnection()):
                after, _, output_tables, _ = self.run_fixture(mutate)
            touched_tables = {f'INSERT INTO "{schema}"."{name}"' for stage, relations in
                (('E', ('postcode_evidence', 'support', 'influence')),
                 ('R', ('ranked', 'influence', 'postcode_decision')),
                 ('L', ('street', 'directory')))
                for relation in relations for schema, name in [output_tables[stage][relation]]}
            counted = [(statement, count) for statement, count in calls if statement.split(' (', 1)[0] in touched_tables]
            self.assertTrue(counted)
            self.assertTrue(all(count <= 500 for _, count in counted))
            print('persisted matching batches', additional_properties, 'executemany calls', len(counted), 'max rows', max(count for _, count in counted))
            # The historical implementation copied both postcode reasons to
            # every exclusion. Correct just this known difference from the
            # fixture inputs before the reference builds downstream lineage.
            # Offset 0 mod 3 has no link. Every other excluded use in LN11AA
            # comes from the two links at offset 2 mod 3, including both names.
            missing_links = {parent for row in after['U']['property_postcode']
                             if row['uprn'] in range(10000, 10000 + additional_properties, 3)
                             for parent in row['evidence_ids']}
            historical = reference('evidence')
            write = historical.insert

            def write_expected(conn, tables, relation, values):
                if additional_properties and relation == 'influence':
                    for row in values:
                        if row['subject_id'] == 'LN11AA' and row['decision'] == 'excluded':
                            self.assertEqual(row['reason_codes'], ['multiple_current_usrns', 'no_current_street_link'])
                            row['reason_codes'] = ['no_current_street_link' if row['evidence_id'] in missing_links
                                                   else 'multiple_current_usrns']
                write(conn, tables, relation, values)

            with ExitStack() as stack:
                stack.enter_context(patch.object(historical, 'insert', write_expected))
                stack.enter_context(patch.object(evidence, 'materialize', historical.materialize))
                for name, module in (("ranking", ranking), ("projection", projection)):
                    stack.enter_context(patch.object(module, "materialize", reference(name).materialize))
                before, _, _, _ = self.run_fixture(mutate)
            # Sort complete persisted rows; fixed decimals become text just as
            # in the relation contract. Physical insertion order is irrelevant.
            def digest(row):
                return canonical_digest(json.loads(json.dumps(row, default=str)))
            for stage in before:
                for relation in before[stage]:
                    self.assertEqual(sorted(map(digest, before[stage][relation])),
                                     sorted(map(digest, after[stage][relation])),
                                     (additional_properties, stage, relation))

    def test_shared_street_names_are_read_once_per_postcode_and_keep_excluded_uses(self):
        from collections import Counter
        from unittest.mock import patch
        from pipeline.v4.engines import common, evidence

        def populate(root):
            def add(member, lines):
                with (root / "inputs" / member).open("a") as stream:
                    stream.writelines(lines)
            add("streets.csv", ["500,1\n"])
            add("part02.csv", (f"{i + 50000},LN1 1AA\n" for i in range(properties)))
            add("lids_11.csv", (f"{i + 50000},500\n" for i in range(properties)))
            add("names.csv", (f"road{i},Named Road,Quay Road,LN1\n" for i in range(names)))
            add("lids_10.csv", (f"road{i},500\n" for i in range(names)))
            if mixed:
                add("lids_11.csv", ["50000,102\n"])

        def counted_query(conn, statement, *args):
            counts["queries"] += 1
            for row in common.stream(conn, statement, *args):
                if row.get("usrn") == 500:
                    counts["outer_rows"] += 1
                    counts["name_rows"] += len(row.get("name_rows") or ())
                    counts["name_evidence"] += len(row.get("name_evidence") or ())
                yield row

        original = common.Evidence.derived
        def counted_claim(builder, method, parents, facts):
            if method == "eligible_property_support/1" and facts["usrn"] == 500:
                counts["support_names"] += sum(role == "street_name" for role, _ in parents)
            return original(builder, method, parents, facts)

        for properties, names, mixed in ((100, 100, True), (100, 1000, False),
                                          (1000, 100, False), (1000, 1000, False)):
            with self.subTest(properties=properties, names=names, mixed=mixed):
                counts = Counter()
                with patch.object(evidence, "query", counted_query), patch.object(
                        common.Evidence, "derived", counted_claim):
                    data, _, _, _ = self.run_fixture(populate)
                self.assertEqual(counts, dict(queries=3, outer_rows=properties + 1,
                                              name_rows=names, name_evidence=names, support_names=names))
                support, = [r for r in data["E"]["support"] if r["usrn"] == 500]
                self.assertEqual(support["property_count"], properties - int(mixed))
                ids = {r["evidence_id"] for r in data["N"]["street_name"] if r["usrn"] == 500}
                influences = {r["evidence_id"]: r["decision"] for r in data["E"]["influence"]
                              if r["evidence_id"] in ids}
                self.assertEqual(len(ids), names)
                self.assertEqual(influences, dict.fromkeys(ids, "excluded" if mixed else "included"))
                claim, = [r for r in data["E"]["evidence"] if r["evidence_id"] in support["evidence_ids"]]
                self.assertEqual({p["parent_evidence_id"] for p in claim["parents"]
                                  if p["role"] == "street_name"}, ids)
                print("Shared name visits", properties, names, counts)
                self.conn.rollback()

    def test_unrelated_properties_keep_their_own_exact_exclusion_causes(self):
        def populate(root):
            with (root / 'inputs/part02.csv').open('a') as stream:
                stream.write('50000,LN1 1AF\n50001,LN1 1AF\n')
            with (root / 'inputs/lids_11.csv').open('a') as stream:
                stream.write('50001,104\n')  # The only street name is A390.

        data, _, _, _ = self.run_fixture(populate)
        summary, = [row for row in data['E']['postcode_evidence'] if row['postcode_norm'] == 'LN11AF']
        self.assertEqual((summary['property_total'], summary['named_property_total'],
                          summary['unresolved_property_total']), (2, 0, 2))
        self.assertEqual(summary['reason_codes'], ['no_current_street_link', 'no_eligible_name'])
        expected = {}
        def expect(identifiers, reasons):
            for identifier in identifiers:
                expected[identifier] = dict(subject_kind='postcode', subject_id='LN11AF',
                    evidence_id=identifier, purpose='derivation',
                    decision='excluded' if reasons else 'included', reason_codes=reasons)
        for row in data['U']['property_postcode']:
            if row['uprn'] in (50000, 50001):
                expect(row['evidence_ids'], ['no_current_street_link'] if row['uprn'] == 50000 else ['no_eligible_name'])
        for row in data['U']['property_street']:
            if row['uprn'] == 50001:
                expect(row['evidence_ids'], ['no_eligible_name'])
        for row in data['N']['street_name']:
            if row['usrn'] == 104:
                expect([row['evidence_id']], ['no_eligible_name'])
        directory, = [row for row in data['D']['directory_base'] if row['postcode_norm'] == 'LN11AF']
        expect(directory['evidence_ids'], [])
        actual = {row['evidence_id']: row for row in data['E']['influence'] if row['subject_id'] == 'LN11AF'}
        self.assertEqual(actual, expected)
        self.assertFalse(any(row['postcode_norm'] == 'LN11AF' for row in data['E']['support']))

    def test_assignment_history_is_attached_once_before_link_parent_deduplication(self):
        from collections import Counter
        from unittest.mock import patch
        from pipeline.v4.engines import common, evidence

        measurements = []
        for count in (10, 100):
            def populate(root):
                with (root / 'inputs/part02.csv').open('a') as assignments:
                    assignments.write('50000,LN1 1AF\n')
                    for number in range(1, count):
                        assignments.write(f'50000,LN{number // 10 + 2} {number % 10}AA\n')
                with (root / 'inputs/lids_11.csv').open('a') as links:
                    for number in range(count):
                        links.write(f'50000,{50000 + number}\n')
            counts = Counter()
            captured = []
            original_claim = common.Evidence.derived
            def claim(builder, method, parents, facts):
                if method == 'postcode_property_summary/1' and facts['postcode_norm'] == 'LN11AF':
                    captured.extend(parents)
                    counts['raw_parents'] += len(parents)
                return original_claim(builder, method, parents, facts)
            def query(conn, statement, *args):
                for row in common.stream(conn, statement, *args):
                    if row.get('postcode_norm') == 'LN11AF' and row.get('uprn') == 50000:
                        counts['assignment_context'] += sum(len(context['assignment_evidence']) +
                            len(context['directory_evidence']) for context in row['assignment_context'])
                    yield row
            with patch.object(common.Evidence, 'derived', claim), patch.object(evidence, 'query', query):
                data, _, _, _ = self.run_fixture(populate)
            summary, = [row for row in data['E']['postcode_evidence'] if row['postcode_norm'] == 'LN11AF']
            self.assertEqual((summary['property_total'], summary['named_property_total'],
                              summary['unresolved_property_total']), (1, 0, 1))
            expected_history = {identifier for row in data['U']['property_postcode'] if row['uprn'] == 50000
                                for identifier in row['evidence_ids']}
            self.assertEqual({parent for role, parent in captured if role == 'assignment_history'}, expected_history)
            self.assertGreater(counts['assignment_context'], 0)
            measurements.append(counts)
            print('Assignment history references', count, dict(counts))
            self.conn.rollback()
        self.assertLessEqual(measurements[1]['raw_parents'], 10 * measurements[0]['raw_parents'], measurements)
        self.assertLessEqual(measurements[1]['assignment_context'], 10 * measurements[0]['assignment_context'], measurements)

    def test_golden_sql_counts_shares_decisions_and_spatial(self):
        data,lock,outputs,root=self.run_fixture()
        self.assertEqual(len(data['U']['property_postcode']),26);self.assertEqual(len(data['U']['property_street']),25)
        ranked=data['R']['ranked'];self.assertEqual(len(ranked),8)
        aa=sorted([row for row in ranked if row['postcode_norm']=='LN11AA'],key=lambda row:row['rank'])
        self.assertEqual([(row['display_name'],str(row['support_share'])) for row in aa],[('West Parade','0.9286'),('Park Street','0.0714')])
        an=sorted([row for row in ranked if row['postcode_norm']=='LN11AN'],key=lambda row:row['rank'])
        self.assertEqual([str(row['support_share']) for row in an],['0.3334','0.3333','0.3333'])
        decisions={row['postcode_norm']:row for row in data['R']['postcode_decision']}
        self.assertEqual(decisions['LN11AG']['street_state'],'not_applicable')
        self.assertEqual(decisions['IM11AA']['street_state'],'unavailable')
        self.assertEqual([(row['segment_id'],str(row['distance_m']),row['included']) for row in data['S']['spatial']],[('s1','20.000',True),('s2','5.000',False)])
        terminated=next(row for row in data['E']['postcode_evidence'] if row['postcode_norm']=='LN11AG')
        self.assertEqual(terminated['named_property_total'],0)
        self.assertFalse(any(row['postcode_norm']=='LN11AG' for row in data['E']['support']))
        from pipeline.v4.engines.projection import lineage_rows
        closure=lineage_rows(self.conn,lock,{stage:outputs[stage] for stage in ['D','U','N','O','E','S','R']})
        self.assertGreater(sum(1 for _ in closure),100)
        self.assertEqual(len(data['L']['directory']),12);self.assertEqual(len(data['L']['street']),8)
        self.assertEqual(sum(row['decision']=='prefill' for row in data['L']['directory']),0)
        self.assertEqual(sum(row['multi_street'] for row in data['L']['directory']),3)
        self.assertEqual(sum(row['status']=='active' for row in data['L']['directory']),11)
        self.assertTrue(all(row['post_town'] is None and row['locality'] is None for row in data['L']['directory']))

    def test_inapplicable_postcodes_do_not_emit_street_candidates(self):
        from unittest.mock import patch

        from pipeline.v4.engines import evidence

        named, residual, control = 'LN11AA', 'LN11AF', 'LN11AN'
        affected = {named, residual}
        append_output = evidence.append_output
        baseline, _, _, _ = self.run_fixture()

        def rows_for(data, stage, relation, postcode):
            return [row for row in data[stage][relation] if row['postcode_norm'] == postcode]

        named_candidates = rows_for(baseline, 'R', 'ranked', named)
        self.assertEqual(len(named_candidates), 2)
        self.assertTrue(rows_for(baseline, 'S', 'spatial', residual))
        candidate_ids = {row['candidate_id'] for row in named_candidates}

        for flag, reason in [('non_geographic', 'non_geographic'), ('confirmed_streetless', 'no_named_street')]:
            def mark_inapplicable(conn, tables, batches, relation, row):
                if relation == 'postcode_evidence' and row['postcode_norm'] in affected:
                    row = {**row, flag: True}
                append_output(conn, tables, batches, relation, row)

            with patch.object(evidence, 'append_output', mark_inapplicable):
                data, _, _, _ = self.run_fixture()

            with self.subTest(flag=flag, output='private spatial QA'):
                for relation in ('spatial', 'evidence', 'parent'):
                    self.assertCountEqual(data['S'][relation],
                                          baseline['S'][relation] if flag == 'confirmed_streetless' else [])

            for postcode in (named, residual):
                with self.subTest(flag=flag, postcode=postcode):
                    expected = dict(street_state='not_applicable', decision='manual',
                                    street_enrichment_available=False, multi_street=False, reason_codes=[reason])
                    decision, = rows_for(data, 'R', 'postcode_decision', postcode)
                    directory, = rows_for(data, 'L', 'directory', postcode)
                    self.assertEqual({key: decision[key] for key in expected}, expected)
                    self.assertEqual({key: directory[key] for key in expected}, expected)
                    self.assertEqual(decision['candidate_ids'], [])
                    self.assertEqual(directory['streets_json'], [])
                    self.assertEqual(rows_for(data, 'R', 'ranked', postcode), [])
                    self.assertEqual(rows_for(data, 'L', 'street', postcode), [])

            with self.subTest(flag=flag, output='candidate influence'):
                self.assertCountEqual(data['E']['support'], baseline['E']['support'])
                self.assertCountEqual(data['E']['evidence'], baseline['E']['evidence'])
                for stage, relation in [('R', 'influence'), ('L', 'lineage')]:
                    self.assertFalse(any(row['subject_kind'] == 'candidate' and row['subject_id'] in candidate_ids
                                         for row in data[stage][relation]))

            with self.subTest(flag=flag, postcode=control):
                for stage, relation in [('R', 'postcode_decision'), ('R', 'ranked'),
                                        ('L', 'directory'), ('L', 'street')]:
                    self.assertEqual(rows_for(data, stage, relation, control),
                                     rows_for(baseline, stage, relation, control))

    def test_cross_postcode_assignment_withholds_both_votes(self):
        def mutate(root):
            with (root/'inputs/part02.csv').open('a') as stream:stream.write('1,LN1 1AB\n')
        data,_,_,_=self.run_fixture(mutate)
        self.assertEqual(len(data['U']['property_postcode']),27)
        decisions={row['postcode_norm']:row for row in data['R']['postcode_decision']}
        self.assertEqual((decisions['LN11AB']['property_total'],decisions['LN11AB']['named_property_total'],decisions['LN11AB']['unresolved_property_total']),(4,3,1))
        self.assertEqual(decisions['LN11AB']['reason_codes'],['conflicting_evidence'])
        self.assertFalse(decisions['LN11AB']['multi_street'])
        aa=sorted([row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AA'],key=lambda row:row['rank'])
        self.assertEqual([(row['property_count'],str(row['support_share'])) for row in aa],[(12,'0.9231'),(1,'0.0769')])

    def test_multiple_current_usrns_keep_denominator_and_remove_vote(self):
        def mutate(root):
            with (root/'inputs/lids_11.csv').open('a') as stream:stream.write('1,102\n')
        data,_,_,_=self.run_fixture(mutate)
        summary=next(row for row in data['E']['postcode_evidence'] if row['postcode_norm']=='LN11AA')
        self.assertEqual((summary['property_total'],summary['named_property_total'],summary['unresolved_property_total']),(14,13,1))
        self.assertIn('multiple_current_usrns',summary['reason_codes'])

    def test_new_permitted_name_changes_unnamed_street(self):
        def mutate(root):
            with (root/'inputs/lids_10.csv').open('a') as stream:stream.write('osgb106,106\n')
            with (root/'inputs/names.csv').open('a') as stream:stream.write('osgb106,Named Road,New Road,LN1\n')
        data,_,_,_=self.run_fixture(mutate)
        row=next(row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AH')
        self.assertEqual((row['display_name'],row['property_count'],str(row['support_share'])),('New Road',1,'1.0000'))
        self.assertEqual(len(data['U']['property_postcode']),26)

    def test_equal_size_link_edit_changes_street_not_property_total(self):
        def mutate(root):
            path=root/'inputs/lids_11.csv';raw=path.read_bytes();before=path.stat()
            for uprn in (15,16,17):raw=raw.replace(f'{uprn},103'.encode(),f'{uprn},102'.encode())
            self.assertEqual(len(raw),before.st_size);path.write_bytes(raw);os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
        data,_,_,_=self.run_fixture(mutate)
        row=next(row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AB')
        self.assertEqual((row['display_name'],row['usrns'],row['property_count']),('Park Street',[102],3))

    def test_spatial_boundary_and_provenance_are_preserved_for_private_qa(self):
        import csv
        from decimal import Decimal
        from pipeline.v4.lineage import evidence_id

        def line(easting):
            return f'LINESTRING({easting} 359990,{easting} 360010)'

        near = [(f'near_{offset}', line(500000 + offset), f'{offset}.000', True)
                for offset in range(1, 9)]
        primary = [
            ('s1', line(500150), '150.000', True),
            ('just_inside', line('500149.9996'), '150.000', True),
            ('s2', line(500005), '5.000', False),
            *near,
        ]

        def populate(root):
            def road(segment, wkt, included=True):
                return [segment, 'osgb101', 'West Parade' if included else 'A390', wkt]

            header = ['id', 'road_name_toid', 'name_1', 'wkt']
            with (root / 'inputs/roads.csv').open('w', newline='') as stream:
                csv.writer(stream).writerows([
                    header,
                    *(road(segment, wkt, included) for segment, wkt, _, included in primary),
                    road('just_outside', line('500150.0004')),
                    # The bounding box intersects the search square. Exact distance excludes it.
                    road('corner', 'LINESTRING(500120 360120,500300 360120)'),
                    *(road(f'distant_{offset}', line(510000 + offset)) for offset in range(12)),
                ])
            with (root / 'inputs/roads-secondary.csv').open('w', newline='') as stream:
                csv.writer(stream).writerows([header, road('s1', line(500012))])

            path = root / 'inputs/directory.csv'
            with path.open(newline='') as stream:
                directory = list(csv.reader(stream))
            for row in directory[1:]:
                if row[0] in ('LN1 1AA', 'LN1 1AG'):
                    # Same point as the residual postcode, but named or terminated.
                    row[4:7] = ['500000', '360000', '1']
            with path.open('w', newline='') as stream:
                csv.writer(stream).writerows(directory)

        def declare_secondary_road_input(request):
            secondary = deepcopy(next(item for item in request['inputs'] if item['role'] == 'os_open_roads.roads'))
            secondary['role'] = 'os_open_roads.secondary'
            secondary['envelope'].update(role='secondary', member='roads-secondary.csv')
            secondary['acquisition']['path'] = 'inputs/roads-secondary.csv'
            request['inputs'].append(secondary)
            request['grants'][0]['roles'] = sorted(item['role'] for item in request['inputs'])

        data, lock, _, _ = self.run_fixture(populate, request_mutation=declare_secondary_road_input)
        postcode = 'LN11AF'
        directory, = [row for row in data['D']['directory_base'] if row['postcode_norm'] == postcode]
        summary, = [row for row in data['E']['postcode_evidence'] if row['postcode_norm'] == postcode]
        input_ids = {item['role']: item['input_id'] for item in lock['inputs']}
        roads = {(row['input_id'], row['segment_id']): row for row in data['N']['road_segment']}
        matches = [
            *(('os_open_roads.roads', segment, distance, included)
              for segment, _, distance, included in primary),
            ('os_open_roads.secondary', 's1', '12.000', True),
        ]
        expected_spatial, expected_evidence, expected_parents = [], [], []
        for role, segment, distance, included in matches:
            input_id = input_ids[role]
            road = roads[input_id, segment]
            parents = [
                dict(role=edge_role, parent_evidence_id=identifier)
                for edge_role, source in [('directory_point', directory), ('residual_summary', summary),
                                          ('road_segment', road)]
                for identifier in sorted(source['evidence_ids'])
            ]
            spatial = dict(postcode_norm=postcode, input_id=input_id, segment_id=segment,
                           distance_m=distance, included=included,
                           reason_codes=[] if included else ['no_eligible_name'])
            claim = dict(input_id=None, source_record=None, method='residual_spatial_qa/1',
                         grant_digests=[canonical_digest(lock['grants'][0])], parents=parents,
                         facts={**spatial, 'private_qa_only': True})
            identifier = evidence_id({'schema': 'v4.evidence/1', **claim})
            expected_spatial.append({**spatial, 'distance_m': Decimal(distance), 'evidence_ids': [identifier]})
            expected_evidence.append({'evidence_id': identifier, **claim})
            expected_parents.extend({'evidence_id': identifier, **parent} for parent in parents)

        # 149.9996 m and 150 m round to 150.000 m and are included. 150.0004 m
        # rounds to the same value, but remains outside the unrounded search.
        distances = self.conn.execute("""SELECT public.ST_Distance(
            public.ST_SetSRID(public.ST_MakePoint(500000,360000),27700),
            public.ST_GeomFromText(line,27700))::numeric(12,3)
            FROM (VALUES (%s::text), (%s::text), (%s::text)) AS segments(line)
        """, (line('500149.9996'), line(500150), line('500150.0004'))).fetchall()
        self.assertEqual([str(row[0]) for row in distances], ['150.000'] * 3)
        self.assertCountEqual(data['S']['spatial'], expected_spatial)
        self.assertCountEqual(data['S']['evidence'], expected_evidence)
        self.assertCountEqual(data['S']['parent'], expected_parents)
        self.assertFalse(any(row['postcode_norm'] == postcode for row in data['R']['ranked']))
        self.assertFalse(any(row['postcode_norm'] == postcode for row in data['L']['street']))

    def test_sparse_spatial_search_uses_the_index_as_inputs_grow(self):
        from unittest.mock import patch
        from pipeline.v4.engines import spatial

        # At 400 m spacing each point has exactly one nearby segment if its
        # matching road exists. The original plan tried every point/road pair.
        self.conn.execute("""
            CREATE TEMP TABLE points AS
                SELECT i::text postcode_norm, 'active' status, 'ENG' territory,
                       400000 + i*400 easting, 300000 northing, '1' grid_quality,
                       ARRAY[i::text] evidence_ids FROM generate_series(1,200) i;
            CREATE TEMP TABLE summaries AS
                SELECT postcode_norm, 0 named_property_total, true evidence_complete,
                       NULL::boolean non_geographic, evidence_ids FROM points;
            CREATE TEMP TABLE roads AS
                SELECT 'input' input_id, i::text segment_id, '{}'::jsonb quality,
                       ARRAY[i::text] evidence_ids,
                       encode(public.ST_AsEWKB(public.ST_SetSRID(public.ST_MakeLine(
                         public.ST_MakePoint(400000+i*400,300005),
                         public.ST_MakePoint(400050+i*400,300005)),27700)), 'hex') geometry_ewkb
                FROM generate_series(1,1000) i
        """)
        parents = {'D': {'directory_base': ('pg_temp', 'points')},
                   'E': {'postcode_evidence': ('pg_temp', 'summaries')},
                   'N': {'road_segment': ('pg_temp', 'roads')}}
        stream = spatial.stream

        def uses_spatial_index(node):
            return 'Index Cond' in node or any(uses_spatial_index(child) for child in node.get('Plans', []))

        def explain(conn, statement, params):
            # Explain the real cursor query, without forcing a planner setting.
            plan = conn.execute(
                'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) DECLARE probe CURSOR FOR '
                + statement.as_string(conn), params).fetchone()[0][0]['Plan']
            self.assertTrue(uses_spatial_index(plan), plan)
            return stream(conn, statement, params)

        with patch.object(spatial, 'stream', explain):
            for points, roads in ((200, 1000), (20, 1000), (20, 100)):
                with self.subTest(points=points, roads=roads):
                    self.conn.execute('DELETE FROM points WHERE postcode_norm::int > %s', (points,))
                    self.conn.execute('DELETE FROM roads WHERE segment_id::int > %s', (roads,))
                    matches = list(spatial.nearby_roads(self.conn, parents, '150'))
                    self.assertEqual([(r['postcode_norm'], r['segment_id'], r['distance']) for r in matches],
                                     sorted((str(i), str(i), 5.0) for i in range(1, points + 1)))
        # No eligible points means no road scan, even if the source is absent.
        self.conn.execute("TRUNCATE points")
        self.conn.execute("DROP TABLE roads")
        self.assertEqual(list(spatial.nearby_roads(self.conn, parents, '150')), [])

    def test_spatial_requires_usable_residual_grid_quality(self):
        def low_quality(root):
            path=root/'inputs/directory.csv';path.write_text(path.read_text().replace('500000,360000,1','500000,360000,6'))
        data,_,_,_=self.run_fixture(low_quality)
        self.assertEqual(data['S']['spatial'],[])

    def test_invalid_geometry_error_does_not_echo_source(self):
        def mutate(root):
            path=root/'inputs/roads.csv';path.write_text(path.read_text().replace('LINESTRING(500020 359990,500020 360010)','private-invalid-geometry'))
        with self.assertRaises(V4Error) as caught:self.run_fixture(mutate)
        self.assertEqual(caught.exception.code,'geometry_invalid')
        self.assertNotIn('private-invalid',str(caught.exception))

    def test_excluded_territory_reconciles_without_retaining_values(self):
        def mutate(root):
            with (root/'inputs/directory.csv').open('a') as stream:stream.write('BT1 1AA,N92000002,202001,,,,9,,\n')
        data,_,_,_=self.run_fixture(mutate)
        rejected=data['I:onspd.directory']['quarantine']
        self.assertEqual(sum(row['count'] for row in rejected),1)
        self.assertEqual(len(data['I:onspd.directory']['source']),12)
        self.assertNotIn('BT1',json.dumps(rejected))
        self.assertNotIn('N920',json.dumps(rejected))
        self.assertEqual(len(data['L']['directory']),12)

    def test_physical_row_order_changes_lineage_not_answers(self):
        first,_,_,_=self.run_fixture()
        def mutate(root):
            for path in (root/'inputs').glob('*.csv'):
                lines=path.read_bytes().splitlines(keepends=True)
                path.write_bytes(lines[0]+b''.join(reversed(lines[1:])))
        second,_,_,_=self.run_fixture(mutate)
        for relation in ('directory','street'):
            self.assertEqual(sorted(first['L'][relation],key=lambda row:(row['postcode_norm'],row.get('rank',0))),
                             sorted(second['L'][relation],key=lambda row:(row['postcode_norm'],row.get('rank',0))))
        self.assertNotEqual(first['L']['lineage'],second['L']['lineage'])

    def test_narrowed_territory_scope_refuses_islands_before_retention(self):
        def narrow(spec):spec['scope']['territories']=['GB-ENG']
        with self.assertRaises(V4Error) as caught:self.run_fixture(request_mutation=narrow)
        self.assertEqual(caught.exception.code,'grant_scope_mismatch')

    def test_country_unknown_property_influence_requires_full_gb_grant(self):
        def narrow(spec):spec['grants'][0]['territories']=['GB-ENG','GY','IM','JE']
        with self.assertRaises(V4Error) as caught:self.run_fixture(request_mutation=narrow)
        self.assertEqual(caught.exception.code,'grant_scope_mismatch')

    def test_empty_street_decision_retains_consulted_sources(self):
        data,_,_,_=self.run_fixture()
        for postcode_norm in ('LN11AH','LN11AF'):
            row=next(row for row in data['L']['directory'] if row['postcode_norm']==postcode_norm)
            self.assertEqual(row['sources'],['lids_10','lids_11','nsul','onspd','os_open_names','os_open_usrn'])

    def test_retired_assignment_keeps_history_without_vetoing_live_vote(self):
        def mutate(root):
            with (root/'inputs/part02.csv').open('a') as stream:stream.write('15,LN1 1AG\n')
        data,_,_,_=self.run_fixture(mutate)
        pairs=[row for row in data['U']['property_postcode'] if row['uprn']==15]
        self.assertEqual({row['postcode_norm'] for row in pairs},{'LN11AB','LN11AG'})
        self.assertTrue(all(row['eligible'] for row in pairs))
        row=next(row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AB')
        self.assertEqual((row['property_count'],str(row['support_share'])),(3,'1.0000'))
        decision=next(row for row in data['R']['postcode_decision'] if row['postcode_norm']=='LN11AB')
        self.assertEqual((decision['street_state'],decision['decision'],decision['reason_codes']),('suggested','offer',[]))
        self.assertFalse(any(row['postcode_norm']=='LN11AG' for row in data['E']['support']))
        self.assertFalse(any(row['postcode_norm']=='LN11AG' for row in data['L']['street']))
        retired=next(row for row in data['D']['directory_base'] if row['postcode_norm']=='LN11AG')
        direct_influence=next(row for row in data['E']['influence'] if row['subject_id']=='LN11AG' and row['evidence_id']==retired['evidence_ids'][0])
        self.assertEqual(direct_influence['decision'],'included')
        summary=next(row for row in data['E']['postcode_evidence'] if row['postcode_norm']=='LN11AB')
        claim=next(row for row in data['E']['evidence'] if row['evidence_id']==summary['evidence_ids'][0])
        self.assertTrue(any(parent['role']=='directory_history' for parent in claim['parents']))

    def test_unresolved_external_assignment_still_withholds_live_vote(self):
        def mutate(root):
            with (root/'inputs/part02.csv').open('a') as stream:stream.write('15,LN1 1AZ\n')
        data,_,_,_=self.run_fixture(mutate)
        self.assertEqual(len(data['U']['property_postcode']),27)
        row=next(row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AB')
        self.assertEqual(row['property_count'],2)
        summary=next(row for row in data['E']['postcode_evidence'] if row['postcode_norm']=='LN11AB')
        self.assertIn('multiple_current_postcodes',summary['reason_codes'])
        self.assertIn('temporal_uncertain',summary['reason_codes'])

    def test_same_lifetime_conflicting_directory_facts_fail(self):
        def mutate(root):
            with (root/'inputs/directory.csv').open('a') as stream:stream.write('LN1 1AF,E92000001,202001,,600000,360000,1,,\n')
        with self.assertRaises(V4Error) as caught:self.run_fixture(mutate)
        self.assertEqual(caught.exception.code,'directory_lifetime_overlap')

    def test_exact_directory_duplicates_retain_both_source_parents(self):
        def mutate(root):
            path=root/'inputs/directory.csv'
            original=next(line for line in path.read_text().splitlines() if line.startswith('LN1 1AF,'))
            with path.open('a') as stream:stream.write(original+'\n')
        data,_,_,_=self.run_fixture(mutate)
        self.assertEqual(len(data['D']['directory_base']),12)
        row=next(row for row in data['D']['directory_base'] if row['postcode_norm']=='LN11AF')
        claim=next(claim for claim in data['D']['evidence'] if claim['evidence_id']==row['evidence_ids'][0])
        self.assertEqual(len(claim['parents']),2)
        self.assertEqual(len({parent['parent_evidence_id'] for parent in claim['parents']}),2)
        spatial=next(row for row in data['S']['spatial'] if row['segment_id']=='s1')
        self.assertEqual(str(spatial['distance_m']),'20.000')

    def test_bt_property_assignment_is_excluded_before_vote_and_lineage(self):
        def mutate(root):
            with (root/'inputs/part02.csv').open('a') as stream:stream.write('1,BT1 1AA\n')
        data,_,_,_=self.run_fixture(mutate)
        source=data['I:nsul.part02']
        self.assertEqual(sum(row['count'] for row in source['quarantine']),1)
        self.assertNotIn('BT1',json.dumps(source))
        self.assertNotIn('BT1',json.dumps(data['L']['lineage']))
        self.assertEqual(len(data['U']['property_postcode']),26)
        aa=sorted([row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AA'],key=lambda row:row['rank'])
        self.assertEqual([(row['property_count'],str(row['support_share'])) for row in aa],[(13,'0.9286'),(1,'0.0714')])
        decision=next(row for row in data['R']['postcode_decision'] if row['postcode_norm']=='LN11AA')
        self.assertEqual(decision['reason_codes'],['multiple_streets'])

    def test_property_pair_inserts_are_batched_per_relation(self):
        from unittest.mock import patch
        from pipeline.v4.engines import support
        original=support.insert
        batches=[]
        def counted(conn,tables,relation,values):
            batches.append((relation,len(values)))
            return original(conn,tables,relation,values)
        with patch.object(support,'insert',side_effect=counted):self.run_fixture()
        self.assertEqual(batches,[('property_postcode',27),('property_street',26),
                                  ('property_postcode',26),('property_street',25)])

    def test_bt_name_district_is_excluded_before_join_and_lineage(self):
        def mutate(root):
            with (root/'inputs/names.csv').open('a') as stream:stream.write('osgb101,Named Road,Alternative Lane,BT1\n')
        data,_,_,_=self.run_fixture(mutate)
        source=data['I:os_open_names.names']
        self.assertEqual(len(source['source']),4)
        self.assertEqual(len(source['quarantine']),1)
        self.assertEqual(source['quarantine'][0]['count'],1)
        for stage,relations in data.items():
            with self.subTest(stage=stage):
                retained=json.dumps(relations,default=str)
                self.assertNotIn('BT1',retained)
                self.assertNotIn('Alternative Lane',retained)
        aa=sorted([row for row in data['R']['ranked'] if row['postcode_norm']=='LN11AA'],key=lambda row:row['rank'])
        self.assertEqual([(row['display_name'],row['property_count'],str(row['support_share'])) for row in aa],
                         [('West Parade',13,'0.9286'),('Park Street',1,'0.0714')])
        decision=next(row for row in data['R']['postcode_decision'] if row['postcode_norm']=='LN11AA')
        self.assertEqual(decision['reason_codes'],['multiple_streets'])

    def test_name_district_requires_selected_special_scope_before_retention(self):
        def mutate(root):
            with (root/'inputs/names.csv').open('a') as stream:stream.write('osgb101,Named Road,Fixture Special Road,GIR\n')
        with self.assertRaises(V4Error) as caught:self.run_fixture(mutate)
        self.assertEqual(caught.exception.code,'grant_scope_mismatch')

    def test_name_district_country_unknown_requires_its_own_full_gb_grant(self):
        def narrow_name_grant(spec):
            grant=deepcopy(spec['grants'][0])
            grant['id']='fixture-names'
            grant['territories']=['GB-ENG','GY','IM','JE']
            spec['grants'].append(grant)
            for item in spec['inputs']:
                if item['envelope']['product']=='os_open_names':item['grant_id']='fixture-names'
        with self.assertRaises(V4Error) as caught:self.run_fixture(request_mutation=narrow_name_grant)
        self.assertEqual(caught.exception.code,'grant_scope_mismatch')
