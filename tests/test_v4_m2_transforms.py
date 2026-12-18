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


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'),'requires isolated PostgreSQL/PostGIS')
class PostgresTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from harness import postgres
        import psycopg
        cls.cluster=postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab=cls.cluster.__enter__()
        cls.conn=psycopg.connect(cls.lab['dsn'])
        cls.conn.execute('CREATE EXTENSION postgis');cls.conn.execute('CREATE SCHEMA v4_work');cls.conn.commit()

    @classmethod
    def tearDownClass(cls):
        cls.conn.close();cls.cluster.__exit__(None,None,None)

    def tearDown(self):
        self.conn.rollback()

    def run_fixture(self,mutate=None):
        import csv
        from pipeline.v4.engines.postgres import materialize
        from pipeline.v4.manifest import audit_member
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        root=Path(temp.name);legacy=json.loads(generate_fixture(root).read_text())
        if mutate:mutate(root)
        grant={'id':'fixture-local','products':[],'attribution':'Synthetic fixture.','terms_uri':'fixture://terms/local'}
        lock={'profile':'fixture','as_of':legacy['as_of'],'scope':{'complete':True},'grants':[grant],
              'policy':{'observations_enabled':False},'config':{'N':{'parameters':{'aliases':[]}},'S':{'parameters':{'radius_m':'150.000'}}},'inputs':[]}
        for source in legacy['inputs']:
            for member in source['files']:
                product=member['role'] if source['source']=='os_open_lids' else source['source']
                grant['products'].append(product)
                item={'role':product+'.'+member['role'],'grant_id':'fixture-local','acquisition':{'path':'inputs/'+member['member'],'expected_header':member['header']},
                    'envelope':{'schema':'v4.input/1','publisher':'fixture','product':product,'source_release':'synthetic-1','role':member['role'],'member':member['member'],
                    'member_sha256':None,'bytes':None,'records':None,'format':'csv','encoding':'utf-8','layer':None,'crs':member['crs'],
                    'coverage':{'start':None,'end':None,'source_epoch':None},'selection_digest':'1'*64,'parser_digest':'2'*64,'mapping_digest':'3'*64}}
                audit_member(root,item);lock['inputs'].append(item)
        grant['products']=sorted(set(grant['products']))
        prefix='t'+hashlib.sha256(str(root).encode()).hexdigest()[:12]
        outputs={}
        def execute(stage,role,parents):
            tables={name:('v4_work',prefix+'_'+str(len(outputs))+'_'+name) for name in relation_bundle()['stage_outputs'][stage]}
            materialize(self.conn,node={'stage':stage,'role':role},lock=lock,root=root,tables=tables,parents={key:outputs[key] for key in parents})
            outputs[role]=tables
            # Every actual relation is encodable under the frozen typed contract.
            from pipeline.v4.engines.common import rows
            for name,ref in tables.items():relation_bytes(relation_schema(name),[list(row.values()) for row in rows(self.conn,ref)])
        for item in lock['inputs']:execute('I','I:'+item['role'],[])
        roles=list(outputs)
        execute('D','D',[role for role in roles if role.startswith('I:onspd.')])
        execute('U','U',[role for role in roles if role.startswith(('I:nsul.','I:lids_11.'))])
        execute('N','N',[role for role in roles if role.startswith(('I:lids_10.','I:os_open_usrn.','I:os_open_names.','I:os_open_roads.'))])
        execute('O','O',[]);execute('E','E',['D','U','N','O']);execute('S','S',['D','E','N']);execute('R','R',['E','S'])
        # L helper is integrated once the shared capability contract lands.
        from pipeline.v4.engines.common import rows
        return {stage:{name:rows(self.conn,ref) for name,ref in result.items()} for stage,result in outputs.items()},lock,outputs,root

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
        from pipeline.v4.engines.projection import lineage_rows
        closure=lineage_rows(self.conn,lock,{stage:outputs[stage] for stage in ['D','U','N','O','E','S','R']})
        self.assertGreater(len(closure),100)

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
