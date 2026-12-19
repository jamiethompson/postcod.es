"""Independent ONS intake checks using invented records and owned databases."""
from copy import deepcopy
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
from psycopg import sql
from pipeline.v4 import manifest, native_ons_intake, service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_ons import record, csv_bytes
from test_v4_native_ons_intake import native_ons_request
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IndependentOnsIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-quinn-ons-intake-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            self.request = native_ons_request(self.root, engine_fingerprint(conn))
        self.request_path = self.root / 'request.json'
        self.lock_path = self.root / 'lock.json'
        self.resolve()
        with self.store.connect() as conn:
            register_grants(conn, self.lock)

    def resolve(self):
        self.request_path.write_text(json.dumps(self.request))
        self.lock = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        self.lock_generation = getattr(self, 'lock_generation', 0) + 1
        self.lock_path = self.root / f'lock-{self.lock_generation}.json'
        service.write_lock(self.lock, self.lock_path)
        return self.lock

    def item(self, product='nsul', value=None):
        return next(item for item in (value or self.lock)['inputs'] if item['envelope']['product']==product)

    def run_intake(self, **kwargs):
        return run_lock(self.dsn, self.target, self.lock_path,
                        checkout='8c0df2074a87ac057eaacfa2c173c240cca8e728', through='I', **kwargs)

    def test_exclusion_only_member_reconciles_all_records_without_retained_payload(self):
        item = self.item()
        excluded = record('nsul', 'BT1 1ZZ', 'N92000002')
        excluded['UPRN'] = 'invented-excluded-secret'
        (self.root/item['acquisition']['path']).write_bytes(csv_bytes([excluded]*3,'nsul'))
        self.resolve(); item = self.item()
        result = self.run_intake(workers=2)
        node = next(row for row in result['nodes'] if row['role']=='I:'+item['role'])
        self.assertEqual(item['envelope']['records'], 3)
        self.assertEqual(node['outputs']['source']['row_count'], 0)
        self.assertEqual(node['outputs']['quarantine']['row_count'], 3)
        output = node['outputs']['quarantine']
        with self.store.connect() as conn:
            values = conn.execute(sql.SQL('SELECT * FROM {} ORDER BY source_record').format(
                sql.Identifier(output['table_schema'],output['table_name']))).fetchall()
        self.assertEqual(values, [(item['input_id'],f'row:{n}','territory_excluded','excluded',1,None) for n in (1,2,3)])
        self.assertNotIn('invented-excluded-secret', repr(values))
        reused = self.run_intake(workers=1)
        self.assertEqual(next(row for row in reused['nodes'] if row['role']==node['role'])['decision'],'verified_reuse')

    def test_stored_exclusion_corruption_fails_without_leaking_named_cursors(self):
        result = self.run_intake(workers=1)
        item = self.item()
        node = next(row for row in result['nodes'] if row['role']=='I:'+item['role'])
        tables = {role:(output['table_schema'],output['table_name']) for role,output in node['outputs'].items()}
        grant = next(grant for grant in self.lock['grants'] if grant['id']==item['grant_id'])
        edits = [('count', 2), ('source_record', 'row:'+'9'*100),
                 ('diagnostic_reference','invented-excluded-secret'), ('rule_id','unexpected_rule')]
        with self.store.connect() as conn:
            # Corrupt private copies, leaving admitted append-only evidence intact.
            copied = {}
            for role,table in tables.items():
                name = 'independent_ons_' + role
                conn.execute(sql.SQL('CREATE TEMP TABLE {} AS SELECT * FROM {}').format(
                    sql.Identifier(name),sql.Identifier(*table)))
                copied[role] = ('pg_temp',name)
            tables = copied
            for field,value in edits:
                with self.subTest(field=field):
                    with self.assertRaises(V4Error) as raised:
                        with conn.transaction():
                            conn.execute(sql.SQL('UPDATE {} SET {}=%s').format(sql.Identifier(*tables['quarantine']),sql.Identifier(field)),(value,))
                            native_ons_intake.validate(conn,self.root,item,tables,scope=self.lock['scope'],grant=grant)
                    self.assertEqual(raised.exception.code,'provenance_broken')
                    self.assertNotIn('invented-excluded-secret',str(raised.exception))
                    self.assertEqual(conn.execute("SELECT count(*) FROM pg_cursors WHERE name IN ('v4_native_ons_source','v4_native_ons_quarantine')").fetchone()[0],0)
                    native_ons_intake.validate(conn,self.root,item,tables,scope=self.lock['scope'],grant=grant)
            with self.assertRaises(V4Error):
                with conn.transaction():
                    conn.execute(sql.SQL('INSERT INTO {} SELECT * FROM {}').format(sql.Identifier(*tables['quarantine']),sql.Identifier(*tables['quarantine'])))
                    native_ons_intake.validate(conn,self.root,item,tables,scope=self.lock['scope'],grant=grant)

    def test_changed_member_after_first_yield_fails_before_receipt(self):
        item = self.item()
        path = self.root/item['acquisition']['path']
        original = path.read_bytes()
        receipt = {}
        reader = native_ons_intake.read_member(self.root,item,receipt=receipt)
        self.assertEqual(next(reader)[0],1)
        path.write_bytes(original.replace(b'AB1 2AA',b'AB1 2AB'))
        with self.assertRaises(V4Error) as raised:
            list(reader)
        self.assertEqual(raised.exception.code,'input_changed_during_read')
        self.assertEqual(receipt,{})
        path.write_bytes(original)
        self.assertEqual(len(list(native_ons_intake.read_member(self.root,item))),5)

    def test_locked_byte_count_record_count_and_digest_are_checked_at_eof(self):
        original = self.item()
        for field,bad in (('bytes',original['envelope']['bytes']+1),('records',original['envelope']['records']+1),('member_sha256','0'*64)):
            item = deepcopy(original); item['envelope'][field] = bad
            receipt = {}
            reader = native_ons_intake.read_member(self.root,item,receipt=receipt)
            self.assertEqual(next(reader)[0],1)
            with self.subTest(field=field), self.assertRaises(V4Error) as raised:
                list(reader)
            self.assertEqual(raised.exception.code,'input_digest_mismatch')
            self.assertEqual(receipt,{})

    def test_duplicate_onspd_original_member_is_refused_before_source_reads(self):
        duplicate = deepcopy(self.item('onspd',self.request))
        duplicate['role'] += '.duplicate'
        duplicate['envelope']['role'] += '.duplicate'
        duplicate['acquisition']['path'] += '.duplicate'
        self.request['inputs'].append(duplicate)
        self.request['inputs'].sort(key=lambda item:item['role'])
        self.request['grants'][0]['roles'].append(duplicate['role'])
        self.request['grants'][0]['roles'].sort()
        with patch.object(manifest,'audit_member',side_effect=AssertionError('duplicate member reached source bytes')):
            with self.assertRaises(V4Error) as raised:
                self.resolve()
        self.assertEqual(raised.exception.code,'source_roster_mismatch')

    def test_later_build_date_does_not_reidentify_native_publication_or_input_epochs(self):
        before = {item['role']:item for item in self.lock['inputs'] if manifest.is_native_ons(item)}
        self.request['as_of'] = '2027-01-19'
        for item in self.request['inputs']:
            if not manifest.is_native_ons(item):
                item['envelope']['coverage']['source_epoch'] = '2027-01-01'
        self.resolve()
        for item in self.lock['inputs']:
            if not manifest.is_native_ons(item):
                continue
            old = before[item['role']]
            self.assertEqual(item['input_id'],old['input_id'])
            self.assertEqual(item['parser'],old['parser'])
            self.assertEqual(item['envelope']['coverage'],old['envelope']['coverage'])
        nsul = self.item()['parser']['release']
        self.assertEqual(nsul,{'publication_month':'2026-09','addressbase_epoch':128,
                              'addressbase_release_date':'2026-06-25','code_point_open_month':'2026-05'})
        self.assertEqual(self.item('onspd')['parser']['release'],{'publication_month':'2026-11'})


if __name__ == '__main__':
    unittest.main()
