"""Offline checks and opt-in real, disposable PostgreSQL 18/PostGIS 3.6 tests."""
import concurrent.futures
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'pipeline/src'))
sys.path.insert(0,str(ROOT/'scripts/v4_registry'))
from pipeline.v4.errors import V4Error
from pipeline.v4 import migrations, registry


class MigrationBundleTests(unittest.TestCase):
    def test_package_sql_is_disjoint_and_transaction_control_is_rejected(self):
        bundle=migrations.discover()
        self.assertEqual(len(bundle),len({m.version for m in bundle}))
        self.assertFalse(any(m.filename in {p.name for p in (ROOT/'pipeline/sql/migrations').glob('*.sql')} for m in bundle))
        for sql in ('BEGIN; SELECT 1; COMMIT;', 'START TRANSACTION;', 'END;','PREPARE TRANSACTION \'x\';'):
            self.assertTrue(migrations.has_transaction_control(sql))
        for sql in ("CREATE FUNCTION f() RETURNS void AS $$ BEGIN RETURN; END $$ LANGUAGE plpgsql;", "-- BEGIN;\n SELECT 'COMMIT;';"):
            self.assertFalse(migrations.has_transaction_control(sql))

    def test_harness_removes_and_restores_all_libpq_routes(self):
        from unittest.mock import patch
        import harness
        hostile={'PGHOSTADDR':'remote','PGSERVICE':'production','PGOPTIONS':'-c search_path=public','PGDATABASE':'live','PATH':'/bin'}
        with patch.dict(os.environ,hostile,clear=True):
            with harness.isolated_libpq():
                self.assertFalse(any(k.startswith('PG') for k in os.environ))
            self.assertEqual(dict(os.environ),hostile)

    def test_duplicate_version_before_connection(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ('0001_a.sql','0001_b.sql'):
                (Path(d)/name).write_text('SELECT 1;')
            with self.assertRaises(V4Error) as caught:
                migrations.migrate('invalid',None,checkout='a'*40,directory=Path(d))
            self.assertEqual(caught.exception.code,'migration_versions_invalid')


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'),'Set V4_TEST_POSTGRES_BIN for private real PostgreSQL tests')
class PostgresRegistryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import harness
        cls.stack=ExitStack()
        cls.lab=cls.stack.enter_context(harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])))
        cls.addClassCleanup(cls.stack.close)

    def setUp(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        import harness
        self.temporary=tempfile.TemporaryDirectory(prefix='v4-target-')
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name).resolve()
        self.database='test_'+os.urandom(8).hex()
        with psycopg.connect(self.lab['dsn'],autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.database)))
        fields=conninfo_to_dict(self.lab['dsn']); fields['dbname']=self.database
        self.dsn=make_conninfo(**fields)
        with psycopg.connect(self.dsn,autocommit=True) as conn:
            conn.execute('CREATE EXTENSION postgis')
        harness.designate(self.root,self.lab,self.database)
        self.target=registry.target('lab',self.root)

    def migrate(self,**kwargs):
        return migrations.migrate(self.dsn,self.target,checkout='a'*40,**kwargs)

    def query(self,sql):
        import psycopg
        with psycopg.connect(self.dsn) as conn:
            cur=conn.execute(sql)
            return cur.fetchall() if cur.description else []

    def bundle(self):
        d=self.root/'migrations'; d.mkdir()
        for m in migrations.discover():
            (d/m.filename).write_text(m.sql)
        return d

    def assert_no_schemas(self):
        self.assertEqual(self.query("SELECT nspname FROM pg_namespace WHERE nspname LIKE 'v4_%' OR nspname='api_v4'"),[])

    def test_fresh_noop_and_ledger_fingerprints(self):
        before=migrations.doctor(self.dsn,self.target)
        self.assertEqual(before['schema_state'],'initialisable')
        first=self.migrate(); second=self.migrate()
        self.assertGreater(first['migrations_applied'],0)
        self.assertEqual(second['migrations_applied'],0)
        self.assertEqual(self.query('SELECT version,filename,sha256,checkout FROM v4_meta.schema_migration ORDER BY version'),
            [(m.version,m.filename,m.sha256,'a'*40) for m in migrations.discover()])
        self.assertEqual(migrations.doctor(self.dsn,self.target)['migrations_pending'],0)
        self.assertEqual(self.query("SELECT availability,active_release_id FROM v4_meta.active"),[('unavailable',None)])

    def test_tampered_or_renamed_applied_file_refused(self):
        self.migrate(); d=self.bundle()
        file=sorted(d.glob('*.sql'))[0]
        original=file.read_bytes(); file.write_bytes(original+b'\n-- changed\n')
        with self.assertRaises(V4Error) as caught: self.migrate(directory=d)
        self.assertEqual(caught.exception.code,'migration_ledger_mismatch')
        file.write_bytes(original); file.rename(file.with_name('0001_renamed.sql'))
        with self.assertRaises(V4Error) as caught: self.migrate(directory=d)
        self.assertEqual(caught.exception.code,'migration_ledger_mismatch')

    def test_failed_ddl_rolls_back_bootstrap_and_pending_upgrade(self):
        d=self.bundle(); (d/'0999_failure.sql').write_text('CREATE TABLE v4_work.partial(id int); SELECT missing_column;')
        with self.assertRaises(V4Error) as caught: self.migrate(directory=d)
        self.assertEqual(caught.exception.exit_code,5); self.assert_no_schemas()
        self.migrate()
        with self.assertRaises(V4Error): self.migrate(directory=d)
        self.assertEqual(self.query("SELECT to_regclass('v4_work.partial')"),[(None,)])
        self.assertEqual(len(self.query('SELECT * FROM v4_meta.schema_migration')),len(migrations.discover()))

    def test_prerequisites_and_dirty_public_refused_before_mutation(self):
        self.query('DROP EXTENSION postgis')
        with self.assertRaises(V4Error) as caught: self.migrate()
        self.assertEqual(caught.exception.code,'prerequisite_unsupported'); self.assert_no_schemas()
        self.query('CREATE EXTENSION postgis'); self.query('CREATE TABLE public.unrelated(id int)')
        with self.assertRaises(V4Error) as caught: self.migrate()
        self.assertEqual(caught.exception.code,'target_not_clean'); self.assert_no_schemas()

    def test_partial_and_empty_ledger_schemas_refused(self):
        self.query('CREATE SCHEMA v4_work')
        with self.assertRaises(V4Error) as caught: self.migrate()
        self.assertEqual(caught.exception.code,'schema_partial')
        self.query('DROP SCHEMA v4_work')
        for schema in registry.SCHEMAS: self.query(f'CREATE SCHEMA {schema}')
        self.query('CREATE TABLE v4_meta.schema_migration(version int,filename text,sha256 text,checkout text)')
        with self.assertRaises(V4Error) as caught: self.migrate()
        self.assertEqual(caught.exception.code,'migration_ledger_empty')
        self.assertEqual(self.query("SELECT count(*) FROM information_schema.tables WHERE table_schema='v4_work'"),[(0,)])

    def test_concurrent_attempts_serialize_and_lock_timeout(self):
        d=self.bundle(); (d/'0999_slow.sql').write_text('SELECT pg_catalog.pg_sleep(0.25);')
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            results=list(pool.map(lambda _:self.migrate(directory=d),range(2)))
        self.assertEqual(sorted(r['migrations_applied'] for r in results),[0,len(migrations.discover(d))])
        import psycopg
        with psycopg.connect(self.dsn) as conn:
            conn.execute('SELECT pg_advisory_xact_lock(%s)',(migrations.LOCK_KEY,))
            with self.assertRaises(V4Error) as caught: self.migrate(directory=d,lock_timeout_ms=50)
            self.assertEqual(caught.exception.exit_code,6)

    def test_public_view_columns_and_empty_singleton(self):
        self.migrate()
        bundle=json.loads((ROOT/'pipeline/src/pipeline/v4/contracts/relation-schemas-v1.json').read_text())
        for view,spec in bundle['public_views'].items():
            columns=self.query(f"SELECT column_name FROM information_schema.columns WHERE table_schema='api_v4' AND table_name='{view}' ORDER BY ordinal_position")
            expected=[f['name'] for f in bundle['relations'][spec['relation']]['fields']]+spec['labels']
            self.assertEqual([r[0] for r in columns],expected)
            count=self.query(f'SELECT count(*) FROM api_v4.{view}')[0][0]
            self.assertEqual(count,1 if view=='release_status' else 0)
        expected_types={'reason_codes':'ARRAY','sources':'ARRAY','territories':'ARRAY','copyright_years':'ARRAY','streets_json':'jsonb','rank':'integer','easting':'integer','northing':'integer','usrn':'bigint'}
        for column,expected in expected_types.items():
            observed=self.query(f"SELECT DISTINCT data_type FROM information_schema.columns WHERE table_schema='api_v4' AND column_name='{column}'")
            self.assertEqual(observed,[(expected,)])
        status=self.query('SELECT availability,active_release_id,dataset_version,effective_policy_digest FROM api_v4.release_status')[0]
        self.assertEqual(status[:3],('unavailable',None,None)); self.assertRegex(status[3],r'^[a-f0-9]{64}$')

    def test_graph_cycles_concurrent_and_repeatable_read_writes(self):
        self.migrate()
        self.query("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state) VALUES(repeat('a',64),'{}',repeat('c',64),'pending'),(repeat('b',64),'{}',repeat('c',64),'pending')")
        import psycopg
        import threading
        barrier=threading.Barrier(2)
        def edge(child,parent):
            try:
                with psycopg.connect(self.dsn) as conn:
                    barrier.wait()
                    conn.execute('INSERT INTO v4_meta.edge(child_key,parent_key,parent_role) VALUES(%s,%s,%s)',(child*64,parent*64,'input'))
                return 'inserted'
            except psycopg.Error: return 'cycle_refused'
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            futures=[pool.submit(edge,'a','b'),pool.submit(edge,'b','a')]
            self.assertEqual(sorted(f.result() for f in futures),['cycle_refused','inserted'])
        self.assertEqual(self.query('SELECT count(*) FROM v4_meta.edge'),[(1,)])
        with psycopg.connect(self.dsn) as conn:
            conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            with self.assertRaises(psycopg.Error):
                conn.execute("INSERT INTO v4_meta.edge(child_key,parent_key,parent_role) VALUES(repeat('a',64),repeat('b',64),'other')")
            conn.rollback()

    def test_completed_node_parent_edges_are_frozen(self):
        self.migrate()
        import psycopg
        self.query("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state) VALUES(repeat('a',64),'{}',repeat('d',64),'pending'),(repeat('b',64),'{}',repeat('d',64),'pending'),(repeat('c',64),'{}',repeat('d',64),'pending')")
        # Pending provenance may be assembled and corrected before completion.
        self.query("INSERT INTO v4_meta.edge VALUES(repeat('a',64),repeat('b',64),'input')")
        self.query("UPDATE v4_meta.edge SET parent_key=repeat('c',64) WHERE child_key=repeat('a',64)")
        self.query("DELETE FROM v4_meta.edge WHERE child_key=repeat('a',64)")
        self.query("INSERT INTO v4_meta.edge VALUES(repeat('a',64),repeat('b',64),'input')")
        self.query("UPDATE v4_meta.node SET state='complete',storage_uri='fixture://node',durability='logged',row_count=0,physical_hash=repeat('e',64),semantic_hash=repeat('f',64),lineage_hash=repeat('d',64) WHERE node_key=repeat('a',64)")
        for sql in ("INSERT INTO v4_meta.edge VALUES(repeat('a',64),repeat('c',64),'other')",
                    "UPDATE v4_meta.edge SET parent_key=repeat('c',64) WHERE child_key=repeat('a',64)",
                    "UPDATE v4_meta.edge SET child_key=repeat('c',64) WHERE child_key=repeat('a',64)",
                    "DELETE FROM v4_meta.edge WHERE child_key=repeat('a',64)"):
            with self.assertRaises(psycopg.Error): self.query(sql)
        self.assertEqual(self.query('SELECT child_key,parent_key,parent_role FROM v4_meta.edge'),[('a'*64,'b'*64,'input')])

    def test_cli_doctor_migrate_noop_and_engine_error_redaction(self):
        import subprocess
        args=['--environment','lab','--root',str(self.root)]
        env={k:v for k,v in os.environ.items() if not k.startswith('PG') and not k.startswith('PIPELINE_') and not k.startswith('POSTCODES_')}
        installed=os.environ.get('V4_INSTALLED_CLI')
        if installed:
            executable=[installed]
            env.pop('PYTHONPATH',None)
        else:
            executable=[sys.executable,'-m','pipeline.cli']
            env['PYTHONPATH']=str(ROOT/'pipeline/src')
        def call(command,dsn=None):
            result=subprocess.run([*executable,'--dsn',dsn or self.dsn,'v4',*command,*args],cwd='/tmp',env=env,capture_output=True,text=True)
            self.assertEqual(result.stderr,'',result.stderr)
            return result,json.loads(result.stdout)
        result,doc=call(['doctor'])
        self.assertEqual(result.returncode,0); self.assertEqual(doc['result']['schema_state'],'initialisable')
        self.assert_no_schemas()
        result,doc=call(['migrate','--checkout','a'*40])
        self.assertEqual(result.returncode,0); self.assertEqual(doc['result']['migrations_applied'],len(migrations.discover()))
        result,doc=call(['migrate','--checkout','a'*40])
        self.assertEqual(result.returncode,0); self.assertEqual(doc['result']['migrations_applied'],0)
        result,doc=call(['doctor'],self.dsn+' password=PASSWORD-CANARY dbname=missing_database')
        self.assertEqual(result.returncode,5); self.assertEqual(doc['error']['code'],'engine_failure')
        self.assertNotIn('PASSWORD-CANARY',result.stdout+result.stderr)
        for receipt in (self.root/'runs').glob('*/command.json'):
            self.assertNotIn('PASSWORD-CANARY',receipt.read_text())

    def test_cli_plan_rechecks_current_grants_and_predicts_metadata_reuse(self):
        import subprocess
        import psycopg
        from psycopg.types.json import Jsonb
        from pipeline.v4 import service,canonical
        from v4_policy_fixture import make_request
        self.migrate()
        spec=make_request(self.root)
        path=self.root/'request.json'; path.write_text(json.dumps(spec))
        resolved=service.resolve_lock(path,environment='lab',root=self.root)
        lock=self.root/'lock.json'; service.write_lock(resolved,lock)
        plan=service.plan_lock(lock,environment='lab',root=self.root)
        env={k:v for k,v in os.environ.items() if not k.startswith('PG') and not k.startswith('PIPELINE_') and not k.startswith('POSTCODES_')}
        installed=os.environ.get('V4_INSTALLED_CLI')
        if installed:
            executable=[installed]; env.pop('PYTHONPATH',None)
        else:
            executable=[sys.executable,'-m','pipeline.cli']; env['PYTHONPATH']=str(ROOT/'pipeline/src')
        def command():
            result=subprocess.run([*executable,'--dsn',self.dsn,'v4','plan','--lock',str(lock),'--environment','lab','--root',str(self.root)],cwd='/tmp',env=env,capture_output=True,text=True)
            self.assertEqual(result.stderr,'',result.stderr)
            return result,json.loads(result.stdout)
        missing,doc=command()
        self.assertEqual(missing.returncode,3,doc)
        self.assertEqual(doc['error']['code'],'grant_review_required')
        grant=spec['grants'][0]
        def register(conn,record):
            digest=canonical.canonical_digest(record)
            conn.execute('''INSERT INTO v4_meta.grant_record(grant_id,revision,scope,purposes,territories,effective_from,effective_to,decision,terms_digest,reviewer,record,grant_digest)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',(record['id'],record['revision'],Jsonb(registry.grant_scope(record)),Jsonb(record['purposes']),record['territories'],record['valid_from'],record['valid_until'],record['decision'],record['terms_sha256'],record['reviewer'],Jsonb(record),digest))
            conn.execute('''INSERT INTO v4_meta.grant_current VALUES(%s,%s,%s) ON CONFLICT(grant_id)
                DO UPDATE SET revision=EXCLUDED.revision,grant_digest=EXCLUDED.grant_digest''',(record['id'],record['revision'],digest))
        with psycopg.connect(self.dsn) as conn:
            register(conn,grant)
            for node in plan['nodes']:
                conn.execute("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state) VALUES(%s,%s,%s,'pending')",(node['node_key'],Jsonb(node['envelope']),node['envelope']['output_schema_digest']))
            for node in plan['nodes']:
                for parent in node['envelope']['dependencies']:
                    if parent['kind']=='node':
                        conn.execute('INSERT INTO v4_meta.edge VALUES(%s,%s,%s)',(node['node_key'],parent['key'],parent['role']))
            for node in plan['nodes']:
                conn.execute("UPDATE v4_meta.node SET state='complete',storage_uri='fixture://metadata-only',durability='logged',row_count=0,physical_hash=repeat('a',64),semantic_hash=repeat('b',64),lineage_hash=repeat('c',64) WHERE node_key=%s",(node['node_key'],))
        result,doc=command()
        self.assertEqual(result.returncode,0,doc)
        self.assertEqual(doc['result']['current_grant_state'],'checked')
        self.assertEqual(sum(n['decision']=='reuse_pending_checks' for n in doc['result']['nodes']),15)
        self.assertTrue(all(n['physical_checks'] for n in doc['result']['nodes'] if n['stage']!='P'))
        self.assertEqual(self.query('SELECT count(*) FROM v4_meta.attempt'),[(0,)])
        revoked={**grant,'revision':'2','decision':'revoked'}
        with psycopg.connect(self.dsn) as conn: register(conn,revoked)
        result,doc=command()
        self.assertEqual(result.returncode,3,doc)
        self.assertEqual(doc['error']['code'],'grant_revoked')

    def test_current_grant_json_cannot_bypass_authoritative_metadata(self):
        self.migrate()
        import psycopg
        from psycopg.types.json import Jsonb
        from pipeline.v4 import canonical
        from unittest.mock import Mock
        from v4_policy_fixture import make_request
        grant=make_request(self.root)['grants'][0]
        # Each forged row satisfies the SQL FK yet contradicts its full record.
        # Remove only the mutable test pointer between cases; immutable evidence
        # remains to model a retained corruption incident.
        for index,field in enumerate(('revision','grant_digest','decision','scope','purposes','territories','effective_from','effective_to','terms_digest','reviewer','scope_boolint','purpose_boolint','scope_non_nfc')):
            with self.subTest(field=field):
                record={**grant,'id':f'fixture-{index}'}
                if field=='scope_non_nfc': record['roles']=['caf\u00e9']
                columns={'grant_id':record['id'],'revision':record['revision'],'grant_digest':canonical.canonical_digest(record),
                    'decision':record['decision'],'scope':registry.grant_scope(record),'purposes':record['purposes'],
                    'territories':record['territories'],'effective_from':record['valid_from'],'effective_to':record['valid_until'],
                    'terms_digest':record['terms_sha256'],'reviewer':record['reviewer']}
                changes={'revision':'2','grant_digest':'0'*64,'decision':'revoked','scope':{},'purposes':{},'territories':['BT'],
                         'effective_from':'2021-01-01T00:00:00Z','effective_to':None,'terms_digest':'0'*64,'reviewer':'wrong-reviewer'}
                changes.update(scope_boolint={**registry.grant_scope(record),'fixture_only':1},purpose_boolint={**record['purposes'],'public_lookup':1},scope_non_nfc={**registry.grant_scope(record),'roles':['cafe\u0301']})
                actual_field={'scope_boolint':'scope','purpose_boolint':'purposes','scope_non_nfc':'scope'}.get(field,field)
                columns[actual_field]=changes[field]
                with psycopg.connect(self.dsn) as conn:
                    conn.execute('''INSERT INTO v4_meta.grant_record(grant_id,revision,scope,purposes,territories,effective_from,effective_to,decision,terms_digest,reviewer,record,grant_digest)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',(columns['grant_id'],columns['revision'],Jsonb(columns['scope']),Jsonb(columns['purposes']),columns['territories'],columns['effective_from'],columns['effective_to'],columns['decision'],columns['terms_digest'],columns['reviewer'],Jsonb(record),columns['grant_digest']))
                    conn.execute('INSERT INTO v4_meta.grant_current VALUES(%s,%s,%s)',(columns['grant_id'],columns['revision'],columns['grant_digest']))
                authorize=Mock()
                with self.assertRaises(V4Error) as caught: registry.planning_records(self.dsn,self.target,authorize=authorize)
                self.assertEqual(caught.exception.code,'grant_registry_integrity_mismatch')
                self.assertEqual(caught.exception.exit_code,4)
                authorize.assert_not_called()
                self.query('DELETE FROM v4_meta.grant_current')

    def test_input_identity_history_and_grant_membership_are_independent(self):
        self.migrate()
        self.query("INSERT INTO v4_meta.grant_record(grant_id,revision,scope,purposes,territories,effective_from,decision,terms_digest,reviewer,record,grant_digest) VALUES('fixture','r1','{}','{}',ARRAY['GB'],'2026-01-01Z','allow',repeat('a',64),'fixture','{}',repeat('b',64)),('fixture','r2','{}','{}',ARRAY['GB'],'2026-01-01Z','allow',repeat('a',64),'fixture','{}',repeat('c',64))")
        # Two semantic parser/mapping/selection identities can share an unchanged
        # publisher member. Neither identity includes the grant revision.
        self.query("INSERT INTO v4_meta.source_file(input_id,role,member,layer,source,source_release,bytes,member_hash,schema_digest,input_envelope) VALUES(repeat('d',64),'part','part.csv',NULL,'fixture','v1',0,repeat('e',64),repeat('f',64),'{}'),(repeat('e',64),'part','part.csv',NULL,'fixture','v1',0,repeat('e',64),repeat('f',64),'{}')")
        self.query("INSERT INTO v4_meta.input_lock VALUES(repeat('a',64),'{}','fixture','{}'),(repeat('b',64),'{}','fixture','{}'),(repeat('c',64),'{}','fixture','{}')")
        self.query("INSERT INTO v4_meta.lock_input VALUES(repeat('a',64),'part',repeat('d',64),'fixture','r1',repeat('b',64)),(repeat('b',64),'part',repeat('d',64),'fixture','r2',repeat('c',64)),(repeat('c',64),'part',repeat('e',64),'fixture','r2',repeat('c',64))")
        self.assertEqual(self.query('SELECT count(DISTINCT input_id),count(*) FROM v4_meta.lock_input'),[(2,3)])
        import psycopg
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            self.query("INSERT INTO v4_meta.lock_input VALUES(repeat('a',64),'wrong',repeat('d',64),'fixture','r1',repeat('c',64))")

    def test_service_and_explicit_endpoint_selection_match_identity(self):
        # Named libpq service definitions are a supported explicit connection.
        from unittest.mock import patch
        service=self.root/'pg_service.conf'
        service.write_text(f"[v4_lab]\nhost={self.lab['host']}\nport=5432\ndbname={self.database}\nuser={self.lab['user']}\n")
        with patch.dict(os.environ,{'PGSERVICEFILE':str(service)}):
            result=migrations.doctor('service=v4_lab',self.target)
            self.assertEqual(result['schema_state'],'initialisable')

    def test_completed_nodes_and_sealed_release_are_immutable(self):
        self.migrate()
        self.query("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state,storage_uri,durability,row_count,physical_hash,semantic_hash,lineage_hash) VALUES(repeat('a',64),'{}',repeat('c',64),'complete','fixture://node','logged',0,repeat('d',64),repeat('e',64),repeat('f',64))")
        self.query("INSERT INTO v4_meta.input_lock(lock_digest,manifest,profile,scope) VALUES(repeat('c',64),'{}','fixture','{}')")
        self.query("INSERT INTO v4_meta.release(release_id,scope,contract_digest,lock_hash,root_keys,projection_manifests,qa_report_digest,eligibility,sealed) VALUES(repeat('a',64),'{}',repeat('b',64),repeat('c',64),'{}','{}',repeat('d',64),'unknown',true)")
        import psycopg
        for sql in ("UPDATE v4_meta.node SET row_count=1", "DELETE FROM v4_meta.node", "UPDATE v4_meta.release SET sealed=false", "DELETE FROM v4_meta.release"):
            with self.assertRaises(psycopg.Error): self.query(sql)
        # Two distinct full digests cannot share the same shortened SQL suffix.
        with self.assertRaises(psycopg.errors.UniqueViolation):
            self.query("INSERT INTO v4_meta.release(release_id,scope,contract_digest,lock_hash,root_keys,projection_manifests,qa_report_digest,eligibility) VALUES(repeat('a',24)||repeat('b',40),'{}',repeat('b',64),repeat('c',64),'{}','{}',repeat('d',64),'unknown')")
        self.assertEqual(self.query('SELECT dataset_version FROM v4_meta.release'),[('v4_'+'a'*24,)])

    def test_mismatched_target_and_ambiguous_dsns_refused(self):
        from dataclasses import replace
        bad=replace(self.target,designation={**self.target.designation,'system_identifier':'1'})
        with self.assertRaises(V4Error) as caught:
            migrations.migrate(self.dsn,bad,checkout='a'*40)
        self.assertEqual(caught.exception.code,'target_identity_mismatch'); self.assert_no_schemas()
        for dsn in (None,'dbname=postgres','host=one,two port=5432 dbname=postgres user=someone'):
            with self.assertRaises(V4Error):
                with registry.connection(dsn): self.fail('unsafe target connected')
        self.assert_no_schemas()


if __name__=='__main__': unittest.main()
