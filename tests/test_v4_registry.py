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

    def test_completed_nodes_and_sealed_release_are_immutable(self):
        self.migrate()
        self.query("INSERT INTO v4_meta.node(node_key,manifest,schema_digest,state,storage_uri,row_count,physical_hash,semantic_hash,lineage_hash) VALUES(repeat('a',64),'{}',repeat('c',64),'complete','fixture://node',0,repeat('d',64),repeat('e',64),repeat('f',64))")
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
