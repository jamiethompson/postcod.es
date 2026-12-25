"""Real SQL proof of fences, atomic admission and immutable recovery history."""
from contextlib import ExitStack
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest
import uuid
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'pipeline/src'))
sys.path.insert(0,str(ROOT/'scripts/v4_registry'))
from pipeline.v4.errors import V4Error
from pipeline.v4 import canonical, policy, service, stage_validation
from pipeline.v4.store import PostgresStore,engine_fingerprint,normalize_postgis_version
import harness
from v4_m2_store_fixture import database,register_grants
from v4_policy_fixture import make_request
from psycopg import sql, errors
from psycopg.types.json import Jsonb


class FingerprintTests(unittest.TestCase):
    def test_physical_proj_locations_do_not_enter_engine_identity(self):
        one='POSTGIS="3.6.2" PROJ="9.7.1 NETWORK_ENABLED=OFF USER_WRITABLE_DIRECTORY=/one location/proj DATABASE_PATH=/one/proj.db"'
        two=one.replace('/one location/proj','/another/cache').replace('/one/proj.db','/different/proj.db')
        self.assertEqual(normalize_postgis_version(one),normalize_postgis_version(two))
        self.assertIn('NETWORK_ENABLED=OFF',normalize_postgis_version(one))
        self.assertNotEqual(normalize_postgis_version(one),normalize_postgis_version(one.replace('9.7.1','9.7.2')))


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'),'Select owned PostgreSQL 18 tools')
class StoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.stack=ExitStack(); cls.addClassCleanup(cls.stack.close)
        cls.lab=cls.stack.enter_context(harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])))

    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(prefix='m2-store-'); self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name).resolve()
        self.dsn,self.target=database(self.lab,self.root)
        spec=make_request(self.root); path=self.root/'request.json'; path.write_text(json.dumps(spec))
        self.lock=service.resolve_lock(path,environment='lab',root=self.root)
        self.plan=service.plan_lock(self.write_lock(),environment='lab',root=self.root)
        self.node=self.plan['nodes'][0]
        self.store=PostgresStore(self.dsn,self.target)
        self.run=str(uuid.uuid4())
        with self.store.connect() as conn:
            register_grants(conn,self.lock)
            self.store.register_run(conn,self.lock,run_id=self.run,checkout='a'*40,actor='fixture_owner')

    def write_lock(self):
        path=self.root/'lock.json'; service.write_lock(self.lock,path); return path

    def materialize_policy(self,conn,claim,*,decision='allow'):
        tables=self.store.private_tables(claim,'P'); table=sql.Identifier(*tables['policy'])
        conn.execute(sql.SQL('CREATE TABLE {}(grant_digest text NOT NULL,decision text NOT NULL,purposes jsonb NOT NULL,territories jsonb NOT NULL,fields jsonb NOT NULL,roles jsonb NOT NULL)').format(table))
        from pipeline.v4.canonical import canonical_digest
        grant=self.lock['grants'][0]
        conn.execute(sql.SQL('INSERT INTO {} VALUES(%s,%s,%s,%s,%s,%s)').format(table),(canonical_digest(grant),decision,Jsonb(grant['purposes']),Jsonb(grant['territories']),Jsonb(grant['fields']),Jsonb(grant['roles'])))
        return tables

    def commit(self,claim,*,decision='allow'):
        with self.store.connect() as conn:
            return self.store.commit_materialization(conn,self.node,claim,self.materialize_policy(conn,claim,decision=decision),self.lock)

    def test_expiry_during_validation_rolls_back_admission(self):
        original_claim = self.store.acquire(self.run, self.node, owner='original')
        admitted = self.commit(original_claim)
        for field, code in [('valid_until', 'grant_expired'), ('review_due', 'grant_review_required')]:
            with self.subTest(field=field):
                grant = self.lock['grants'][0]
                boundary = grant[field]
                future = canonical.instant(boundary) + timedelta(seconds=1)
                original = stage_validation.validate
                clock = [policy.operation_time()]
                def validate(*args, **kwargs):
                    original(*args, **kwargs)
                    clock[0] = future
                claim = self.store.acquire(self.run, self.node, owner='expiry')
                with patch.object(stage_validation, 'validate', side_effect=validate), patch.object(policy, 'operation_time', side_effect=lambda: clock[0]):
                    with self.assertRaises(V4Error) as caught:
                        self.commit(claim)
                self.assertEqual(caught.exception.code, code)
                with self.store.connect() as conn:
                    self.store.check_fence(conn, claim)
                    pointer = conn.execute('SELECT materialization_id::text, state FROM v4_meta.node_admission WHERE node_key=%s',
                                           (self.node['node_key'],)).fetchone()
                    self.assertEqual(pointer, (admitted['materialization_id'], 'admitted'))
                    self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization').fetchone()[0], 1)
                    self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.release').fetchone()[0], 0)
                self.store.fail_attempt(claim, code)

    def test_review_due_at_final_fence_undoes_receipt_writes(self):
        claim = self.store.acquire(self.run, self.node, owner='late_expiry')
        check_fence = self.store.check_fence
        clock = [policy.operation_time()]

        def check_after_receipt(conn, claim):
            check_fence(conn, claim)
            if conn.execute('SELECT EXISTS(SELECT 1 FROM v4_meta.materialization)').fetchone()[0]:
                clock[0] = canonical.instant(self.lock['grants'][0]['review_due'])

        with patch.object(self.store, 'check_fence', side_effect=check_after_receipt), \
             patch.object(policy, 'operation_time', side_effect=lambda: clock[0]):
            with self.assertRaises(V4Error) as caught:
                self.commit(claim)
        self.assertEqual(caught.exception.code, 'grant_review_required')
        with self.store.connect() as conn:
            check_fence(conn, claim)
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization').fetchone()[0], 0)
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.node_admission').fetchone()[0], 0)

    def test_expiry_after_real_coverage_hash_rolls_back_candidate(self):
        from pipeline.v4 import candidate
        from pipeline.v4.engines import projection
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request
        root = self.root / 'candidate'; root.mkdir()
        dsn, target = database(self.lab, root)
        store = PostgresStore(dsn, target)
        with store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        generate_fixture(root)
        request = root / 'request.json'
        request.write_text(json.dumps(make_request(root, engine_fingerprint=fingerprint)))
        lock = service.resolve_lock(request, environment='lab', root=root)
        path = root / 'lock.json'; service.write_lock(lock, path)
        with store.connect() as conn:
            register_grants(conn, lock)
        # Bind lookup's own coverage function before patching candidate registration.
        original = candidate.coverage_digest
        self.assertIs(projection.coverage_digest, original)
        for field in ('valid_until', 'review_due'):
            clock = [policy.operation_time()]
            def coverage(*args, **kwargs):
                digest = original(*args, **kwargs)
                clock[0] = canonical.instant(lock['grants'][0][field]) + timedelta(seconds=1)
                return digest
            with patch.object(candidate, 'coverage_digest', side_effect=coverage), patch.object(policy, 'operation_time', side_effect=lambda: clock[0]):
                with self.assertRaises(V4Error) as caught:
                    run_lock(dsn, target, path, checkout='a'*40)
            self.assertEqual(caught.exception.code, 'grant_expired' if field == 'valid_until' else 'grant_review_required')
            with store.connect() as conn:
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.release').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.run WHERE candidate_release_id IS NOT NULL').fetchone()[0], 0)

    def test_reuse_checks_one_admission_and_records_hits_on_the_same_connection(self):
        for populated in (False, True):
            if populated:
                claim=self.store.acquire(self.run,self.node,owner='probe')
                self.commit(claim)
            queries=[]
            connections=[]
            original_connect=self.store.connect
            from contextlib import contextmanager
            @contextmanager
            def traced():
                with original_connect() as conn:
                    connections.append(conn.info.backend_pid)
                    class Connection:
                        def execute(inner, query, *args, **kwargs):
                            queries.append(str(query))
                            return conn.execute(query,*args,**kwargs)
                        def __getattr__(inner, name):
                            return getattr(conn,name)
                    yield Connection()
            with patch.object(self.store,'connect',traced), patch.object(self.store,'authorize',wraps=self.store.authorize) as authorize:
                result=self.store.reuse_if_verified(self.run, self.node, self.lock)
            self.assertEqual(len(connections), 1)
            self.assertEqual(sum('INSERT INTO v4_meta.run_node' in query for query in queries), int(populated))
            self.assertEqual(authorize.call_count,1)
            self.assertEqual(sum('SELECT materialization_id,state FROM v4_meta.node_admission' in query for query in queries),1)
            self.assertEqual(result is not None,populated)

    def test_failed_probe_incident_retains_observed_replica_after_replacement(self):
        claim=self.store.acquire(self.run,self.node,owner='first')
        first=self.commit(claim)
        claim=self.store.acquire(self.run,self.node,owner='replacement')
        replacement=self.commit(claim)
        with self.store.connect() as conn:
            conn.execute('UPDATE v4_meta.node_admission SET materialization_id=%s WHERE node_key=%s',
                         (first['materialization_id'],self.node['node_key']))
        original_incident=self.store.incident
        def replace_then_record(key,identifier,code,receipt):
            # A second session replaces admission after the failed probe rolls back.
            with self.store.connect() as conn:
                conn.execute('UPDATE v4_meta.node_admission SET materialization_id=%s WHERE node_key=%s',
                             (replacement['materialization_id'],key))
            return original_incident(key,identifier,code,receipt)
        from pipeline.v4 import materialization
        def blocked_replacement(*args, **kwargs):
            # The protected admission observation must block a second writer
            # throughout physical verification, before rollback releases it.
            with self.assertRaises(errors.LockNotAvailable):
                with self.store.connect() as other:
                    other.execute("SET LOCAL lock_timeout='100ms'")
                    other.execute('UPDATE v4_meta.node_admission SET materialization_id=%s WHERE node_key=%s',
                                  (replacement['materialization_id'],self.node['node_key']))
            raise V4Error('cache_integrity_mismatch','damage','rebuild',4)
        with patch.object(materialization,'verify_relation',side_effect=blocked_replacement), patch.object(self.store,'incident',side_effect=replace_then_record):
            with self.assertRaises(V4Error):
                self.store.reuse_if_verified(self.run, self.node, self.lock)
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT materialization_id::text,state FROM v4_meta.node_admission WHERE node_key=%s',(self.node['node_key'],)).fetchone(),
                             (replacement['materialization_id'],'admitted'))
            self.assertEqual(conn.execute('SELECT materialization_id::text FROM v4_meta.materialization_incident').fetchone()[0],first['materialization_id'])

    def test_ingest_verifier_pins_bytes_and_reconciles_exclusions(self):
        from unittest.mock import patch
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import refresh_request as executable_request
        from pipeline.v4.stage_validation import validate
        root=self.root/'executable'; root.mkdir()
        dsn,target=database(self.lab,root); store=PostgresStore(dsn,target)
        with store.connect() as conn: fingerprint=engine_fingerprint(conn)
        generate_fixture(root)
        import csv
        request_value=executable_request(root,engine_fingerprint=fingerprint)
        directory=next(item for item in request_value['inputs'] if item['role']=='onspd.directory')
        source=root/directory['acquisition']['path']
        with source.open(newline='') as stream:
            reader=csv.DictReader(stream); fieldnames=reader.fieldnames; values=list(reader)
        excluded={**values[0],'pcds':'BT1 1AA','ctry26cd':'N92000002'}
        with source.open('a',newline='') as stream: csv.DictWriter(stream,fieldnames=fieldnames).writerow(excluded)
        request=root/'request.json'; request.write_text(json.dumps(executable_request(root,engine_fingerprint=fingerprint)))
        lock=service.resolve_lock(request,environment='lab',root=root)
        path=root/'resolved.json'; service.write_lock(lock,path)
        with store.connect() as conn: register_grants(conn,lock)
        result=run_lock(dsn,target,path,checkout='a'*40,through='I',workers=2)
        actual=next(row for row in result['nodes'] if row['role']=='I:onspd.directory')
        node=next(row for row in service.plan_lock(path,environment='lab',root=root)['nodes'] if row['role']==actual['role'])
        tables={role:(row['table_schema'],row['table_name']) for role,row in actual['outputs'].items()}
        from copy import deepcopy
        narrow=deepcopy(lock); narrow['scope']['territories']=['GB-ENG']
        with store.connect() as conn:
            with self.assertRaises(V4Error) as caught: validate(conn,node,narrow,tables,{},root=root)
            self.assertEqual(caught.exception.code,'grant_scope_mismatch')
        with store.connect() as conn:
            with self.assertRaises(V4Error) as caught:
                with conn.transaction(force_rollback=True):
                    table=sql.Identifier(*tables['quarantine'])
                    conn.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER USER').format(table))
                    conn.execute(sql.SQL('DELETE FROM {}').format(table))
                    validate(conn,node,lock,tables,{},root=root)
            self.assertEqual(caught.exception.code,'provenance_broken')
        item=next(item for item in lock['inputs'] if item['role']=='onspd.directory')
        original=root/item['acquisition']['path']; raw=original.read_bytes()
        def change_after_audit(*unused): original.write_bytes(raw.replace(b'pcds',b'pcdS',1))
        try:
            with store.connect() as conn:
                with patch('pipeline.v4.stage_validation.manifest.audit_member',side_effect=change_after_audit):
                    with self.assertRaises(V4Error) as caught: validate(conn,node,lock,tables,{},root=root)
                self.assertEqual(caught.exception.code,'input_digest_mismatch')
        finally: original.write_bytes(raw)
        # A D checkpoint with directory references but no evidence rows must
        # fail first admission, rather than relying on a downstream failure.
        with patch('pipeline.v4.engines.directory.Evidence.flush',return_value=None):
            with self.assertRaises(V4Error) as caught: run_lock(dsn,target,path,checkout='a'*40,workers=2)
        self.assertEqual(caught.exception.code,'provenance_broken')
        with store.connect() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM v4_meta.materialization m JOIN v4_meta.node n USING(node_key) WHERE n.manifest->>'stage'='D'").fetchone()[0],0)
        # JSONB can contain floats that are forbidden by canonical JSON. This
        # is stored damage, not a new user document error.
        table=sql.Identifier(*tables['source'])
        with store.connect() as conn:
            conn.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER USER').format(table))
            conn.execute(sql.SQL("UPDATE {} SET fields=%s WHERE row_number=1").format(table),(Jsonb({"bad":1.5}),))
            conn.execute(sql.SQL('ALTER TABLE {} ENABLE TRIGGER USER').format(table))
        with self.assertRaises(V4Error) as caught: store.reuse_if_verified(result['run_id'], node, lock)
        self.assertEqual((caught.exception.code,caught.exception.exit_code),('cache_integrity_mismatch',4))
        with store.connect() as conn:
            self.assertEqual(conn.execute('SELECT state FROM v4_meta.node_admission WHERE node_key=%s',(node['node_key'],)).fetchone()[0],'quarantined')
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident WHERE node_key=%s',(node['node_key'],)).fetchone()[0],1)

    def test_full_candidate_matches_array_oracle_at_ten_times_the_lineage(self):
        from pipeline.v4 import candidate, canonical, stage_validation
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import refresh_request
        from psycopg.rows import dict_row

        def previous_array_digest(conn, table):
            with conn.cursor(row_factory=dict_row) as cursor:
                rows = cursor.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(*table))).fetchall()
            return canonical.canonical_digest(sorted(rows, key=lambda row: row["record_id"]))

        base_count = 0
        for factor in (1, 10):
            root = self.root / str(factor)
            root.mkdir()
            dsn, target = database(self.lab, root)
            store = PostgresStore(dsn, target)
            with store.connect() as conn:
                fingerprint = engine_fingerprint(conn)
            generate_fixture(root)
            # Each unmatched name contributes exactly one source claim. Keep
            # answers and property fan-out fixed while growing the final hash.
            with (root / "inputs/names.csv").open("a") as stream:
                for i in range((factor - 1) * base_count):
                    stream.write(f"osgb{100000+i},Named Road,Unlinked Road,LN1\n")
            request = root / "request.json"
            request.write_text(json.dumps(refresh_request(root, engine_fingerprint=fingerprint)))
            lock = service.resolve_lock(request, environment="lab", root=root)
            path = root / "resolved.json"
            service.write_lock(lock, path)
            with store.connect() as conn:
                register_grants(conn, lock)

            visits = {}
            original = stage_validation.validate
            def counted(conn, node, *args, **kwargs):
                # Keep the connection objects to prevent address reuse.
                seen = visits.setdefault(conn, [])
                seen.append(node["node_key"])
                return original(conn, node, *args, **kwargs)

            with patch.object(stage_validation, "validate", counted):
                actual = run_lock(dsn, target, path, checkout="a"*40, workers=1 if factor == 1 else 2)
            count = actual["outputs"]["lineage"]["row_count"]
            base_count = base_count or count
            self.assertEqual(count, factor * base_count)
            # Every admission in the final transaction is verified once, even
            # when several downstream stages depend on the same parent.
            self.assertEqual(list(visits.values())[-1], [n["node_key"] for n in actual["nodes"]])
            with self.subTest(inspection_lineage_rows=count):
                self.assert_inspection_reads_each_copy_once(dsn, target, path, actual)
            with store.connect() as conn, patch.object(candidate, "coverage_digest", previous_array_digest):
                oracle = candidate.candidate_identity(conn, lock, actual)
                self.assertEqual(oracle["capability_descriptor"], actual["capability_descriptor"])
                self.assertEqual(oracle["release_claim"], actual["release_claim"])
                self.assertEqual(oracle["release_id"], actual["release_id"])

    def assert_inspection_reads_each_copy_once(self, dsn, target, path, built):
        from pipeline.v4 import materialization
        from pipeline.v4.executor import inspect_run

        # Several results depend on the same inputs. Count actual checks, not
        # calls to verified(), which also handles already checked copies.
        with patch.object(stage_validation, "validate", wraps=stage_validation.validate) as validate, \
             patch.object(materialization, "verify_relation", wraps=materialization.verify_relation) as verify:
            inspected = inspect_run(dsn, target, path, built["run_id"])

        expected = {node["role"]: node for node in built["nodes"]}
        self.assertEqual(inspected["release_id"], built["release_id"])
        self.assertCountEqual([node["role"] for node in inspected["nodes"]], expected)
        for node in inspected["nodes"]:
            for field in ("node_key", "materialization_id", "decision", "lineage_sha256", "outputs"):
                self.assertEqual(node[field], expected[node["role"]][field])

        tables = [(out["table_schema"], out["table_name"])
                  for node in expected.values() for out in node["outputs"].values()]
        self.assertEqual((validate.call_count, verify.call_count), (len(expected), len(tables)))
        self.assertCountEqual([call.args[2] for call in verify.call_args_list], tables)

    def test_inspection_refuses_permission_that_expires_during_the_last_check(self):
        from pipeline.v4 import manifest
        from pipeline.v4.executor import inspect_run

        result = self.commit(self.store.acquire(self.run, self.node, owner="original"))
        with self.store.connect() as conn:
            self.store.record_run_node(conn, self.run, result)
        for deadline, code in (("valid_until", "grant_expired"), ("review_due", "grant_review_required")):
            with self.subTest(deadline=deadline):
                now = policy.operation_time()
                check_roster = manifest.check_roster

                def walk_directory(*args, **kwargs):
                    nonlocal now
                    check_roster(*args, **kwargs)
                    if validate.called:
                        now = canonical.instant(self.lock["grants"][0][deadline])

                with patch.object(stage_validation, "validate", wraps=stage_validation.validate) as validate, \
                     patch.object(manifest, "check_roster", walk_directory), \
                     patch.object(policy, "operation_time", side_effect=lambda: now):
                    with self.assertRaises(V4Error) as caught:
                        inspect_run(self.dsn, self.target, self.root / "lock.json", self.run)
                self.assertEqual(caught.exception.code, code)


    def test_nested_cached_usrn_array_is_quarantined_as_physical_damage(self):
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request as executable_request
        root=self.root/'executable'; root.mkdir()
        dsn,target=database(self.lab,root); store=PostgresStore(dsn,target)
        with store.connect() as conn: fingerprint=engine_fingerprint(conn)
        generate_fixture(root)
        request=root/'request.json'; request.write_text(json.dumps(executable_request(root,engine_fingerprint=fingerprint)))
        lock=service.resolve_lock(request,environment='lab',root=root)
        path=root/'resolved.json'; service.write_lock(lock,path)
        with store.connect() as conn: register_grants(conn,lock)
        result=run_lock(dsn,target,path,checkout='a'*40,workers=2)
        actual=next(row for row in result['nodes'] if row['role']=='R')
        node=next(row for row in service.plan_lock(path,environment='lab',root=root)['nodes'] if row['role']=='R')
        output=actual['outputs']['ranked']; table=sql.Identifier(output['table_schema'],output['table_name'])
        with store.connect() as conn:
            conn.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER USER').format(table))
            conn.execute(sql.SQL("UPDATE {} SET usrns=%s WHERE postcode_norm=(SELECT min(postcode_norm) FROM {})").format(table,table),(Jsonb([[]]),))
            conn.execute(sql.SQL('ALTER TABLE {} ENABLE TRIGGER USER').format(table))
        with self.assertRaises(V4Error) as caught: store.reuse_if_verified(result['run_id'], node, lock)
        self.assertEqual((caught.exception.code,caught.exception.exit_code),('cache_integrity_mismatch',4))
        with store.connect() as conn:
            self.assertEqual(conn.execute('SELECT state FROM v4_meta.node_admission WHERE node_key=%s',(node['node_key'],)).fetchone()[0],'quarantined')
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident WHERE node_key=%s',(node['node_key'],)).fetchone()[0],1)

    def test_engine_fingerprint_and_fresh_verified_reuse(self):
        with self.store.connect() as conn:
            fingerprint=engine_fingerprint(conn)
            self.assertEqual(fingerprint['postgres_version_num']//10000,18)
            self.assertEqual(set(fingerprint),{'postgres_version_num','postgis_full_version','server_encoding','lc_collate','lc_ctype'})
        claim=self.store.acquire(self.run,self.node,owner='one')
        result=self.commit(claim)
        self.assertEqual(result['decision'],'materialized')
        with self.store.connect() as conn:
            cached=self.store.verified(conn,self.node,self.lock)
            self.assertEqual(cached['semantic_sha256'],result['semantic_sha256'])
            with self.assertRaises(Exception):
                conn.execute(sql.SQL('DELETE FROM {}').format(sql.Identifier(*self.store.private_tables(claim,'P')['policy'])))
            conn.rollback()

    def test_exclusive_lease_heartbeat_expiry_and_stale_commit(self):
        claim=self.store.acquire(self.run,self.node,owner='one',lease_timeout_ms=100)
        with self.assertRaises(V4Error): self.store.acquire(self.run,self.node,owner='two')
        with self.store.connect() as conn:
            with self.assertRaises(V4Error) as caught:
                self.store.commit_materialization(conn,{**self.node,'node_key':'f'*64},claim,{},self.lock)
            self.assertEqual(caught.exception.code,'lease_conflict')
        renewed=self.store.heartbeat(claim,lease_timeout_ms=150)
        self.assertEqual(renewed['fence'],claim['fence'])
        time.sleep(.2)
        newer=self.store.acquire(self.run,self.node,owner='two')
        self.assertGreater(newer['fence'],claim['fence'])
        with self.assertRaises(V4Error) as caught: self.commit(claim)
        self.assertEqual(caught.exception.exit_code,6)
        self.assertEqual(self.commit(newer)['decision'],'materialized')

    def test_failed_materialization_is_atomic_and_retryable(self):
        claim=self.store.acquire(self.run,self.node,owner='one')
        table=self.store.private_tables(claim,'P')['policy']
        with self.assertRaises(RuntimeError):
            with self.store.connect() as conn:
                self.materialize_policy(conn,claim)
                raise RuntimeError('simulated worker loss')
        self.store.fail_attempt(claim,'fixture_failure')
        with self.store.connect() as conn:
            self.assertIsNone(conn.execute('SELECT to_regclass(%s)',('.'.join(table),)).fetchone()[0])
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization').fetchone()[0],0)
        retry=self.store.acquire(self.run,self.node,owner='two')
        self.assertEqual(self.commit(retry)['decision'],'materialized')

    def test_corruption_quarantines_and_equal_rebuild_repairs_without_rewriting(self):
        first=self.commit(self.store.acquire(self.run,self.node,owner='one'))
        old=first['outputs']['policy']
        table=sql.Identifier(old['table_schema'],old['table_name'])
        with self.store.connect() as conn:
            conn.execute(sql.SQL('ALTER TABLE {} DISABLE TRIGGER USER').format(table))
            conn.execute(sql.SQL("UPDATE {} SET decision='deny'").format(table))
            conn.execute(sql.SQL('ALTER TABLE {} ENABLE TRIGGER USER').format(table))
        with self.assertRaises(V4Error) as caught: self.store.reuse_if_verified(self.run, self.node, self.lock)
        self.assertEqual(caught.exception.code,'cache_integrity_mismatch')
        repaired=self.commit(self.store.acquire(self.run,self.node,owner='repair'))
        self.assertEqual(repaired['decision'],'recovered')
        self.assertEqual(repaired['semantic_sha256'],first['semantic_sha256'])
        self.assertNotEqual(repaired['outputs']['policy']['table_name'],old['table_name'])
        self.assertEqual(self.store.reuse_if_verified(self.run, self.node, self.lock)['materialization_id'],repaired['materialization_id'])
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident').fetchone()[0],1)
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization').fetchone()[0],2)
            self.assertEqual(conn.execute(sql.SQL('SELECT decision FROM {}').format(table)).fetchone()[0],'deny')

    def test_replay_preserves_node_and_different_result_records_incident(self):
        first=self.commit(self.store.acquire(self.run,self.node,owner='one'))
        second=self.commit(self.store.acquire(self.run,self.node,owner='two'))
        self.assertEqual(second['decision'],'replayed')
        self.assertEqual(first['semantic_sha256'],second['semantic_sha256'])
        with self.store.connect() as conn: self.store.record_run_node(conn,self.run,first)
        from pipeline.v4.executor import inspect_run
        inspected=inspect_run(self.dsn,self.target,self.root/'lock.json',self.run)
        self.assertEqual(inspected['nodes'][0]['materialization_id'],first['materialization_id'])
        self.assertEqual(inspected['nodes'][0]['outputs'],first['outputs'])
        self.assertTrue(inspected['nodes'][0]['superseded'])
        from unittest.mock import patch
        # Inject a differing output-set receipt to exercise the durable incident
        # path independently of the policy stage's exact declaration check.
        with patch('pipeline.v4.store.physical.summarize',return_value=('0'*64,first['lineage_sha256'],'f'*64)):
            changed=self.commit(self.store.acquire(self.run,self.node,owner='three'))
        self.assertEqual(changed['decision'],'determinism_incident')
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT semantic_hash FROM v4_meta.node').fetchone()[0],first['semantic_sha256'])
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization').fetchone()[0],3)
            self.assertEqual(conn.execute('SELECT state FROM v4_meta.node_admission').fetchone()[0],'quarantined')
            original_incident=conn.execute('SELECT incident_id FROM v4_meta.node_admission').fetchone()[0]
        with self.assertRaises(V4Error) as caught: self.store.reuse_if_verified(self.run, self.node, self.lock)
        self.assertEqual(caught.exception.code,'determinism_incident')
        with self.assertRaises(V4Error) as caught: self.store.acquire(self.run,self.node,owner='ordinary_policy_retry')
        self.assertEqual(caught.exception.code,'determinism_incident')
        with self.store.connect() as conn:
            self.assertEqual(conn.execute('SELECT incident_id FROM v4_meta.node_admission').fetchone()[0],original_incident)
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_meta.materialization_incident').fetchone()[0],1)

if __name__=='__main__': unittest.main()
