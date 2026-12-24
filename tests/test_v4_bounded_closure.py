"""Compare SQL closure with the retained fixture oracle."""
import os
import unittest

import test_v4_m2_transforms as fixture_module


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires isolated PostgreSQL/PostGIS')
class BoundedClosureTests(unittest.TestCase):
    setUpClass = classmethod(fixture_module.PostgresTransformTests.setUpClass.__func__)
    tearDownClass = classmethod(fixture_module.PostgresTransformTests.tearDownClass.__func__)
    tearDown = fixture_module.PostgresTransformTests.tearDown
    run_fixture = fixture_module.PostgresTransformTests.run_fixture

    def test_sql_closure_matches_all_fixture_claims_and_repeated_parent_tables(self):
        from pipeline.v4.canonical import canonical_bytes
        from pipeline.v4.engines.closure import lineage_rows
        from test_v4_matching_scale import reference
        oracle = reference("projection").lineage_rows
        _, lock, outputs, _ = self.run_fixture()
        parents = {stage: outputs[stage] for stage in ['D','U','N','O','E','S','R']}
        expected = sorted(map(canonical_bytes, oracle(self.conn, lock, parents)))
        parents['repeated'] = outputs['E']
        actual = sorted(map(canonical_bytes, lineage_rows(self.conn, lock, parents)))
        self.assertEqual(actual, expected)

    def test_wide_evidence_deduplicates_without_btree_payload_index(self):
        import hashlib
        from pipeline.v4.canonical import canonical_digest
        from pipeline.v4.engines.common import create_tables, insert
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.lineage import evidence_id
        _, lock, _, _ = self.run_fixture()
        item = lock['inputs'][0]
        grant = next(g for g in lock['grants'] if g['id'] == item['grant_id'])
        facts = {'wide': ''.join(hashlib.sha256(str(n).encode()).hexdigest() for n in range(400))}
        claim = dict(input_id=item['input_id'], source_record='row:1', method='fixture_source/1', parents=[],
                     facts=facts, grant_digests=[canonical_digest(grant)])
        row = {'evidence_id': evidence_id({'schema':'v4.evidence/1', **claim}), **claim}
        tables = {'evidence': ('v4_work','wide_closure_evidence')}
        create_tables(self.conn, tables)
        again = {'evidence': ('v4_work', 'another_wide_evidence')}
        create_tables(self.conn, again)
        for target in (tables, again):
            insert(self.conn, target, 'evidence', [row])
        actual = list(lineage_rows(self.conn, lock, {'first':tables,'again':again}))
        self.assertEqual(len(actual),1)
        self.assertEqual(actual[0]['facts'],facts)

    def test_influence_outside_closure_is_rejected(self):
        from pipeline.v4.engines.common import create_tables, insert
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.errors import V4Error
        _, lock, _, _ = self.run_fixture()
        tables = {'influence': ('v4_work','dangling_closure_influence')}
        create_tables(self.conn,tables)
        insert(self.conn,tables,'influence',[dict(subject_kind='postcode',subject_id='AB11AA',
            evidence_id='missing',purpose='lookup',decision='include',reason_codes=[])])
        with self.assertRaises(V4Error):
            list(lineage_rows(self.conn,lock,{'bad':tables}))

    def test_intermediate_closure_rejects_invalid_subjects_with_valid_evidence(self):
        from psycopg import sql
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.engines.common import table
        from pipeline.v4.errors import V4Error
        _, lock, outputs, _ = self.run_fixture()
        for stage, subject_kind in [('E', 'postcode'), ('R', 'candidate')]:
            with self.subTest(stage=stage):
                self.conn.execute('SAVEPOINT invalid_subject')
                ref = table(outputs[stage]['influence'])
                self.conn.execute(sql.SQL("UPDATE {} SET subject_id='!' WHERE subject_kind=%s").format(ref), (subject_kind,))
                self.assertGreater(self.conn.execute(sql.SQL("SELECT count(*) FROM {} WHERE subject_id='!'").format(ref)).fetchone()[0], 0)
                parents = {key: outputs[key] for key in ['D','U','N','O','E','S','R'][:5 if stage == 'E' else 7]}
                with self.assertRaises(V4Error):
                    list(lineage_rows(self.conn, lock, parents, flatten=False))
                self.conn.execute('ROLLBACK TO SAVEPOINT invalid_subject')
                # A subsequent valid validation in the same session remains usable.
                self.assertEqual(list(lineage_rows(self.conn, lock, parents, flatten=False)), [])

    def test_executor_refuses_invalid_influence_before_first_admission(self):
        import json
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from psycopg import sql
        from pipeline.v4 import service
        from pipeline.v4.engines import postgres
        from pipeline.v4.executor import run_lock
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request
        from pipeline.v4.store import PostgresStore, engine_fingerprint
        from pipeline.v4.errors import V4Error
        from v4_m2_store_fixture import database, register_grants
        for stage, kind in [('E', 'postcode'), ('R', 'candidate')]:
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                root = Path(directory).resolve()
                dsn, target = database(self.lab, root)
                store = PostgresStore(dsn, target)
                with store.connect() as conn:
                    fingerprint = engine_fingerprint(conn)
                generate_fixture(root)
                request = root/'request.json'
                request.write_text(json.dumps(make_request(root, engine_fingerprint=fingerprint)))
                lock = service.resolve_lock(request, environment='lab', root=root)
                path = root/'resolved.json'
                service.write_lock(lock, path)
                with store.connect() as conn:
                    register_grants(conn, lock)
                original = postgres.materialize
                changed = []
                def corrupt(conn, **kwargs):
                    result = original(conn, **kwargs)
                    if kwargs['node']['stage'] == stage:
                        ref = kwargs['tables']['influence']
                        changed.append(ref)
                        conn.execute(sql.SQL("UPDATE {} SET subject_id='!' WHERE ctid=(SELECT ctid FROM {} WHERE subject_kind=%s LIMIT 1)").format(sql.Identifier(*ref), sql.Identifier(*ref)), (kind,))
                    return result
                with patch.object(postgres, 'materialize', corrupt), self.assertRaises(V4Error):
                    run_lock(dsn, target, path, checkout='a'*40, workers=1)
                self.assertEqual(len(changed), 1)
                node = next(n for n in service.plan_lock(path, environment='lab', root=root)['nodes'] if n['role'] == stage)
                with store.connect() as conn:
                    for relation in ('node_admission', 'materialization'):
                        self.assertEqual(conn.execute(sql.SQL('SELECT count(*) FROM v4_meta.{} WHERE node_key=%s').format(sql.Identifier(relation)), (node['node_key'],)).fetchone()[0], 0)
                    self.assertIsNone(conn.execute('SELECT to_regclass(%s)', ('.'.join(changed[0]),)).fetchone()[0])
