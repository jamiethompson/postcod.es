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

    def make_graph(self, depth):
        """A chain with two distinct roles to an older shared ancestor."""
        from uuid import uuid4
        from pipeline.v4.canonical import canonical_digest
        from pipeline.v4.engines.common import create_tables, insert
        from pipeline.v4.lineage import evidence_id

        grant = {'id': 'invented-closure-grant'}
        lock = {'grants': [grant], 'inputs': [{'input_id': '1' * 64, 'grant_id': grant['id']}]}
        grant_digests = [canonical_digest(grant)]
        evidence, edges = [], []
        for number in range(depth + 1):
            parents = [] if number == 0 else sorted([
                {'role': 'previous', 'parent_evidence_id': evidence[-1]['evidence_id']},
                {'role': 'shared_first', 'parent_evidence_id': evidence[(number - 1) // 2]['evidence_id']},
                {'role': 'shared_second', 'parent_evidence_id': evidence[(number - 1) // 2]['evidence_id']},
            ], key=lambda row: (row['role'], row['parent_evidence_id']))
            claim = dict(input_id='1' * 64 if number == 0 else None,
                         source_record='row:1' if number == 0 else None,
                         method='invented_closure/1', parents=parents,
                         facts={'node': number}, grant_digests=grant_digests)
            identifier = evidence_id({'schema': 'v4.evidence/1', **claim})
            evidence.append({'evidence_id': identifier, **claim})
            edges.extend({'evidence_id': identifier, **parent} for parent in parents)
        tables = {kind: ('v4_work', 'graph_' + uuid4().hex + '_' + kind)
                  for kind in ('evidence', 'parent', 'influence')}
        create_tables(self.conn, tables)
        insert(self.conn, tables, 'evidence', evidence)
        insert(self.conn, tables, 'parent', edges)
        insert(self.conn, tables, 'influence', [dict(subject_kind='postcode', subject_id='AB11AA',
            evidence_id=evidence[-1]['evidence_id'], purpose='public_lookup', decision='included', reason_codes=[])])
        return lock, tables, evidence

    def test_empty_graph_is_valid_with_and_without_flattening(self):
        from pipeline.v4.engines.closure import lineage_rows
        for flatten in (True, False):
            with self.subTest(flatten=flatten):
                self.assertEqual(list(lineage_rows(self.conn, {'grants': [], 'inputs': []},
                                                  {}, flatten=flatten)), [])

    def test_deep_shared_ancestry_preserves_every_flattened_record_and_role(self):
        from pipeline.v4.canonical import canonical_bytes
        from pipeline.v4.engines.closure import lineage_rows
        from test_v4_matching_scale import reference
        for depth in (12, 120):
            with self.subTest(depth=depth):
                lock, tables, _ = self.make_graph(depth)
                parents = {'graph': tables, 'same_relations_again': tables}
                expected = reference('projection').lineage_rows(self.conn, lock, parents)
                actual = list(lineage_rows(self.conn, lock, parents))
                self.assertEqual(sorted(map(canonical_bytes, actual)), sorted(map(canonical_bytes, expected)))
                self.assertEqual(len([row for row in actual if row['kind'] == 'parent']), 3 * depth)
                self.assertEqual(list(lineage_rows(self.conn, lock, parents, flatten=False)), [])

    def test_deeper_histories_do_not_multiply_queries_or_rows_read(self):
        """A single client statement can still read the whole graph at every level."""
        from unittest.mock import patch
        from pipeline.v4.engines.closure import lineage_rows

        def measure(depth):
            lock, tables, _ = self.make_graph(depth)
            execute = self.conn.execute
            rows_read = None

            def observe(statement, *args, **kwargs):
                nonlocal rows_read
                # The transaction counters disappear when we drop the working tables.
                text = statement if isinstance(statement, str) else statement.as_string(self.conn)
                if rows_read is None and text.startswith('DROP TABLE'):
                    rows_read = execute("""
                        SELECT sum(seq_tup_read + coalesce(idx_tup_fetch, 0))
                        FROM pg_stat_xact_all_tables
                        WHERE schemaname LIKE 'pg_temp_%' AND relname LIKE 'closure_%'
                    """).fetchone()[0]
                return execute(statement, *args, **kwargs)

            with patch.object(self.conn, 'execute', side_effect=observe) as calls:
                self.assertEqual(list(lineage_rows(self.conn, lock, {'graph': tables}, flatten=False)), [])
            self.assertIsNotNone(rows_read)
            self.assertGreater(rows_read, 0)
            return calls.call_count, rows_read

        small_calls, small_reads = measure(32)
        large_calls, large_reads = measure(320)
        self.assertEqual(large_calls, small_calls)
        # Allow twice the reads per claim for different PostgreSQL plans. A scan
        # of all remaining links per generation grows about 100-fold here.
        self.assertLessEqual(large_reads, 20 * small_reads)

    def test_cycle_check_preserves_the_callers_scan_preference(self):
        from pipeline.v4.engines.closure import lineage_rows

        lock, tables, _ = self.make_graph(3)
        for setting in ('on', 'off'):
            with self.subTest(setting=setting):
                self.conn.execute("SELECT set_config('enable_seqscan', %s, true)", (setting,))
                self.assertEqual(list(lineage_rows(self.conn, lock, {'graph': tables}, flatten=False)), [])
                self.assertEqual(self.conn.execute('SHOW enable_seqscan').fetchone()[0], setting)

    def test_self_and_disconnected_cycles_are_rejected_before_flattening(self):
        from unittest.mock import patch
        from pipeline.v4.engines import closure
        from pipeline.v4.engines.common import insert
        from pipeline.v4.errors import V4Error
        for shape in ('self', 'disconnected', 'source_backed'):
            for flatten in (True, False):
                with self.subTest(shape=shape, flatten=flatten):
                    lock, tables, evidence = self.make_graph(3)
                    identifiers = ['a' * 64, 'b' * 64] if shape == 'disconnected' else ['a' * 64]
                    for number, identifier in enumerate(identifiers):
                        parent = {'role': 'cycle', 'parent_evidence_id': identifiers[(number + 1) % len(identifiers)]}
                        parents = [parent]
                        if shape == 'source_backed':
                            parents.append({'role': 'source', 'parent_evidence_id': evidence[0]['evidence_id']})
                        insert(self.conn, tables, 'evidence', [dict(evidence_id=identifier, input_id=None,
                            source_record=None, method='invented_cycle/1', parents=parents,
                            facts={'cycle_id': identifier}, grant_digests=evidence[0]['grant_digests'])])
                        insert(self.conn, tables, 'parent', [{'evidence_id': identifier, **edge} for edge in parents])
                    original = closure.evidence_id

                    def isolated_graph_identity(claim):
                        # A cycle has no first claim to hash. Stub just the circular
                        # identities so the database has to check the actual links.
                        return claim['facts'].get('cycle_id') or original(claim)
                    with patch.object(closure, 'evidence_id', isolated_graph_identity):
                        with self.assertRaises(V4Error) as caught:
                            list(closure.lineage_rows(self.conn, lock, {'graph': tables}, flatten=flatten))
                    self.assertEqual(caught.exception.code, 'lineage_mismatch')
                    self.assertEqual(caught.exception.detail, 'The provenance graph contains a cycle.')
                    self.assertEqual(self.conn.execute('SHOW enable_seqscan').fetchone()[0], 'on')
                    # Failure must leave the caller's transaction/session usable. Temporary
                    # validation relations may live until transaction end, by contract.
                    valid_lock, valid_tables, _ = self.make_graph(2)
                    self.assertEqual(list(closure.lineage_rows(self.conn, valid_lock,
                        {'valid': valid_tables}, flatten=False)), [])

    def test_missing_parent_and_mismatched_edge_fail_for_their_specific_reason(self):
        from psycopg import sql
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.engines.common import table
        from pipeline.v4.errors import V4Error
        for missing_parent in (True, False):
            for flatten in (True, False):
                with self.subTest(missing_parent=missing_parent, flatten=flatten):
                    lock, tables, evidence = self.make_graph(2)
                    self.conn.execute('SAVEPOINT invalid_graph')
                    if missing_parent:
                        self.conn.execute(sql.SQL('DELETE FROM {} WHERE evidence_id=%s').format(table(tables['evidence'])),
                                          (evidence[0]['evidence_id'],))
                        detail = 'An evidence parent is unavailable.'
                    else:
                        self.conn.execute(sql.SQL('DELETE FROM {}').format(table(tables['parent'])))
                        detail = 'Parent edges differ from evidence claims.'
                    with self.assertRaises(V4Error) as caught:
                        list(lineage_rows(self.conn, lock, {'graph': tables}, flatten=flatten))
                    self.assertEqual(caught.exception.code, 'lineage_mismatch')
                    self.assertEqual(caught.exception.detail, detail)
                    self.conn.execute('ROLLBACK TO SAVEPOINT invalid_graph')
                    self.assertEqual(list(lineage_rows(self.conn, lock, {'graph': tables}, flatten=False)), [])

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
