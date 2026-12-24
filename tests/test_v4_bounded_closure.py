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
