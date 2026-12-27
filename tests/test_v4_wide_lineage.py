"""A wide shared claim must not be unpacked again for each incoming edge.

These invented fixtures measure PostgreSQL buffer visits, not national throughput.
Ten times the width adds ten times the claims and edges; the hub's parent array
also grows tenfold. Reading that entire array per edge would multiply the work.
National graph width, depth and PostgreSQL memory requirements remain unknown.
"""
import os
import unittest
from uuid import uuid4

import test_v4_m2_transforms as fixture_module


class ObservedChecks:
    """Explain read-only checks, counting root totals without double-counting children."""

    def __init__(self, connection):
        self.connection = connection
        self.cursor = connection.cursor
        self.buffer_visits = 0
        self.checks = 0

    def execute(self, statement, *args, **kwargs):
        text = statement if isinstance(statement, str) else statement.as_string(self.connection)
        if text.lstrip().upper().startswith(('SELECT', 'WITH')):
            plan = self.connection.execute(
                'EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) ' + text,
                *args, **kwargs).fetchone()[0][0]['Plan']
            self.buffer_visits += sum(plan.get(name, 0) for name in (
                'Local Hit Blocks', 'Local Read Blocks', 'Temp Read Blocks', 'Temp Written Blocks'))
            self.checks += 1
        return self.connection.execute(statement, *args, **kwargs)


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires isolated PostgreSQL/PostGIS')
class WideLineageTests(unittest.TestCase):
    setUpClass = classmethod(fixture_module.PostgresTransformTests.setUpClass.__func__)
    tearDownClass = classmethod(fixture_module.PostgresTransformTests.tearDownClass.__func__)
    tearDown = fixture_module.PostgresTransformTests.tearDown

    def make_graph(self, width, *, grant_count=2, hub_error=None):
        from pipeline.v4.canonical import canonical_digest
        from pipeline.v4.engines.common import create_tables, insert
        from pipeline.v4.lineage import evidence_id

        grants = [{'id': f'invented_{number}'} for number in range(grant_count)]
        inputs = [{'input_id': f'{number + 1:064x}', 'grant_id': grant['id']}
                  for number, grant in enumerate(grants)]
        lock = {'grants': grants, 'inputs': inputs}
        evidence, edges = [], []

        def add(parents=(), *, source=None, grant_override=None):
            parent_rows = sorted(({'role': 'support', 'parent_evidence_id': row['evidence_id']}
                                  for row in parents), key=lambda row: row['parent_evidence_id'])
            grant_digests = ([canonical_digest(grants[source])] if source is not None else
                             sorted({grant for row in parents for grant in row['grant_digests']}))
            claim = dict(input_id=inputs[source]['input_id'] if source is not None else None,
                         source_record='row:1' if source is not None else None,
                         method='invented_wide_lineage/1', parents=parent_rows,
                         facts={'member': len(evidence)},
                         grant_digests=grant_override if grant_override is not None else grant_digests)
            row = {'evidence_id': evidence_id({'schema': 'v4.evidence/1', **claim}), **claim}
            evidence.append(row)
            edges.extend({'evidence_id': row['evidence_id'], **parent} for parent in parent_rows)
            return row

        sources = [add(source=number) for number in range(grant_count)]
        middle = [add([sources[number % grant_count]]) for number in range(width)]
        override = None
        if hub_error is not None:
            required = sorted({grant for row in middle for grant in row['grant_digests']})
            wrong = canonical_digest({'id': 'invented_wrong_permission'})
            override = {'missing': required[:-1], 'replaced': sorted(required[:-1] + [wrong]),
                        'extra': sorted(required + [wrong])}[hub_error]
        hub = add(middle, grant_override=override)
        for _ in range(width):
            add([hub])
        tables = {kind: ('v4_work', 'wide_' + uuid4().hex + '_' + kind)
                  for kind in ('evidence', 'parent')}
        create_tables(self.conn, tables)
        insert(self.conn, tables, 'evidence', evidence)
        insert(self.conn, tables, 'parent', edges)
        return lock, tables, evidence

    def test_ten_times_wider_shared_claim_keeps_check_buffer_work_near_linear(self):
        from pipeline.v4.canonical import canonical_bytes
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.engines.common import rows
        from test_v4_matching_scale import reference

        visits = []
        check_counts = []
        for width in (200, 2000):
            with self.subTest(width=width):
                lock, tables, evidence = self.make_graph(width)
                parents = {'graph': tables}
                observed = ObservedChecks(self.conn)
                self.assertEqual(list(lineage_rows(observed, lock, parents, flatten=False)), [])
                visits.append(observed.buffer_visits)
                check_counts.append(observed.checks)
                if width == 200:
                    expected = reference('projection').lineage_rows(self.conn, lock, parents)
                    actual = list(lineage_rows(self.conn, lock, parents))
                    self.assertEqual(sorted(map(canonical_bytes, actual)), sorted(map(canonical_bytes, expected)))
                self.assertEqual(sorted(map(canonical_bytes, rows(self.conn, tables['evidence']))),
                                 sorted(map(canonical_bytes, evidence)))
        self.assertGreater(visits[0], 0)
        self.assertEqual(check_counts[0], check_counts[1])
        # Ten times as many rows/edges may use twice the buffers per row for
        # page/layout and plan changes. Re-unpacking the hub per edge exceeds it.
        self.assertLessEqual(visits[1], 20 * visits[0], f'Buffer visits at widths 200/2000: {visits}')

    def test_shared_claim_requires_the_exact_parent_permission_union(self):
        from pipeline.v4.engines.closure import lineage_rows
        from pipeline.v4.errors import V4Error

        for grants, error in ((2, 'missing'), (20, 'missing'), (20, 'replaced'), (20, 'extra')):
            lock, tables, _ = self.make_graph(20, grant_count=grants, hub_error=error)
            for flatten in (False, True):
                with self.subTest(grants=grants, error=error, flatten=flatten), self.assertRaises(V4Error) as caught:
                    list(lineage_rows(self.conn, lock, {'graph': tables}, flatten=flatten))
                self.assertEqual(caught.exception.code, 'lineage_mismatch')
                self.assertEqual(caught.exception.detail, 'Derived grants differ from the lawful parent union.')

    def test_fixed_permission_union_is_not_materialized_for_every_claim(self):
        """Tenfold breadth with 20 fixed permissions must not replay a quadratic union.

        Low work_mem makes repeated reads observable even on small fixtures.
        Use each root's inclusive buffer total once. No timing threshold.
        """
        from pipeline.v4.canonical import canonical_bytes
        from pipeline.v4.engines.closure import lineage_rows
        from test_v4_matching_scale import reference

        self.conn.execute("SET LOCAL work_mem='1MB'")
        visits = []
        for width in (100, 1000):
            lock, tables, _ = self.make_graph(width, grant_count=20)
            observed = ObservedChecks(self.conn)
            self.assertEqual(list(lineage_rows(observed, lock, {'graph': tables}, flatten=False)), [])
            visits.append(observed.buffer_visits)
            if width == 100:
                expected = reference('projection').lineage_rows(self.conn, lock, {'graph': tables})
                actual = list(lineage_rows(self.conn, lock, {'graph': tables}))
                self.assertEqual(sorted(map(canonical_bytes, actual)), sorted(map(canonical_bytes, expected)))
        self.assertGreater(visits[0], 0)
        self.assertLessEqual(visits[1], 20 * visits[0], f'Root buffer visits: {visits}')
