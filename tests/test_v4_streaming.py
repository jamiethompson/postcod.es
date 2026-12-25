"""Canonical stream parity and bounded intake verification on owned PostgreSQL."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from pipeline.v4 import materialization
from pipeline.v4.engines.common import create_tables
from pipeline.v4.errors import V4Error
from pipeline.v4.identity import ordered_relation_chunks, relation_bytes
from pipeline.v4.relations import relation_schema


def one_field_schema(kind='text', *, nullable=False, direction='asc', nulls='last'):
    return {'schema': 'v4.relation-schema/1', 'name': 'example',
            'fields': [{'name': 'key', 'type': kind, 'nullable': nullable}],
            'order_by': [{'field': 'key', 'direction': direction, 'nulls': nulls}]}


class OrderedRelationTests(unittest.TestCase):
    def test_frozen_c0_stream_bytes_and_digests_are_unchanged(self):
        vectors = json.loads((ROOT / 'docs/spec/pipeline_v4/contracts/golden-v1.json').read_text())
        for vector in vectors['relations']:
            with self.subTest(vector=vector['id']):
                expected = vector['stream_utf8'].encode()
                # The frozen stream supplies the canonical order independently.
                ordered = [json.loads(row) for row in expected.splitlines()[1:]]
                actual = b''.join(ordered_relation_chunks(vector['schema'], iter(ordered)))
                self.assertEqual(actual, expected)
                self.assertEqual(hashlib.sha256(actual).hexdigest(), vector['sha256'])
                self.assertEqual(relation_bytes(vector['schema'], vector['rows']), expected)
        # The C0 oracle intentionally rejects nullable/descending fixture keys;
        # the full contract permits those, so only its duplicate case is invalid
        # for the general runtime encoder.
        vector = next(row for row in vectors['invalid_relations'] if row['id'] == 'duplicate_row_key')
        with self.assertRaises(V4Error):
            b''.join(ordered_relation_chunks(vector['schema'], vector['rows']))

    def test_nullable_typed_keys_preserve_directions_and_decimal_numeric_order(self):
        cases = [('text', ['a', 'é', '😀']), ('int64', [-2**63, 0, 2**63-1]),
                 ('boolean', [False, True]), ('decimal:2', ['-10.00', '2.00', '10.00']),
                 ('json', [{'a': 1}, {'z': None}])]
        for kind, keys in cases:
            for direction in ('asc', 'desc'):
                for nulls in ('first', 'last'):
                    with self.subTest(kind=kind, direction=direction, nulls=nulls):
                        schema = one_field_schema(kind, nullable=True, direction=direction, nulls=nulls)
                        rows = [[value] for value in (keys if direction == 'asc' else keys[::-1])]
                        rows.insert(0 if nulls == 'first' else len(rows), [None])
                        self.assertEqual(b''.join(ordered_relation_chunks(schema, iter(rows))),
                                         relation_bytes(schema, rows[::-1]))

    def test_duplicates_and_disordered_rows_fail_after_normalization(self):
        for rows in ([['b'], ['a']], [['a'], ['a']], [['é'], ['e\u0301']],
                     [['e\u0301'], ['z']]):
            with self.subTest(rows=rows), self.assertRaises(V4Error):
                b''.join(ordered_relation_chunks(one_field_schema(), rows))
        # The general encoder continues to sort normalized free-text keys.
        self.assertEqual(relation_bytes(one_field_schema(), [['e\u0301'], ['z']]),
                         b''.join(ordered_relation_chunks(one_field_schema(), [['z'], ['é']])))

    def test_invalid_types_decimal_spellings_and_schema_fail_closed(self):
        invalid = [('int64', True), ('int64', 2**63), ('boolean', 1), ('text', 1),
                   ('json', 1.5), ('json', {'é': 1, 'e\u0301': 2}), ('text', '\ud800'),
                   ('decimal:2', '-0.00'), ('decimal:2', '1.0'), ('decimal:2', '01.00'),
                   ('decimal:2', '1e2'), ('decimal:2', 1), ('text', None)]
        for kind, value in invalid:
            for encoder in (relation_bytes, lambda schema, rows: b''.join(ordered_relation_chunks(schema, rows))):
                with self.subTest(kind=kind, value=repr(value)), self.assertRaises(V4Error):
                    encoder(one_field_schema(kind), [[value]])
        schema = one_field_schema()
        schema['order_by'][0]['field'] = 'missing'
        with self.assertRaises(V4Error):
            b''.join(ordered_relation_chunks(schema, []))
        for row in (('a',), [], ['a', 'b']):
            with self.subTest(row=row), self.assertRaises(V4Error):
                b''.join(ordered_relation_chunks(one_field_schema(), [row]))

    def test_encoder_pulls_only_one_row_per_chunk_and_checks_late_failures(self):
        pulled = []
        def rows():
            for value in ['a', 'b', 'a']:
                pulled.append(value)
                yield [value]
        chunks = ordered_relation_chunks(one_field_schema(), rows())
        self.assertTrue(next(chunks).endswith(b'\n'))
        self.assertEqual(pulled, [])
        self.assertEqual(next(chunks), b'["a"]\n')
        self.assertEqual(pulled, ['a'])
        self.assertEqual(next(chunks), b'["b"]\n')
        with self.assertRaises(V4Error):
            next(chunks)
        self.assertEqual(pulled, ['a', 'b', 'a'])


class TracedConnection(psycopg.Connection):
    def cursor(self, *args, **kwargs):
        cursor = super().cursor(*args, **kwargs)
        if kwargs.get('name'):
            self.named_cursors.append(cursor)
        return cursor


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IntakeReceiptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.conn = TracedConnection.connect(self.lab['dsn'])
        self.conn.named_cursors = []
        self.addCleanup(self.conn.close)
        self.tables = {name: ('public', name) for name in ('source', 'quarantine', 'notices')}
        create_tables(self.conn, self.tables)

    def write_rows(self, relation, rows):
        descriptor = relation_schema(relation)
        with self.conn.cursor() as cursor:
            with cursor.copy(sql.SQL('COPY {} FROM STDIN').format(sql.Identifier(*self.tables[relation]))) as copy:
                for row in rows:
                    copy.write_row([Jsonb(value) if field['type'] == 'json' else value
                                    for field, value in zip(descriptor['fields'], row)])

    def assert_receipt(self, relation, rows):
        descriptor = relation_schema(relation)
        expected = hashlib.sha256(relation_bytes(descriptor, rows)).hexdigest()
        self.write_rows(relation, reversed(rows))
        with patch.object(materialization, 'relation_bytes', side_effect=AssertionError('must stream intake')):
            receipt = materialization.verify_relation(self.conn, relation, self.tables[relation])
        self.assertEqual(receipt['row_count'], len(rows))
        self.assertEqual(receipt['semantic_sha256'], expected)
        physical = hashlib.sha256(); byte_count = 0
        with self.conn.cursor() as cursor:
            query = materialization.ordered_select(relation, self.tables[relation])
            with cursor.copy(sql.SQL('COPY ({}) TO STDOUT WITH (FORMAT BINARY)').format(query)) as copy:
                for chunk in copy:
                    physical.update(chunk); byte_count += len(chunk)
        self.assertEqual((receipt['physical_sha256'], receipt['byte_count']), (physical.hexdigest(), byte_count))
        cursor = self.conn.named_cursors[-1]
        self.assertIsInstance(cursor, psycopg.ServerCursor)
        self.assertEqual(cursor.itersize, 512)
        self.assertTrue(cursor.closed)

    def test_source_and_quarantine_receipts_match_across_multiple_cursor_batches(self):
        self.assert_receipt('source', [['a'*64, index, 'e\u0301', None, {'name': 'Cafe\u0301', 'n': index}]
                                       for index in range(1, 1026)])
        self.assert_receipt('quarantine', [['a'*64, f'row:{index}', 'territory_excluded', 'info', 1, 'e\u0301']
                                           for index in range(1, 1026)])

    def test_empty_intake_relations_keep_schema_header_and_copy_receipts(self):
        for relation in ('source', 'quarantine'):
            with self.subTest(relation=relation):
                self.assert_receipt(relation, [])

    def test_invalid_intake_rows_never_return_a_receipt_and_close_the_cursor(self):
        valid = {'source': ['a'*64, 1, None, None, {}],
                 'quarantine': ['a'*64, 'row:1', 'territory_excluded', 'info', 1, None]}
        for relation, row in valid.items():
            non_ascii = deepcopy(row); non_ascii[0] = 'e\u0301'
            negative = deepcopy(row); negative[1 if relation == 'source' else 4] = -1
            for rows in ([row, row], [non_ascii], [negative]):
                with self.subTest(relation=relation, rows=rows):
                    self.conn.execute(sql.SQL('TRUNCATE {}').format(sql.Identifier(*self.tables[relation])))
                    self.write_rows(relation, rows)
                    with self.assertRaises(V4Error):
                        materialization.verify_relation(self.conn, relation, self.tables[relation])
                    self.assertTrue(self.conn.named_cursors[-1].closed)

    def test_other_relations_still_sort_normalized_free_text_keys(self):
        rows = [[key, 'invented', 'a'*64, 'https://example.invalid/terms', 'notice', []]
                for key in ('e\u0301', 'z')]
        self.write_rows('notices', rows)
        with patch.object(materialization, 'relation_bytes', side_effect=AssertionError('must stream free text')):
            actual = materialization.verify_relation(self.conn, 'notices', self.tables['notices'])
        self.assertEqual(actual['semantic_sha256'], hashlib.sha256(relation_bytes(relation_schema('notices'), rows)).hexdigest())
        self.assertTrue(all(cursor.closed for cursor in self.conn.named_cursors))

    def test_non_nfc_replay_spans_multiple_batches(self):
        rows = [[key, 'invented', 'a'*64, 'https://example.invalid/terms', 'notice', []]
                for key in ['e\u0301'] + [f'z{index:04d}' for index in range(1025)]]
        self.write_rows('notices', rows)
        actual = materialization.verify_relation(self.conn, 'notices', self.tables['notices'])
        self.assertEqual(actual['semantic_sha256'], hashlib.sha256(relation_bytes(relation_schema('notices'), rows)).hexdigest())
        self.assertTrue(all(cursor.closed for cursor in self.conn.named_cursors))
        self.assertIsNone(self.conn.execute("SELECT to_regclass('pg_temp.v4_canonical_receipt')").fetchone()[0])

    def test_coverage_array_digest_matches_at_one_and_ten_batches(self):
        from pipeline.v4.candidate import coverage_digest
        from pipeline.v4 import canonical as c
        self.conn.execute('CREATE TEMP TABLE coverage (record_id text, value jsonb)')
        for size in (513, 5130):
            with self.subTest(size=size):
                self.conn.execute('TRUNCATE coverage')
                rows = [{'record_id': f'{index:08d}', 'value': {'notice': 'e\u0301'}} for index in range(size)]
                with self.conn.cursor() as cursor:
                    with cursor.copy('COPY coverage FROM STDIN') as copy:
                        for row in reversed(rows):
                            copy.write_row((row['record_id'], Jsonb(row['value'])))
                self.assertEqual(coverage_digest(self.conn, ('pg_temp', 'coverage')), c.canonical_digest(rows))
                self.assertEqual(self.conn.named_cursors[-1].itersize, 512)
                self.assertTrue(self.conn.named_cursors[-1].closed)

    def test_normalized_free_text_key_collisions_refuse_receipts(self):
        rows = [[key, "invented", "a"*64, "https://example.invalid/terms", "notice", []]
                for key in ("e\u0301", "é")]
        self.write_rows("notices", rows)
        with self.assertRaises(V4Error):
            materialization.verify_relation(self.conn, "notices", self.tables["notices"])


def measure_verification(size, baseline=False):
    """Manual, fresh-process fixture measurement; not a timing assertion."""
    import gc
    import platform
    import resource
    import subprocess
    import time
    import tracemalloc
    import types

    verifier = materialization
    if baseline:
        source = subprocess.run(['git', 'show', 'b435301:pipeline/src/pipeline/v4/materialization.py'],
                                cwd=ROOT, check=True, capture_output=True, text=True).stdout
        verifier = types.ModuleType('pipeline.v4.measure_baseline')
        verifier.__package__ = 'pipeline.v4'
        exec(compile(source, 'b435301/materialization.py', 'exec'), verifier.__dict__)
    with harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN'])) as lab:
        with psycopg.connect(lab['dsn']) as conn:
            create_tables(conn, {'source': ('public', 'source')})
            conn.execute("""INSERT INTO public.source
                SELECT repeat('a',64),i,NULL,NULL,
                jsonb_build_object('name','Invented Café','payload',repeat('x',128),'n',i)
                FROM generate_series(1,%s) AS t(i)""", (size,))
            conn.commit()
            verifier.bundle(); materialization.schema_digest('source')
            gc.collect(); tracemalloc.start()
            started = time.perf_counter()
            receipt = verifier.verify_relation(conn, 'source', ('public', 'source'))
            elapsed = time.perf_counter() - started
            _, peak = tracemalloc.get_traced_memory(); tracemalloc.stop()
            rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            if sys.platform != 'darwin':
                rss *= 1024
            print(json.dumps({'mode': 'before' if baseline else 'after', 'rows': size,
                              'elapsed_s': round(elapsed, 4), 'rows_per_s': round(size / elapsed, 1),
                              'python_peak_bytes': peak, 'process_peak_rss_bytes': rss,
                              'copy_bytes': receipt['byte_count'], 'semantic_sha256': receipt['semantic_sha256'],
                              'physical_sha256': receipt['physical_sha256'], 'python': platform.python_version(),
                              'platform': platform.platform(), 'postgres': conn.execute('SHOW server_version').fetchone()[0]}))


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description='Measure owned PostgreSQL verification using invented rows.')
    parser.add_argument('--measure', type=int, choices=(1000, 10000, 100000), required=True)
    parser.add_argument('--baseline', action='store_true', help='Use the previous verifier at b435301.')
    args = parser.parse_args()
    if not os.environ.get('V4_TEST_POSTGRES_BIN'):
        parser.error('Set V4_TEST_POSTGRES_BIN to the owned PostgreSQL 18 tool directory.')
    measure_verification(args.measure, args.baseline)
