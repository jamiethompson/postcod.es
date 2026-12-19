"""Independent ordered-receipt parity and cursor-boundary failure checks."""
import hashlib
import json
import os
from pathlib import Path
import sys
import unittest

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
from pipeline.v4.identity import ordered_relation_chunks
from pipeline.v4.relations import relation_schema


class IndependentOrderedChunksTests(unittest.TestCase):
    def test_header_and_valid_prefix_do_not_hide_a_later_normalized_duplicate(self):
        schema = {'schema': 'v4.relation-schema/1', 'name': 'independent',
                  'fields': [{'name':'key','type':'text','nullable':False}],
                  'order_by':[{'field':'key','direction':'asc','nulls':'last'}]}
        consumed = []
        def records():
            for value in ('a', 'z', 'é', 'e\u0301'):
                consumed.append(value); yield [value]
        chunks = ordered_relation_chunks(schema, records())
        self.assertTrue(next(chunks).endswith(b'\n')); self.assertEqual(consumed, [])
        self.assertEqual(next(chunks), b'["a"]\n')
        self.assertEqual(next(chunks), b'["z"]\n')
        self.assertEqual(next(chunks), '["é"]\n'.encode())
        with self.assertRaises(V4Error): next(chunks)
        self.assertEqual(consumed, ['a', 'z', 'é', 'e\u0301'])


class TrackingConnection(psycopg.Connection):
    def cursor(self, *args, **kwargs):
        cursor = super().cursor(*args, **kwargs)
        if kwargs.get('name'): self.named.append(cursor)
        return cursor


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IndependentReceiptCursorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.conn = TrackingConnection.connect(self.lab['dsn']); self.conn.named = []
        self.addCleanup(self.conn.close)
        self.tables = {role: ('public', role) for role in ('source','quarantine')}
        create_tables(self.conn, self.tables)

    def write(self, role, rows):
        descriptor = relation_schema(role)
        with self.conn.cursor() as cursor:
            with cursor.copy(sql.SQL('COPY {} FROM STDIN').format(sql.Identifier(*self.tables[role]))) as copy:
                for values in rows:
                    copy.write_row([Jsonb(value) if field['type']=='json' else value for field,value in zip(descriptor['fields'],values)])

    def test_multiple_batches_match_an_independent_literal_json_stream(self):
        # All expected strings below are already NFC. No runtime row encoder is
        # used to build the expected stream for this deliberately simple shape.
        schema = relation_schema('source')
        encode = lambda value: json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',',':')).encode()
        digest = hashlib.sha256(hashlib.sha256(encode(schema)).hexdigest().encode() + b'\n')
        rows = []
        for number in range(1, 1030):
            rows.append(['a'*64,number,'e\u0301',None,{'name':'Cafe\u0301','n':number}])
            digest.update(encode(['a'*64,number,'é',None,{'name':'Café','n':number}]) + b'\n')
        self.write('source', reversed(rows))
        receipt = materialization.verify_relation(self.conn, 'source', self.tables['source'])
        self.assertEqual(receipt['semantic_sha256'], digest.hexdigest())
        self.assertEqual(receipt['row_count'], 1029)
        self.assertEqual(len(self.conn.named), 1)
        self.assertIsInstance(self.conn.named[0], psycopg.ServerCursor)
        self.assertEqual(self.conn.named[0].itersize, 512)
        self.assertTrue(self.conn.named[0].closed)

    def test_duplicate_at_batch_boundary_returns_no_receipt_and_closes_cursor(self):
        rows = [['a'*64,number,None,None,{}] for number in range(1,513)]
        self.write('source', [*rows, rows[-1]])
        with self.assertRaises(V4Error):
            materialization.verify_relation(self.conn, 'source', self.tables['source'])
        self.assertTrue(self.conn.named[-1].closed)
        self.assertEqual(self.conn.execute('SELECT 1').fetchone(), (1,))
        self.conn.execute('TRUNCATE public.source')
        self.assertEqual(materialization.verify_relation(self.conn, 'source', self.tables['source'])['row_count'], 0)
        self.assertTrue(all(cursor.closed for cursor in self.conn.named))

    def test_late_quarantine_domain_failure_closes_cursor_without_a_receipt(self):
        rows = [['a'*64,f'row:{number:04}','territory_excluded','info',1,None] for number in range(1,514)]
        rows[-1][4] = -1
        self.write('quarantine', rows)
        with self.assertRaises(V4Error):
            materialization.verify_relation(self.conn, 'quarantine', self.tables['quarantine'])
        self.assertTrue(self.conn.named[-1].closed)
        self.assertEqual(self.conn.execute('SELECT 1').fetchone(), (1,))

    def test_each_quarantine_text_order_key_rejects_non_ascii_but_diagnostics_allow_it(self):
        good = ['a'*64,'row:1','territory_excluded','info',1,'Cafe\u0301']
        for index in (0,1,2):
            with self.subTest(key_index=index):
                bad = good.copy(); bad[index] = 'é'
                self.write('quarantine', [bad])
                with self.assertRaises(V4Error):
                    materialization.verify_relation(self.conn, 'quarantine', self.tables['quarantine'])
                self.assertTrue(self.conn.named[-1].closed)
                self.conn.execute('TRUNCATE public.quarantine')
        self.write('quarantine', [good])
        self.assertEqual(materialization.verify_relation(self.conn, 'quarantine', self.tables['quarantine'])['row_count'], 1)
