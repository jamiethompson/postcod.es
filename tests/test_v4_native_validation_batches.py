"""Native verification keeps bounded real FETCHes and detects boundary damage."""
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import (native_geopackage_intake, native_lids_intake,
                         native_names_intake, native_ons_intake)
from pipeline.v4.engines.common import create_tables, insert
from pipeline.v4.errors import V4Error
from v4_m2_store_fixture import database

ADAPTERS = (native_geopackage_intake, native_lids_intake, native_names_intake, native_ons_intake)


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeValidationBatchTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)
        cls.temp = tempfile.TemporaryDirectory(prefix='v4-validation-batches-')
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name).resolve()
        cls.dsn, _ = database(cls.lab, cls.root)

    def records(self, count, exclusions):
        for number in range(1, count * (2 if exclusions else 1) + 1):
            yield number, {'value': str(number)}, {
                'layer': 'road_link', 'feature_id': str(number),
                'excluded': exclusions and number % 2 == 0,
                'territory': 'ENG', 'country_context': 'ENG',
                'postcode_norm': None, 'postcode_district': None}

    def prepare(self, conn, adapter, count):
        tables = {'source': ('v4_work', 'batch_source'), 'quarantine': ('v4_work', 'batch_quarantine')}
        for table in tables.values():
            conn.execute(sql.SQL('DROP TABLE IF EXISTS {}').format(sql.Identifier(*table)))
        create_tables(conn, tables)
        item = {'input_id': 'a' * 64}
        exclusions = adapter in (native_names_intake, native_ons_intake)
        streams = {'source': [], 'quarantine': []}
        for record in self.records(count, exclusions):
            role = 'quarantine' if record[2]['excluded'] else 'source'
            streams[role].append(getattr(adapter, role + '_row')(item, record))
        for role, rows in streams.items():
            insert(conn, tables, role, rows)
        kwargs = {'scope': {'territories': ['GB-ENG']}, 'grant': {'territories': ['GB-ENG']}} if exclusions else {}
        return tables, item, exclusions, kwargs

    def validate(self, conn, adapter, count, tables, item, exclusions, kwargs):
        completed = []
        def reader(*args, **options):
            yield from self.records(count, exclusions)
            completed.append(True)
        with patch.object(adapter, 'read_member', reader):
            adapter.validate(conn, self.root, item, tables, **kwargs)
        return completed

    def test_real_server_cursors_fetch_512_rows_and_exhaust_the_original_reader(self):
        for adapter in ADAPTERS:
            for count in (511, 512, 513, 1024):
                with self.subTest(adapter=adapter.__name__, count=count), psycopg.connect(self.dsn) as conn:
                    tables, item, exclusions, kwargs = self.prepare(conn, adapter, count)
                    fetches = {}
                    original = psycopg.ServerCursor._fetch_gen
                    def counted_fetch(cursor, size):
                        self.assertEqual(size, 512)
                        fetches[cursor.name] = fetches.get(cursor.name, 0) + 1
                        return original(cursor, size)
                    with patch.object(psycopg.ServerCursor, '_fetch_gen', counted_fetch):
                        self.assertEqual(self.validate(conn, adapter, count, tables, item, exclusions, kwargs), [True])
                    self.assertEqual(len(fetches), 2 if exclusions else 1)
                    self.assertEqual(set(fetches.values()), {count // 512 + 1})
                    self.assertEqual(conn.execute('SELECT count(*) FROM pg_cursors').fetchone()[0], 0)

    def test_missing_and_extra_source_or_quarantine_rows_fail_on_both_sides_of_batch_boundary(self):
        for adapter in ADAPTERS:
            roles = ('source', 'quarantine') if adapter in (native_names_intake, native_ons_intake) else ('source',)
            for role in roles:
                for count in (511, 512, 513):
                    for damage in ('missing', 'extra'):
                        with self.subTest(adapter=adapter.__name__, role=role, count=count, damage=damage), \
                                psycopg.connect(self.dsn) as conn:
                            tables, item, exclusions, kwargs = self.prepare(conn, adapter, count)
                            if damage == 'missing':
                                coordinate = 'source_record' if role == 'quarantine' else 'row_number'
                                number = count * 2 - (1 if role == 'source' else 0) if exclusions else count
                                value = 'row:' + str(number) if role == 'quarantine' else number
                                conn.execute(sql.SQL('DELETE FROM {} WHERE {}=%s').format(
                                    sql.Identifier(*tables[role]), sql.Identifier(coordinate)), (value,))
                            else:
                                extra = list(self.records(count + 1, exclusions))[-(2 if exclusions and role == 'source' else 1)]
                                insert(conn, tables, role, [getattr(adapter, role + '_row')(item, extra)])
                            with self.assertRaises(V4Error) as caught:
                                self.validate(conn, adapter, count, tables, item, exclusions, kwargs)
                            self.assertEqual(caught.exception.code, 'provenance_broken')
                            self.assertEqual(conn.execute('SELECT count(*) FROM pg_cursors').fetchone()[0], 0)

    def test_original_reader_eof_integrity_failure_still_refuses_matching_stored_rows(self):
        for adapter in ADAPTERS:
            with self.subTest(adapter=adapter.__name__), psycopg.connect(self.dsn) as conn:
                tables, item, exclusions, kwargs = self.prepare(conn, adapter, 513)
                def reader(*args, **options):
                    yield from self.records(513, exclusions)
                    raise V4Error('input_digest_mismatch', 'Invented EOF mismatch.', 'Restore immutable input.')
                with patch.object(adapter, 'read_member', reader), self.assertRaises(V4Error) as caught:
                    adapter.validate(conn, self.root, item, tables, **kwargs)
                self.assertEqual(caught.exception.code, 'input_digest_mismatch')
                self.assertEqual(conn.execute('SELECT count(*) FROM pg_cursors').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
