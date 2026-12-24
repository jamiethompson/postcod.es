"""Independent adversarial checks for the bounded native D/U/N checkpoint."""
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'scripts/v4_registry')]
import harness
from pipeline.v4 import canonical, manifest, service
from pipeline.v4.engines import directory, names, postgres
from pipeline.v4.engines.common import rows
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.relations import relation_bundle
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_ons import csv_bytes, record
from test_v4_native_ons_intake import native_ons_request
from test_v4_native_lids import HEADER, csv_bytes as lids_bytes, record as lids_record, versions
from v4_m2_store_fixture import database, register_grants


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeDomainIndependentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix='v4-domain-independent-')
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            self.request = native_ons_request(self.root, engine_fingerprint(conn))

    def admit(self):
        path = self.root / 'request.json'
        path.write_text(json.dumps(self.request))
        lock = service.resolve_lock(path, environment='lab', root=self.root)
        self.lock_path = self.root / 'lock.json'
        service.write_lock(lock, self.lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)
        admitted = run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40, through='I')
        parents = {node['role']: {role: (value['table_schema'], value['table_name'])
                   for role, value in node['outputs'].items()} for node in admitted['nodes']
                   if node['role'].startswith('I:')}
        return lock, parents

    def project(self, lock, parents, stage, suffix=''):
        tables = {role: ('v4_work', 'independent_' + stage.lower() + suffix + '_' + role)
                  for role in relation_bundle()['stage_outputs'][stage]}
        with self.store.connect() as conn:
            postgres.materialize(conn, node={'stage': stage, 'role': stage}, lock=lock,
                                 root=self.root, tables=tables, parents=parents)
            return {role: rows(conn, ref) for role, ref in tables.items()}

    def test_directory_semantics_and_all_parents_survive_reversed_parent_iteration(self):
        for item in self.request['inputs']:
            if item['envelope']['product'] == 'onspd':
                (self.root / item['acquisition']['path']).write_bytes(csv_bytes([
                    record(), dict(record(), usrtypind='1'),
                    dict(record('onspd', 'AB1 2AB'), dointr='209901')]))
        lock, parents = self.admit()
        first = self.project(lock, parents, 'D', '1')
        original_sources = directory.sources
        with patch.object(directory, 'sources', side_effect=lambda *args: list(reversed(list(original_sources(*args))))):
            second = self.project(lock, dict(reversed(list(parents.items()))), 'D', '2')
        for role in first:
            self.assertEqual(sorted(json.dumps(row, sort_keys=True, default=str) for row in first[role]),
                             sorted(json.dumps(row, sort_keys=True, default=str) for row in second[role]))
        self.assertEqual([row['postcode_norm'] for row in first['directory_base']], ['AB12AA'])
        claim = next(row for row in first['evidence'] if row['method'] == 'directory_history/1')
        self.assertEqual(len(claim['parents']), 2)
        self.assertEqual(len(first['parent']), 2)
        for through, expected in (('D', 'schema_mismatch'), ('U', 'schema_mismatch'),
                                  ('N', 'schema_mismatch'), ('L', 'execution_unsupported')):
            with self.subTest(through=through), self.assertRaises(V4Error) as caught:
                run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40, through=through)
            self.assertEqual(caught.exception.code, expected)

    def test_directory_parent_visits_and_batches_scale_for_100_distinct_keys(self):
        self.assert_directory_scaling(100)

    def test_directory_parent_visits_and_batches_scale_for_1000_distinct_keys(self):
        self.assert_directory_scaling(1000)

    def assert_directory_scaling(self, count):
        # Count comparisons on unchanged admitted postcode values: the inherited
        # per-output full scan performs 4*n*n comparisons on this fixture.
        class CountedPostcode(str):
            comparisons = 0
            __hash__ = str.__hash__

            def __eq__(self, other):
                type(self).comparisons += 1
                return str.__eq__(self, other)

        alphabet = 'ABDEFGHJLNPQRSTUWXYZ'
        width = len(alphabet)
        native = []
        for index in range(count):
            postcode = f'AB1 {index // (width * width)}{alphabet[(index // width) % width]}{alphabet[index % width]}'
            current = dict(record('onspd', postcode), doterm='203001')
            native.extend([dict(current, dointr='200001', doterm='200101'),
                           current, dict(current, usrtypind='1'),
                           dict(current, dointr='209901', doterm='')])
        for item in self.request['inputs']:
            if item['envelope']['product'] == 'onspd':
                (self.root / item['acquisition']['path']).write_bytes(csv_bytes(native))
        lock, parents = self.admit()
        original_sources = directory.sources
        original_derived = directory.Evidence.derived
        original_insert = directory.insert
        results = []
        for reverse in (False, True):
            visits = {'source': 0, 'parent': 0}
            batches = []
            CountedPostcode.comparisons = 0

            def counted_sources(*args):
                source_rows = original_sources(*args)
                for row in reversed(list(source_rows)) if reverse else source_rows:
                    visits['source'] += 1
                    typed = row['fields']['typed']
                    typed['postcode_norm'] = CountedPostcode(typed['postcode_norm'])
                    yield row

            def counted_derived(evidence, method, claim_parents, facts):
                visits['parent'] += len(claim_parents)
                return original_derived(evidence, method, claim_parents, facts)

            def counted_insert(conn, tables, relation, values):
                if relation == 'directory_base':
                    batches.append(len(values))
                return original_insert(conn, tables, relation, values)

            with patch.object(directory, 'sources', side_effect=counted_sources), \
                 patch.object(directory.Evidence, 'derived', counted_derived), \
                 patch.object(directory, 'insert', side_effect=counted_insert), \
                 patch.object(directory, 'relation_schema', wraps=directory.relation_schema) as schema:
                result = self.project(lock, parents, 'D', f'scale_{count}_{reverse}')
            self.assertEqual(visits, {'source': 4 * count, 'parent': 4 * count})
            self.assertLessEqual(CountedPostcode.comparisons, 5 * count)
            self.assertEqual(batches, [100] if count == 100 else [500, 500])
            self.assertEqual(schema.call_count, 1)
            self.assertEqual(len(result['directory_base']), count)
            self.assertTrue(all(row['status'] == 'active' for row in result['directory_base']))
            self.assertEqual(len(result['parent']), 4 * count)
            claims = [row for row in result['evidence'] if row['method'] == 'directory_history/1']
            self.assertEqual(len(claims), count)
            self.assertTrue(all(len(row['parents']) == 4 for row in claims))
            # Serialize declared decimal columns as text, sort physical
            # rows, and compare directory and complete lineage digests.
            results.append({role: canonical.canonical_digest(sorted(
                json.dumps(row, sort_keys=True, default=str) for row in values))
                for role, values in result.items()})
        self.assertEqual(results[0], results[1])

    def test_native_coordinate_conflict_is_not_hidden_by_supplier_field_projection(self):
        for item in self.request['inputs']:
            if item['envelope']['product'] == 'onspd':
                (self.root / item['acquisition']['path']).write_bytes(csv_bytes([
                    record(), dict(record(), usrtypind='1', lat='53.000000')]))
        lock, parents = self.admit()
        with self.assertRaises(V4Error) as caught:
            self.project(lock, parents, 'D')
        self.assertEqual(caught.exception.code, 'directory_lifetime_overlap')

    def test_competing_native_streets_keep_all_parents_and_unlinked_postcode_properties(self):
        for item in self.request['inputs']:
            product = item['envelope']['product']
            if product == 'nsul':
                values = [record('nsul'), dict(record('nsul'), UPRN='123456789013'),
                          record('nsul', 'AB1 2AB'), record('nsul', '')]
                (self.root / item['acquisition']['path']).write_bytes(csv_bytes(values, 'nsul'))
            if product == 'lids_11':
                first = lids_record()
                second = dict(first, IDENTIFIER_2='123457',
                              CORRELATION_ID='BLPU_123456789012_Street_123457_11')
                (self.root / item['acquisition']['path']).write_bytes(lids_bytes([first, first, second]))
                sidecar = item['acquisition']['path'].removesuffix('.csv') + '_versions.json'
                data = json.dumps(versions()).encode()
                (self.root / sidecar).write_bytes(data)
                item['acquisition'].update(versions_path=sidecar, expected_header=HEADER)
                item['parser'] = manifest.native_lids_parser_descriptor(product, hashlib.sha256(data).hexdigest())
                item['mapping'] = manifest.native_lids_mapping()
                item['selection']['fields'] = sorted(HEADER)
                for key in ('bytes', 'records', 'member_sha256'):
                    item['envelope'][key] = None
                for key in ('parser', 'mapping', 'selection'):
                    item['envelope'][key + '_digest'] = canonical.canonical_digest(item[key])
                self.request['grants'][0]['fields'] = sorted(set(self.request['grants'][0]['fields']) | set(HEADER))
        lock, parents = self.admit()
        result = self.project(lock, parents, 'U')
        pairs = result['property_postcode']
        self.assertEqual({(r['uprn'], r['postcode_norm']) for r in pairs},
                         {(123456789012, 'AB12AA'), (123456789013, 'AB12AA'), (123456789012, 'AB12AB')})
        self.assertEqual(len({r['uprn'] for r in pairs if r['postcode_norm'] == 'AB12AA'}), 2)
        self.assertEqual(len(result['property_street']), 2)
        for row in result['property_street']:
            self.assertFalse(row['eligible'])
            self.assertEqual(row['reason_codes'], ['multiple_current_usrns'])
        claims = {r['facts']['usrn']: r for r in result['evidence'] if r['method'] == 'property_street_pair/1'}
        self.assertEqual([len(claims[k]['parents']) for k in (123456, 123457)], [2, 1])
        source_ids = {r['evidence_id'] for r in result['evidence'] if r['input_id'] is not None}
        self.assertTrue(all(p['parent_evidence_id'] in source_ids for p in result['parent']))
        self.assertEqual(len([r for r in result['evidence'] if r['method'] == 'property_unassigned/1']), 11)

    def test_extra_ewkb_cannot_bypass_fixture_wkt_geometry_validation(self):
        lock, parents = self.admit()
        original = names.sources
        for index, wkt in enumerate(('POINT(400000 300000)', 'LINESTRING EMPTY',
                                     'LINESTRING Z(400000 300000 1,400001 300001 2)', 'INVALID')):
            def adversarial_sources(conn, source_parents):
                values = list(original(conn, source_parents))
                for row in values:
                    if 'wkt' in row['fields']['typed']:
                        row['fields']['typed'].update(wkt=wkt, geometry_ewkb='0102000020346c00000200000000000000006a184100000000804f124100000000046a184100000000844f1241')
                return values
            with self.subTest(wkt=wkt), patch.object(names, 'sources', side_effect=adversarial_sources):
                with self.assertRaises(V4Error) as caught:
                    self.project(lock, parents, 'N', str(index))
                self.assertEqual(caught.exception.code, 'geometry_invalid')
