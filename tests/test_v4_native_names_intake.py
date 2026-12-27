"""Complete invented Open Names roster through authorized, restartable intake."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from pipeline.v4 import canonical as c, manifest, service, native_names_intake, policy
from pipeline.v4.adapters import native_names
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.folder_changes import FolderChanges
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_names import header_bytes, record, tile_bytes
from v4_m2_store_fixture import database, register_grants


def native_names_request(root, fingerprint):
    generate_fixture(root)
    request = refresh_request(root, engine_fingerprint=fingerprint)
    request['as_of'] = '2026-12-19'
    inputs = []
    header_path = 'inputs/os_open_names/Doc/OS_Open_Names_Header.csv'
    shared_header = root / header_path
    shared_header.parent.mkdir(parents=True)
    shared_header.write_bytes(header_bytes())
    parser = manifest.native_names_parser_descriptor(hashlib.sha256(header_bytes()).hexdigest())
    mapping = manifest.native_names_mapping()
    for original in request['inputs']:
        original['envelope']['coverage']['source_epoch'] = '2026-12-01'
        if original['envelope']['product'] != 'os_open_names':
            inputs.append(original)
            continue
        (root / original['acquisition']['path']).unlink()
        for member in native_names.MEMBERS:
            item = deepcopy(original)
            role = Path(member).stem.lower()
            item['role'] = 'os_open_names.' + role
            item['envelope'].update(member=member, role=role, source_release='2026-10', crs='EPSG:27700',
                                    coverage={'start': None, 'end': None, 'source_epoch': '2026-10-01'},
                                    bytes=None, records=None, member_sha256=None)
            item['acquisition'].update(path='inputs/os_open_names/' + member, expected_header=list(native_names.HEADER),
                                       header_path=header_path)
            item['parser'], item['mapping'] = deepcopy(parser), deepcopy(mapping)
            item['selection']['fields'] = sorted(native_names.HEADER)
            for name in ('parser', 'mapping', 'selection'):
                item['envelope'][name + '_digest'] = c.canonical_digest(item[name])
            rows = [record()]
            if member == native_names.MEMBERS[0]:
                rows = [record(NAME1='O’Brien Road,\nfirst logical record'),
                        record(POSTCODE_DISTRICT='BT1', NAME1='excluded-private-name',
                               ID='excluded-private-id'), record(NAME1='Final Road')]
            path = root / item['acquisition']['path']
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(tile_bytes(rows))
            inputs.append(item)
    request['inputs'] = sorted(inputs, key=lambda item: item['role'])
    grant = request['grants'][0]
    grant['roles'] = sorted(item['role'] for item in inputs)
    grant['fields'] = sorted({field for item in inputs for field in item['selection']['fields']})
    grant['source_releases'] = sorted({item['envelope']['source_release'] for item in inputs})
    return request


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeNamesIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-names-'); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        self.fingerprint = fingerprint
        self.request = native_names_request(self.root, fingerprint)
        self.request_path = self.root / 'request.json'

    def resolve(self, request=None):
        self.request_path.write_text(json.dumps(request or self.request))
        return service.resolve_lock(self.request_path, environment='lab', root=self.root)

    @staticmethod
    def names_items(value):
        return [item for item in value['inputs'] if manifest.is_native_names(item)]

    def test_names_resources_are_read_once_per_pass_and_each_descriptor_is_checked(self):
        tiles = self.names_items(self.request)
        # identity.py is also used by unrelated inputs and transforms.
        resources = {'native_names.py', 'native_open_names_members.json', 'native_open_names_local_types.json'}
        original = Path.read_bytes

        def counted(path):
            if path.name in resources:
                reads[path.name] += 1
            return original(path)

        # A prefix is deliberately incomplete. Even a refused roster should
        # read the two packaged contracts just once, then reject the gap.
        for size in (10, 100, len(tiles)):
            inputs = [i for i in self.request['inputs'] if not manifest.is_native_names(i)] + tiles[:size]
            request = {**self.request, 'inputs': inputs}
            reads = dict.fromkeys(resources, 0)
            with self.subTest(size=size), patch.object(Path, 'read_bytes', counted):
                if size == len(tiles):
                    manifest.validate_shared(request, environment='lab', resolved=False)
                else:
                    with self.assertRaises(V4Error) as caught:
                        manifest.validate_shared(request, environment='lab', resolved=False)
                    self.assertEqual(caught.exception.code, 'source_roster_mismatch')
                self.assertEqual(reads, dict.fromkeys(resources, 1))

        altered = deepcopy(self.request)
        other_parser = manifest.native_names_parser_descriptor('a' * 64)
        for item in self.names_items(altered)[::2]:
            item['parser'] = other_parser
            item['envelope']['parser_digest'] = c.canonical_digest(other_parser)
        reads = dict.fromkeys(resources, 0)
        with patch.object(Path, 'read_bytes', counted), self.assertRaises(V4Error) as caught:
            manifest.validate_shared(altered, environment='lab', resolved=False)
        self.assertEqual(caught.exception.code, 'source_roster_mismatch')
        self.assertEqual(reads, dict.fromkeys(resources, 1))

        reads = dict.fromkeys(resources, 0)
        with patch.object(Path, 'read_bytes', counted):
            manifest.validate_input(tiles[-1], resolved=False)
        self.assertEqual(reads, dict.fromkeys(resources, 1))

        last = tiles[-1]
        # A self-consistent digest of an altered declaration is still invalid.
        last['parser']['resources'][0]['sha256'] = '0' * 64
        last['envelope']['parser_digest'] = c.canonical_digest(last['parser'])
        with self.assertRaises(V4Error) as caught:
            manifest.validate_shared(self.request, environment='lab', resolved=False)
        self.assertEqual(caught.exception.code, 'schema_mismatch')

    def test_identical_names_descriptors_are_hashed_once_per_roster_check(self):
        tiles = self.names_items(self.request)
        other = [item for item in self.request["inputs"] if not manifest.is_native_names(item)]
        digest = c.canonical_digest
        names = ("selection", "parser", "mapping")

        def count_digest(value):
            if id(value) in descriptors:
                calls[descriptors[id(value)]] += 1
            return digest(value)

        for size in (10, 100, len(tiles)):
            descriptors = {id(item[name]): name for item in tiles[:size] for name in names}
            calls = dict.fromkeys(names, 0)
            request = {**self.request, "inputs": other + tiles[:size]}
            with self.subTest(size=size), patch.object(c, "canonical_digest", count_digest):
                if size == len(tiles):
                    manifest.validate_shared(request, environment="lab", resolved=False)
                else:
                    with self.assertRaises(V4Error) as caught:
                        manifest.validate_shared(request, environment="lab", resolved=False)
                    self.assertEqual(caught.exception.code, "source_roster_mismatch")
                self.assertEqual(calls, dict.fromkeys(names, 1))

    def test_late_names_descriptor_and_digest_changes_cannot_borrow_the_first_tiles_check(self):
        last = self.names_items(self.request)[-1]
        for change in ("mapping", "selection", "parser_digest", "nullable_integer"):
            changed = deepcopy(last)
            if change == "mapping":
                changed["mapping"]["columns"][0]["nullable"] = True
            elif change == "selection":
                changed["selection"]["languages"] = ["cym"]
            elif change == "parser_digest":
                changed["envelope"]["parser_digest"] = "0" * 64
            else:
                # Python considers 0 equal to False. The column schema must
                # still reject it before comparing two mappings for reuse.
                changed["mapping"]["columns"][0]["nullable"] = 0
            inputs = [changed if item is last else item for item in self.request["inputs"]]
            with self.subTest(change=change), self.assertRaises(V4Error) as caught:
                manifest.validate_shared({**self.request, "inputs": inputs}, environment="lab", resolved=False)
            self.assertEqual(caught.exception.code, "schema_mismatch")

    def test_next_roster_check_rejects_changed_tile_identity_or_descriptor(self):
        lock = self.resolve()
        manifest.validate_shared(lock, environment="lab", resolved=True)
        last = self.names_items(lock)[-1]
        for record, field in ((last, "input_id"), (last["envelope"], "mapping_digest"),
                              (last["envelope"], "member_sha256")):
            with self.subTest(field=field), patch.dict(record, {field: "0" * 64}):
                with self.assertRaises(V4Error) as caught:
                    manifest.validate_shared(lock, environment="lab", resolved=True)
                self.assertEqual(caught.exception.code, "schema_mismatch")

    def test_each_authorization_rechecks_packaged_resources_and_the_physical_roster(self):
        lock = self.resolve()
        original = Path.read_bytes

        def changed(path):
            body = original(path)
            return body + b' ' if path.name == 'native_open_names_members.json' else body

        with self.store.connect() as conn:
            register_grants(conn, lock)
            self.store.authorize(conn, lock)
            with patch.object(Path, 'read_bytes', changed), self.assertRaises(V4Error) as caught:
                self.store.authorize(conn, lock)
            self.assertEqual(caught.exception.code, 'schema_mismatch')
            extra = self.root / 'inputs' / 'unexpected.csv'
            extra.write_bytes(b'')
            with self.assertRaises(V4Error) as caught:
                self.store.authorize(conn, lock)
            self.assertEqual(caught.exception.code, 'unexpected_part')
            extra.unlink()
            self.store.authorize(conn, lock)

            # A read-only declaration does not freeze the installed package.
            # Even a whitespace-only edit changes the pinned contract bytes.
            with FolderChanges() as watch:
                checked = self.store.prepare_run(conn, lock, watch)
                with patch.object(Path, 'read_bytes', changed), self.assertRaises(V4Error) as caught:
                    self.store.authorize(conn, checked)
                self.assertEqual(caught.exception.code, 'schema_mismatch')

    def test_unavailable_packaged_contract_stops_input_queue_without_exposing_paths(self):
        lock = self.resolve()
        lock_path = self.root / 'lock.json'
        service.write_lock(lock, lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)

        read = Path.read_bytes
        reuse = PostgresStore.reuse_if_verified
        for workers, name, failure in (
            (1, 'native_open_names_members.json', FileNotFoundError),
            (2, 'native_open_names_local_types.json', PermissionError),
        ):
            with self.subTest(workers=workers, resource=name):
                starts = []

                def begin_probe(store, run_id, node, checked):
                    starts.append(node['role'])
                    return reuse(store, run_id, node, checked)

                def unavailable_after_setup(path):
                    if starts and path.name == name:
                        raise failure('private-install-path/' + name)
                    return read(path)

                with patch.object(PostgresStore, 'reuse_if_verified', begin_probe), \
                        patch.object(Path, 'read_bytes', unavailable_after_setup), \
                        self.assertRaises(V4Error) as caught:
                    run_lock(self.dsn, self.target, lock_path, checkout='a' * 40,
                             through='I', workers=workers)
                error = caught.exception
                self.assertEqual((error.code, error.exit_code, error.stops_run),
                                 ('semantic_dependency_mismatch', 2, True))
                self.assertNotIn('private-install-path', error.detail + error.recovery)
                self.assertGreater(len(starts), 0)
                self.assertLessEqual(len(starts), workers)
                with self.store.connect() as conn:
                    self.assertEqual(conn.execute(
                        "SELECT count(*) FROM v4_meta.run_node WHERE node_role LIKE 'I:%'"
                    ).fetchone()[0], 0)
                    self.assertEqual(conn.execute(
                        'SELECT count(*) FROM v4_meta.materialization_incident'
                    ).fetchone()[0], 0)

    def test_missing_duplicate_unexpected_and_mixed_tiles_refuse_before_source_reads(self):
        for mutation in ('missing', 'duplicate', 'unexpected', 'mixed'):
            request = deepcopy(self.request)
            names = self.names_items(request)
            if mutation == 'missing':
                request['inputs'].remove(names[-1])
            elif mutation == 'duplicate':
                names[-1]['envelope']['member'] = names[0]['envelope']['member']
            elif mutation == 'unexpected':
                names[-1]['envelope']['member'] = 'Data/ZZ99.csv'
            else:
                original = refresh_request(self.root, engine_fingerprint=self.fingerprint)
                replacement = next(item for item in original['inputs'] if item['envelope']['product'] == 'os_open_names')
                request['inputs'].remove(names[-1]); request['inputs'].append(replacement)
            request['grants'][0]['roles'] = sorted(item['role'] for item in request['inputs'])
            with self.subTest(mutation=mutation), patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
                with self.assertRaises(V4Error) as caught:
                    self.resolve(request)
                self.assertEqual(caught.exception.code, 'source_roster_mismatch')

    def test_only_one_identical_shared_header_reference_is_allowed_and_physical_aliases_fail(self):
        names = self.names_items(self.request)
        manifest.check_roster(self.root, 'inputs', self.request['inputs'])
        for mutation in ('path', 'digest'):
            request = deepcopy(self.request)
            changed = self.names_items(request)[-1]
            if mutation == 'path':
                changed['acquisition']['header_path'] = 'inputs/another/Doc/OS_Open_Names_Header.csv'
            else:
                changed['parser'] = manifest.native_names_parser_descriptor('a'*64)
                changed['envelope']['parser_digest'] = c.canonical_digest(changed['parser'])
            with self.subTest(mutation=mutation), patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
                with self.assertRaises(V4Error) as caught:
                    self.resolve(request)
                self.assertEqual(caught.exception.code, 'source_roster_mismatch')
        header = self.root / names[0]['acquisition']['header_path']
        extra = header.with_name('extra.csv')
        extra.write_bytes(header.read_bytes())
        with self.assertRaises(V4Error) as caught:
            manifest.check_roster(self.root, 'inputs', self.request['inputs'])
        self.assertEqual(caught.exception.code, 'unexpected_part'); extra.unlink()
        tile = self.root / names[-1]['acquisition']['path']
        tile.unlink(); os.link(header, tile)
        with self.assertRaises(V4Error) as caught:
            manifest.check_roster(self.root, 'inputs', self.request['inputs'])
        self.assertEqual(caught.exception.code, 'duplicate_file_identity')
        changed = deepcopy(self.request['inputs']); self.names_items({'inputs': changed})[-1]['acquisition']['path'] = names[0]['acquisition']['header_path']
        with self.assertRaises(V4Error) as caught:
            manifest.check_roster(self.root, 'inputs', changed)
        self.assertEqual(caught.exception.code, 'duplicate_file_identity')

    def test_original_header_bytes_and_both_resource_fingerprints_invalidate_every_tile(self):
        before = self.resolve()
        header = self.root / self.names_items(before)[0]['acquisition']['header_path']
        header.write_bytes(header_bytes().replace(b'\r\n', b'\n'))
        with self.assertRaises(V4Error) as caught:
            list(native_names_intake.read_member(self.root, self.names_items(before)[0]))
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')
        revised = deepcopy(self.request)
        for item in self.names_items(revised):
            item['parser'] = manifest.native_names_parser_descriptor(hashlib.sha256(header.read_bytes()).hexdigest())
            item['envelope']['parser_digest'] = c.canonical_digest(item['parser'])
        after = self.resolve(revised)
        self.assertEqual(len(self.names_items(before)), 819)
        self.assertTrue(all(a['input_id'] != b['input_id'] and a['envelope']['member_sha256'] == b['envelope']['member_sha256']
                            for a, b in zip(self.names_items(before), self.names_items(after))))
        from pipeline.v4.planner import build_plan
        old_nodes = {node['role']: node['node_key'] for node in build_plan(before, environment='lab')['nodes']}
        new_nodes = {node['role']: node['node_key'] for node in build_plan(after, environment='lab')['nodes']}
        self.assertTrue(all(old_nodes['I:' + item['role']] != new_nodes['I:' + item['role']] for item in self.names_items(before)))
        parser = self.names_items(after)[0]['parser']
        self.assertEqual(parser['release'], {'publication_month': '2026-10'})
        self.assertEqual({row['name'] for row in parser['resources']}, {
            'contracts/native_open_names_members.json', 'contracts/native_open_names_local_types.json'})
        for resource in parser['resources']:
            self.assertEqual(resource['sha256'], hashlib.sha256((ROOT / 'pipeline/src/pipeline/v4' / resource['name']).read_bytes()).hexdigest())
            changed = deepcopy(self.names_items(after)[0])
            next(row for row in changed['parser']['resources'] if row['name'] == resource['name'])['sha256'] = 'a'*64
            changed['envelope']['parser_digest'] = c.canonical_digest(changed['parser'])
            with self.subTest(resource=resource['name']), self.assertRaises(V4Error):
                manifest.validate_input(changed, resolved=True)

    def test_empty_tile_header_change_during_read_and_country_context_are_checked(self):
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        original = path.read_bytes(); path.write_bytes(b'')
        with self.assertRaises(V4Error) as caught:
            list(native_names_intake.read_member(self.root, item))
        self.assertEqual(caught.exception.code, 'required_part_empty'); path.write_bytes(original)
        rows = native_names_intake.read_member(self.root, item)
        self.assertEqual(next(rows)[0], 1)
        header = self.root / item['acquisition']['header_path']
        header.write_bytes(header.read_bytes().replace(b'\r\n', b'\n'))
        with self.assertRaises(V4Error) as caught:
            list(rows)
        self.assertEqual(caught.exception.code, 'input_changed_during_read')
        typed = {'excluded': False, 'country_context': 'WLS', 'postcode_norm': None, 'postcode_district': None}
        with self.assertRaises(V4Error) as caught:
            native_names_intake.validate_scope(typed, self.request['scope'], self.request['grants'][0])
        self.assertEqual(caught.exception.code, 'grant_scope_mismatch')
        allowed = deepcopy(self.request['scope']); allowed['territories'] = sorted([*allowed['territories'], 'GB-WLS'])
        native_names_intake.validate_scope(typed, allowed, self.request['grants'][0])

    def test_matching_alternative_and_bt_exclusion_survive_intake_and_replay(self):
        from pipeline.v4.engines.common import create_tables, rows
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        postcode = record(ID='AB12AA', NAME1='AB1 2AA', TYPE='other',
                          LOCAL_TYPE='Postcode', POSTCODE_DISTRICT='')
        path.write_bytes(tile_bytes([postcode | {'NAME2':'ab1  2aa'},
                                     postcode | {'NAME1':'BT1 2AA', 'NAME2':'   '}]))
        item = self.names_items(self.resolve())[0]
        tables = {'source': ('v4_work', 'mixed_names_source'),
                  'quarantine': ('v4_work', 'mixed_names_excluded')}
        with self.store.connect() as conn:
            create_tables(conn, tables)
            for operation in (native_names_intake.materialize, native_names_intake.validate):
                operation(conn, self.root, item, tables,
                          scope=self.request['scope'], grant=self.request['grants'][0])
            source, = rows(conn, tables['source'])
            exclusion, = rows(conn, tables['quarantine'])
            self.assertEqual(source['fields']['typed']['postcode_norm'], 'AB12AA')
            self.assertEqual(source['fields']['native']['NAME2'], 'ab1  2aa')
            self.assertEqual(exclusion['source_record'], 'row:2')
            self.assertNotIn('BT1', repr((source, exclusion)))

    def test_contradictory_postcode_alternative_refuses_fresh_and_replay_redacted(self):
        from pipeline.v4.engines.common import create_tables
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        item = self.names_items(self.resolve())[0]
        for alternative in ('AB1 2AB', 'BT1 2AA', 'JE1 1AA'):
            row = record(ID='AB12AA', NAME1='AB1 2AA', NAME2=alternative,
                         LOCAL_TYPE='Postcode', TYPE='other', POSTCODE_DISTRICT='')
            path.write_bytes(tile_bytes([row]))
            item['envelope'].update(bytes=path.stat().st_size, records=1,
                                    member_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
            for operation in (native_names_intake.materialize, native_names_intake.validate):
                tables = {'source': ('v4_work', 'contradiction_source'),
                          'quarantine': ('v4_work', 'contradiction_quarantine')}
                with self.subTest(alternative=alternative, operation=operation.__name__):
                    with self.store.connect() as conn:
                        create_tables(conn, tables)
                        with self.assertRaises(V4Error) as caught, conn.transaction():
                            operation(conn, self.root, item, tables,
                                      scope=self.request['scope'], grant=self.request['grants'][0])
                        self.assertNotIn(alternative, str(caught.exception))
                        for table in tables.values():
                            self.assertEqual(conn.execute(sql.SQL('SELECT count(*) FROM {}.{}').format(
                                *map(sql.Identifier, table))).fetchone()[0], 0)
                        conn.rollback()

    def test_non_gb_postal_domains_refuse_fresh_intake_and_cached_reuse_without_retention(self):
        from pipeline.v4.engines.common import create_tables
        from psycopg.types.json import Jsonb
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        # Even broader permissions cannot make unsupported source combinations valid.
        scope = deepcopy(self.request['scope'])
        grant = deepcopy(self.request['grants'][0])
        scope['territories'] = grant['territories'] = ['GB-ENG', 'GY', 'IM', 'JE', 'SPECIAL']
        policy.validate_scope(scope)
        policy.validate_grant(grant)
        for district in ('GY1', 'JE1', 'IM1', 'GIR'):
            for full_postcode in (False, True):
                row = record(POSTCODE_DISTRICT=district, NAME1='out-of-domain-private-name')
                if full_postcode:
                    inward = '0AA' if district == 'GIR' else '1AA'
                    row.update(ID=district + inward, NAME1=district + ' ' + inward, TYPE='other',
                               LOCAL_TYPE='Postcode', POSTCODE_DISTRICT='')
                path.write_bytes(tile_bytes([record(), row]))
                item = self.names_items(self.resolve())[0]
                with self.subTest(district=district, full_postcode=full_postcode):
                    # Includes Kevin's exact JE11AA / JE1 1AA / England case
                    # under GB-ENG-only permissions, before broader grant checks.
                    with self.assertRaises(V4Error) as caught:
                        native_names_intake.validate_scope(native_names.parse_row(row),
                            {'territories': ['GB-ENG']}, {'territories': ['GB-ENG']})
                    self.assertEqual(caught.exception.code, 'unsupported_source_territory')
                    with self.assertRaises(V4Error) as caught:
                        with self.store.connect() as conn:
                            create_tables(conn, tables)
                            native_names_intake.materialize(conn, self.root, item, tables, scope=scope, grant=grant)
                    self.assertEqual(caught.exception.code, 'unsupported_source_territory')
                    self.assertNotIn(district, str(caught.exception))
                    self.assertNotIn('private-name', str(caught.exception))
                    with self.store.connect() as conn:
                        for table in tables.values():
                            self.assertIsNone(conn.execute('SELECT to_regclass(%s)', ('.'.join(table),)).fetchone()[0])
                        # Simulate a cache admitted by the old country-only check.
                        # Validation must refuse it even when its source bytes agree.
                        create_tables(conn, tables)
                        for source_record in native_names_intake.read_member(self.root, item):
                            source = native_names_intake.source_row(item, source_record)
                            conn.execute('INSERT INTO v4_work.names_source VALUES (%s,%s,%s,%s,%s)',
                                         (source['input_id'], source['row_number'], None, None, Jsonb(source['fields'])))
                        with self.assertRaises(V4Error) as caught:
                            native_names_intake.validate(conn, self.root, item, tables, scope=scope, grant=grant)
                        self.assertEqual(caught.exception.code, 'unsupported_source_territory')
                        self.assertEqual(conn.execute("SELECT count(*) FROM pg_cursors WHERE name LIKE 'v4_native_names_%'").fetchone()[0], 0)
                        # The simulated legacy payload is test-only and is never committed.
                        conn.rollback()

    def test_gb_cross_border_context_requires_both_scope_and_grant_on_intake_and_reuse(self):
        from pipeline.v4.engines.common import create_tables
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        # CF does not override an England within-or-nearest context. Exercise
        # each postcode-bearing field independently, including denied grants.
        for row in (record(POSTCODE_DISTRICT='CF1'),
                    record(ID='CF10AA', NAME1='CF1 0AA', TYPE='other', LOCAL_TYPE='Postcode', POSTCODE_DISTRICT='')):
            path.write_bytes(tile_bytes([row]))
            item = self.names_items(self.resolve())[0]
            scope, grant = deepcopy(self.request['scope']), deepcopy(self.request['grants'][0])
            scope['territories'] = grant['territories'] = ['GB-ENG']
            with self.store.connect() as conn:
                create_tables(conn, tables)
                native_names_intake.materialize(conn, self.root, item, tables, scope=scope, grant=grant)
                native_names_intake.validate(conn, self.root, item, tables, scope=scope, grant=grant)
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.names_source').fetchone()[0], 1)
            for denied_field in ('scope', 'grant'):
                denied_scope, denied_grant = deepcopy(scope), deepcopy(grant)
                {'scope': denied_scope, 'grant': denied_grant}[denied_field]['territories'] = ['GB-WLS']
                for operation in (native_names_intake.materialize, native_names_intake.validate):
                    with self.subTest(local_type=row['LOCAL_TYPE'], denied_field=denied_field, operation=operation.__name__):
                        with self.assertRaises(V4Error) as caught:
                            with self.store.connect() as conn:
                                # Reuse a matching retained cache; COPY must also
                                # refuse before writing any denied source payload.
                                operation(conn, self.root, item, tables, scope=denied_scope, grant=denied_grant)
                        self.assertEqual(caught.exception.code, 'grant_scope_mismatch')
            with self.store.connect() as conn:
                self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.names_source').fetchone()[0], 1)
                for table in tables.values():
                    conn.execute(sql.SQL('DROP TABLE {}').format(sql.Identifier(*table)))

    def test_exact_publication_and_missing_header_refuse_before_tile_content(self):
        for field in ('source_release', 'source_epoch', 'parser_release'):
            request = deepcopy(self.request)
            item = self.names_items(request)[0]
            if field == 'source_release':
                item['envelope']['source_release'] = '2026-12'
            elif field == 'source_epoch':
                item['envelope']['coverage']['source_epoch'] = '2026-12-01'
            else:
                item['parser']['release']['publication_month'] = '2026-12'
                item['envelope']['parser_digest'] = c.canonical_digest(item['parser'])
            with self.subTest(field=field), patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
                with self.assertRaises(V4Error):
                    self.resolve(request)
        item = self.names_items(self.request)[0]
        (self.root / item['acquisition']['header_path']).unlink()
        with patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
            with self.assertRaises(V4Error) as caught:
                self.resolve()
        self.assertEqual(caught.exception.code, 'required_part_missing')

    def test_second_copy_eof_mismatch_rolls_back_both_private_relations(self):
        from pipeline.v4.engines.common import create_tables
        lock = self.resolve(); item = self.names_items(lock)[0]
        path = self.root / item['acquisition']['path']; original = path.read_bytes()
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        original_reader = native_names_intake.read_member
        reads = 0
        def changed_before_quarantine(root, current, **kwargs):
            nonlocal reads
            reads += 1
            if reads == 2:
                path.write_bytes(original.replace(b'25000', b'25001'))
            yield from original_reader(root, current, **kwargs)
        with patch.object(native_names_intake, 'read_member', side_effect=changed_before_quarantine):
            with self.assertRaises(V4Error) as caught:
                with self.store.connect() as conn:
                    create_tables(conn, tables)
                    native_names_intake.materialize(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
        self.assertEqual(caught.exception.code, 'input_digest_mismatch'); self.assertEqual(reads, 2)
        with self.store.connect() as conn:
            for table in tables.values():
                self.assertIsNone(conn.execute('SELECT to_regclass(%s)', ('.'.join(table),)).fetchone()[0])
        path.write_bytes(original)
        with self.store.connect() as conn:
            create_tables(conn, tables)
            native_names_intake.materialize(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            native_names_intake.validate(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            self.assertEqual(conn.execute('SELECT row_number FROM v4_work.names_source ORDER BY row_number').fetchall(), [(1,), (3,)])
            self.assertEqual(conn.execute('SELECT source_record,count FROM v4_work.names_quarantine').fetchall(), [('row:2', 1)])

    def test_reuse_reconciliation_detects_changed_or_extra_exclusions_and_closes_cursors(self):
        from pipeline.v4.engines.common import create_tables
        lock = self.resolve(); item = self.names_items(lock)[0]
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        with self.store.connect() as conn:
            create_tables(conn, tables)
            native_names_intake.materialize(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            for mutation in ("UPDATE v4_work.names_quarantine SET count=2",
                             "INSERT INTO v4_work.names_quarantine SELECT input_id,'row:20',rule_id,severity,count,diagnostic_reference FROM v4_work.names_quarantine",
                             "UPDATE v4_work.names_source SET fields='{}'::jsonb WHERE row_number=1"):
                with self.subTest(mutation=mutation):
                    conn.execute('SAVEPOINT corrupt_receipt')
                    conn.execute(mutation)
                    with self.assertRaises(V4Error) as caught:
                        native_names_intake.validate(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
                    self.assertEqual(caught.exception.code, 'provenance_broken')
                    self.assertEqual(conn.execute("SELECT count(*) FROM pg_cursors WHERE name LIKE 'v4_native_names_%'").fetchone()[0], 0)
                    conn.execute('ROLLBACK TO SAVEPOINT corrupt_receipt')
                    native_names_intake.validate(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
                    conn.execute('RELEASE SAVEPOINT corrupt_receipt')

    def test_all_excluded_member_keeps_only_sanitized_logical_coordinates(self):
        from pipeline.v4.engines.common import create_tables
        item = self.names_items(self.request)[0]
        path = self.root / item['acquisition']['path']
        path.write_bytes(tile_bytes([record(POSTCODE_DISTRICT='BT1', NAME1='excluded-private-name',
                                           ID='excluded-private-id') for _ in range(12)]))
        lock = self.resolve(); item = self.names_items(lock)[0]
        tables = {'source': ('v4_work', 'names_source'), 'quarantine': ('v4_work', 'names_quarantine')}
        with self.store.connect() as conn:
            create_tables(conn, tables)
            native_names_intake.materialize(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            native_names_intake.validate(conn, self.root, item, tables, scope=lock['scope'], grant=lock['grants'][0])
            self.assertEqual(conn.execute('SELECT count(*) FROM v4_work.names_source').fetchone()[0], 0)
            rows = conn.execute('SELECT * FROM v4_work.names_quarantine ORDER BY length(source_record), source_record COLLATE "C"').fetchall()
            self.assertEqual(rows, [(item['input_id'], f'row:{number}', 'territory_excluded', 'excluded', 1, None) for number in range(1, 13)])
            self.assertNotIn('excluded-private', json.dumps(rows)); self.assertNotIn('BT1', json.dumps(rows))

    @unittest.skipUnless(os.environ.get('V4_INSTALLED_CLI'), 'requires fresh installed CLI acceptance')
    def test_installed_cli_refuses_native_build_before_source_access(self):
        lock = self.resolve(); lock_path = self.root / 'lock.json'; service.write_lock(lock, lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)
        # A missing source directory would expose any accidental read before the
        # native intake-only refusal; the subprocess imports only its wheel.
        (self.root / 'inputs').rename(self.root / 'withheld-inputs')
        env = {key: value for key, value in os.environ.items() if not key.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
        env['PIPELINE_DSN'] = self.dsn
        result = subprocess.run([os.environ['V4_INSTALLED_CLI'], 'v4', 'build', '--environment', 'lab',
            '--root', str(self.root), '--lock', str(lock_path), '--checkout', 'a'*40],
            cwd=self.root, env=env, text=True, capture_output=True)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertEqual(json.loads(result.stdout)['error']['code'], 'execution_unsupported')

    def test_complete_roster_late_failure_resumes_and_reuses_without_leaking_excluded_payload(self):
        started = time.monotonic()
        lock = self.resolve()
        lock_path = self.root / 'lock.json'; service.write_lock(lock, lock_path)
        with self.store.connect() as conn:
            register_grants(conn, lock)
        target = self.names_items(lock)[-1]
        path = self.root / target['acquisition']['path']; original = path.read_bytes()
        original_reader = native_names_intake.read_member
        reads = 0
        def changed_before_quarantine(root, item, **kwargs):
            nonlocal reads
            if item['role'] == target['role']:
                reads += 1
                if reads == 3:
                    path.write_bytes(original.replace(b'25000', b'25001'))
            yield from original_reader(root, item, **kwargs)
        admitted = 0
        original_record = PostgresStore.record_run_node
        def record_progress(store, conn, run_id, result):
            nonlocal admitted
            original_record(store, conn, run_id, result)
            if result['role'].startswith('I:os_open_names.'):
                admitted += 1
                if admitted % 100 == 0:
                    print(f'Names cold intake: {admitted}/819 tiles recorded after {time.monotonic() - started:.3f}s', flush=True)
        print('Names acceptance: full 819-tile cold run, one worker; final tile will fail during second COPY.', flush=True)
        with patch.object(native_names_intake, 'read_member', side_effect=changed_before_quarantine), \
                patch.object(PostgresStore, 'record_run_node', record_progress):
            with self.assertRaises(V4Error) as caught:
                run_lock(self.dsn, self.target, lock_path, checkout='a'*40, through='I', workers=1)
        self.assertEqual(caught.exception.code, 'input_digest_mismatch',
                         f'Unexpected failure after {admitted} native admissions and {reads} target reads: {caught.exception}')
        self.assertEqual(reads, 3)
        first_seconds = time.monotonic() - started
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("""SELECT count(*) FROM v4_meta.materialization m JOIN v4_meta.node n USING(node_key)
                WHERE n.manifest->>'stage'='I' AND n.manifest->'dependencies'->0->>'role'=%s""", (target['role'],)).fetchone()[0], 0)
            run_id = str(conn.execute('SELECT run_id FROM v4_meta.run').fetchone()[0])
            previous = {role: (key, semantic, lineage, physical) for role, key, semantic, lineage, physical in
                        conn.execute('''SELECT e.node_role,e.node_key,m.semantic_hash,m.lineage_hash,m.physical_hash
                            FROM v4_meta.run_node e JOIN v4_meta.materialization m USING(materialization_id)
                            WHERE e.run_id=%s AND e.node_role LIKE 'I:os_open_names.%%' ''', (run_id,)).fetchall()}
        self.assertEqual(len(previous), 818)
        print(f'Names acceptance: cold failure confirmed after {first_seconds:.3f}s; 818 tiles admitted, final tile rolled back.', flush=True)
        path.write_bytes(original)
        resume_started = time.monotonic()
        print('Names acceptance: starting complete two-worker resume and verification of every admitted tile.', flush=True)
        if os.environ.get('V4_INSTALLED_CLI'):
            env = {key: value for key, value in os.environ.items() if not key.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
            env['PIPELINE_DSN'] = self.dsn
            result = subprocess.run([os.environ['V4_INSTALLED_CLI'], 'v4', 'ingest', '--environment', 'lab',
                '--root', str(self.root), '--lock', str(lock_path), '--checkout', 'a'*40,
                '--workers', '2', '--resume', run_id], cwd=self.root, env=env, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            resumed = json.loads(result.stdout)['result']
        else:
            resumed = run_lock(self.dsn, self.target, lock_path, checkout='a'*40, through='I', workers=2, resume=run_id)
        resume_seconds = time.monotonic() - resume_started
        names_nodes = [row for row in resumed['nodes'] if row['role'].startswith('I:os_open_names.')]
        self.assertEqual(len(names_nodes), 819)
        self.assertEqual(sum(row['decision'] == 'verified_reuse' for row in names_nodes), 818)
        with self.store.connect() as conn:
            for node in names_nodes:
                if node['role'] in previous:
                    self.assertEqual(tuple(node[key] for key in ('node_key', 'semantic_sha256', 'lineage_sha256', 'physical_sha256')),
                                     previous[node['role']])
                self.assertEqual(node['outputs']['quarantine']['row_count'], 1 if node['role'] == 'I:os_open_names.hp40' else 0)
                self.assertEqual(node['outputs']['source']['row_count'], 2 if node['role'] == 'I:os_open_names.hp40' else 1)
            node = next(row for row in names_nodes if row['role'] == 'I:os_open_names.hp40')
            source, quarantine = node['outputs']['source'], node['outputs']['quarantine']
            rows = conn.execute(sql.SQL('SELECT row_number,fields FROM {} ORDER BY row_number').format(
                sql.Identifier(source['table_schema'], source['table_name']))).fetchall()
            self.assertEqual([row[0] for row in rows], [1, 3])
            self.assertEqual(rows[0][1]['native']['NAME1'], 'O’Brien Road,\nfirst logical record')
            exclusions = conn.execute(sql.SQL('SELECT * FROM {}').format(
                sql.Identifier(quarantine['table_schema'], quarantine['table_name']))).fetchall()
            self.assertEqual(exclusions, [(self.names_items(lock)[0]['input_id'], 'row:2', 'territory_excluded', 'excluded', 1, None)])
            self.assertNotIn('excluded-private', json.dumps(rows + exclusions)); self.assertNotIn('BT1', json.dumps(rows + exclusions))
        print(json.dumps({'schema': 'v4.names-intake-test/1', 'native_tiles': len(names_nodes),
                          'cold_seconds': round(first_seconds, 3), 'resume_seconds': round(resume_seconds, 3),
                          'reused_native_tiles': len(previous), 'restored_native_tiles': 1,
                          'retained_records': sum(row['outputs']['source']['row_count'] for row in names_nodes),
                          'excluded_records': sum(row['outputs']['quarantine']['row_count'] for row in names_nodes),
                          'receipt_digest': c.canonical_digest([{key: row[key] for key in (
                              'role', 'node_key', 'semantic_sha256', 'lineage_sha256', 'physical_sha256')}
                              for row in sorted(names_nodes, key=lambda row: row['role'])]),
                          'installed_resume': bool(os.environ.get('V4_INSTALLED_CLI'))}), flush=True)
        with patch.object(native_names_intake, 'read_member', side_effect=AssertionError('must refuse before reads')):
            with self.assertRaises(V4Error) as caught:
                run_lock(self.dsn, self.target, lock_path, checkout='a'*40)
        self.assertEqual(caught.exception.code, 'execution_unsupported')
        denied = deepcopy(lock['grants'][0]); denied.update(decision='deny', revision='2')
        with self.store.connect() as conn:
            register_grants(conn, {'grants': [denied]})
        with patch.object(native_names_intake, 'read_member', side_effect=AssertionError('must refuse before reads')):
            with self.assertRaises(V4Error):
                run_lock(self.dsn, self.target, lock_path, checkout='a'*40, through='I', workers=2)
