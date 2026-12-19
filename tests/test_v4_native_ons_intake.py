"""Invented native ONS members through restartable, authorized intake only."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from psycopg import sql

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from pipeline.v4 import canonical as c, manifest, service, native_ons_intake
from pipeline.v4.adapters import native_ons
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_ons import record, csv_bytes
from v4_m2_store_fixture import database, register_grants


def native_ons_request(root, fingerprint):
    generate_fixture(root)
    request = refresh_request(root, engine_fingerprint=fingerprint)
    request['as_of'] = '2026-12-19'
    inputs = []
    replaced = set()
    for original in request['inputs']:
        original['envelope']['coverage']['source_epoch'] = '2026-12-01'
        product = original['envelope']['product']
        if product not in ('onspd', 'nsul'):
            inputs.append(original)
            continue
        (root / original['acquisition']['path']).unlink()
        if product in replaced:
            continue
        replaced.add(product)
        members = (native_ons.ONSPD_MEMBERS[0],) if product == 'onspd' else native_ons.NSUL_MEMBERS
        header = list(native_ons.ONSPD_HEADER if product == 'onspd' else native_ons.NSUL_HEADER)
        for member in members:
            item = deepcopy(original)
            role = Path(member).stem.lower()
            publication = native_ons.expected_release(product)['publication_month']
            item['role'] = product + '.' + role
            item['envelope'].update(member=member, role=role, source_release=publication,
                                    coverage={'start': None, 'end': None, 'source_epoch': publication + '-01'},
                                    bytes=None, records=None, member_sha256=None)
            item['acquisition'].update(path='inputs/' + product + '/' + member, expected_header=header)
            item['parser'] = manifest.native_ons_parser_descriptor(product)
            item['mapping'] = manifest.native_ons_mapping(product)
            item['selection']['fields'] = sorted(header)
            for name in ('parser', 'mapping', 'selection'):
                item['envelope'][name + '_digest'] = c.canonical_digest(item[name])
            rows = [record(product), record(product)]
            if product == 'nsul':
                rows += [record(product, 'AB1 2AB'), record(product, '')]
            excluded = record(product, 'BT1 1ZZ', 'N92000002')
            excluded['UPRN' if product == 'nsul' else 'oac21ind'] = 'excluded-private-identifier'
            rows.append(excluded)
            path = root / item['acquisition']['path']
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(csv_bytes(rows, product))
            inputs.append(item)
    request['inputs'] = sorted(inputs, key=lambda item: item['role'])
    grant = request['grants'][0]
    grant['roles'] = sorted(item['role'] for item in inputs)
    grant['fields'] = sorted({field for item in inputs for field in item['selection']['fields']})
    grant['source_releases'] = sorted({item['envelope']['source_release'] for item in inputs})
    return request


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeOnsIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-ons-'); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            fingerprint = engine_fingerprint(conn)
        self.request = native_ons_request(self.root, fingerprint)
        self.request_path = self.root / 'request.json'
        self.request_path.write_text(json.dumps(self.request))
        self.lock = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        self.lock_path = self.root / 'lock.json'
        service.write_lock(self.lock, self.lock_path)
        with self.store.connect() as conn:
            register_grants(conn, self.lock)

    def run_intake(self, **kwargs):
        return run_lock(self.dsn, self.target, self.lock_path, checkout='a'*40, through='I', **kwargs)

    def ons_items(self):
        return [item for item in self.lock['inputs'] if manifest.is_native_ons(item)]

    def test_one_and_two_workers_preserve_members_unresolved_properties_and_sanitized_exclusions(self):
        first = self.run_intake(workers=1)
        second = self.run_intake(workers=2)
        rebuilt = self.run_intake(workers=2, rebuild=True)
        with self.store.connect() as conn:
            for item in self.ons_items():
                node = next(node for node in first['nodes'] if node['role'] == 'I:' + item['role'])
                reused = next(row for row in second['nodes'] if row['role'] == node['role'])
                self.assertEqual(reused['decision'], 'verified_reuse')
                self.assertEqual(reused['semantic_sha256'], node['semantic_sha256'])
                parallel = next(row for row in rebuilt['nodes'] if row['role'] == node['role'])
                self.assertEqual(parallel['semantic_sha256'], node['semantic_sha256'])
                output = node['outputs']['source']
                rows = conn.execute(sql.SQL('SELECT input_id,row_number,fields FROM {} ORDER BY row_number').format(
                    sql.Identifier(output['table_schema'], output['table_name']))).fetchall()
                expected_count = 2 if item['envelope']['product'] == 'onspd' else 4
                self.assertEqual([row[1] for row in rows], list(range(1, expected_count + 1)))
                self.assertEqual({row[0] for row in rows}, {item['input_id']})
                self.assertEqual(rows[0][2], rows[1][2])
                if item['envelope']['product'] == 'nsul':
                    self.assertEqual({row[2]['typed']['uprn'] for row in rows}, {123456789012})
                    self.assertEqual([row[2]['typed']['postcode_norm'] for row in rows], ['AB12AA', 'AB12AA', 'AB12AB', None])
                    self.assertEqual(rows[3][2]['typed']['postcode_missing_reason'], 'absent_from_code_point_open')
                output = node['outputs']['quarantine']
                exclusions = conn.execute(sql.SQL('SELECT * FROM {}').format(
                    sql.Identifier(output['table_schema'], output['table_name']))).fetchall()
                self.assertEqual(exclusions, [(item['input_id'], f'row:{expected_count + 1}', 'territory_excluded', 'excluded', 1, None)])
                retained = json.dumps(rows + exclusions)
                self.assertNotIn('excluded-private-identifier', retained)
                self.assertNotIn('BT1', retained)
        self.assertEqual(len(self.ons_items()), 12)
        self.assertEqual(len({item['input_id'] for item in self.ons_items()}), 12)
        plan = service.plan_lock(self.lock_path, environment='lab', root=self.root)
        self.assertFalse(plan['execution_supported']); self.assertIn('native_intake_only', plan['reason_codes'])
        with patch.object(native_ons_intake, 'read_member', side_effect=AssertionError('must refuse before reads')):
            with self.assertRaises(V4Error) as caught:
                run_lock(self.dsn, self.target, self.lock_path, checkout='a'*40)
        self.assertEqual(caught.exception.code, 'execution_unsupported')

    def test_incomplete_or_duplicated_nsul_roster_fails_before_member_reads(self):
        for duplicate in (False, True):
            request = deepcopy(self.request)
            members = [row for row in request['inputs'] if row['envelope']['product'] == 'nsul']
            if duplicate:
                members[-1]['envelope']['member'] = members[0]['envelope']['member']
            else:
                request['inputs'].remove(members[-1])
            request['grants'][0]['roles'] = sorted(row['role'] for row in request['inputs'])
            self.request_path.write_text(json.dumps(request))
            with self.subTest(duplicate=duplicate), patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
                with self.assertRaises(V4Error) as caught:
                    service.resolve_lock(self.request_path, environment='lab', root=self.root)
                self.assertEqual(caught.exception.code, 'source_roster_mismatch')

    def test_release_and_underlying_vintages_are_bound_and_cannot_be_silently_relabelled(self):
        item = next(row for row in self.ons_items() if row['envelope']['product'] == 'nsul')
        self.assertEqual(item['parser']['release'], {'publication_month': '2026-09', 'addressbase_epoch': 128,
                                                    'addressbase_release_date': '2026-06-25', 'code_point_open_month': '2026-05'})
        for mutation in ('release', 'coverage', 'source_release'):
            request = deepcopy(self.request)
            changed = next(row for row in request['inputs'] if row['role'] == item['role'])
            if mutation == 'release':
                changed['parser']['release']['code_point_open_month'] = '2026-09'
                changed['envelope']['parser_digest'] = c.canonical_digest(changed['parser'])
                self.assertNotEqual(changed['envelope']['parser_digest'], item['envelope']['parser_digest'])
            elif mutation == 'coverage':
                changed['envelope']['coverage']['source_epoch'] = '2026-12-01'
            else:
                changed['envelope']['source_release'] = '2026-12'
            self.request_path.write_text(json.dumps(request))
            with self.subTest(mutation=mutation), patch.object(manifest, 'audit_member', side_effect=AssertionError('must not read')):
                with self.assertRaises(V4Error):
                    service.resolve_lock(self.request_path, environment='lab', root=self.root)

    def test_empty_required_member_is_rejected(self):
        item = self.ons_items()[0]
        (self.root / item['acquisition']['path']).write_bytes(csv_bytes([], item['envelope']['product']))
        with self.assertRaises(V4Error) as caught:
            service.resolve_lock(self.request_path, environment='lab', root=self.root)
        self.assertEqual(caught.exception.code, 'required_part_empty')

    def test_second_copy_eof_mismatch_rolls_back_source_and_resume_reuses_completed_members(self):
        target = [row for row in self.ons_items() if row['envelope']['product'] == 'nsul'][-1]
        path = self.root / target['acquisition']['path']
        original_bytes = path.read_bytes()
        original_reader = native_ons_intake.read_member
        reads = 0
        def changed_before_quarantine(root, item, **kwargs):
            nonlocal reads
            if item['role'] == target['role']:
                reads += 1
                if reads == 3:  # audit, completed source COPY, then quarantine COPY
                    path.write_bytes(original_bytes.replace(b'AB1 2AA', b'AB1 2AB'))
            yield from original_reader(root, item, **kwargs)
        with patch.object(native_ons_intake, 'read_member', side_effect=changed_before_quarantine):
            with self.assertRaises(V4Error) as caught:
                self.run_intake(workers=1)
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')
        self.assertEqual(reads, 3)
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("""SELECT count(*) FROM v4_meta.materialization m
                JOIN v4_meta.node n USING(node_key) WHERE n.manifest->>'stage'='I'
                AND n.manifest->'dependencies'->0->>'role'=%s""", (target['role'],)).fetchone()[0], 0)
            run_id = str(conn.execute('SELECT run_id FROM v4_meta.run').fetchone()[0])
        path.write_bytes(original_bytes)
        resumed = self.run_intake(workers=2, resume=run_id)
        self.assertEqual(resumed['status'], 'complete')
        self.assertTrue(any(row['decision'] == 'verified_reuse' for row in resumed['nodes']))

    def test_current_grant_denial_precedes_source_access_on_cached_run(self):
        self.run_intake()
        denied = deepcopy(self.lock['grants'][0]); denied.update(decision='deny', revision='2')
        with self.store.connect() as conn:
            register_grants(conn, {'grants': [denied]})
        with patch.object(native_ons_intake, 'read_member', side_effect=AssertionError('must not read')):
            with self.assertRaises(V4Error):
                self.run_intake(workers=2)

    def test_nsul_missing_postcode_still_checks_its_observed_country_scope(self):
        item = next(row for row in self.ons_items() if row['envelope']['product'] == 'nsul')
        row = record('nsul', '', 'W92000004')
        (self.root / item['acquisition']['path']).write_bytes(csv_bytes([row], 'nsul'))
        request = deepcopy(self.request)
        self.request_path.write_text(json.dumps(request))
        lock = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        path = self.root / 'wales-lock.json'; service.write_lock(lock, path)
        with self.assertRaises(V4Error) as caught:
            run_lock(self.dsn, self.target, path, checkout='a'*40, through='I')
        self.assertEqual(caught.exception.code, 'grant_scope_mismatch')

    def test_exclusion_coordinates_reconcile_across_single_and_double_digit_rows(self):
        item = next(row for row in self.ons_items() if row['envelope']['product'] == 'nsul')
        excluded_numbers = {2, 10, 11}
        rows = [record('nsul', 'BT1 1ZZ', 'N92000002') if number in excluded_numbers else record('nsul')
                for number in range(1, 13)]
        (self.root / item['acquisition']['path']).write_bytes(csv_bytes(rows, 'nsul'))
        lock = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        path = self.root / 'exclusions-lock.json'; service.write_lock(lock, path)
        first = run_lock(self.dsn, self.target, path, checkout='a'*40, through='I')
        second = run_lock(self.dsn, self.target, path, checkout='a'*40, through='I', workers=2)
        output = next(row for row in first['nodes'] if row['role'] == 'I:' + item['role'])['outputs']
        self.assertEqual(output['source']['row_count'], 9)
        self.assertEqual(output['quarantine']['row_count'], 3)
        self.assertEqual(next(row for row in second['nodes'] if row['role'] == 'I:' + item['role'])['decision'], 'verified_reuse')

    @unittest.skipUnless(os.environ.get('V4_INSTALLED_CLI'), 'requires fresh installed CLI acceptance')
    def test_installed_cli_ingests_reuses_and_refuses_native_full_build(self):
        env = {key: value for key, value in os.environ.items() if not key.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
        env['PIPELINE_DSN'] = self.dsn
        for command, workers, expected_code in (('ingest', 1, 0), ('ingest', 2, 0), ('build', 1, 2)):
            result = subprocess.run([os.environ['V4_INSTALLED_CLI'], 'v4', command,
                '--environment', 'lab', '--root', str(self.root), '--lock', str(self.lock_path),
                '--checkout', 'a'*40, '--workers', str(workers)], cwd=self.root, env=env,
                text=True, capture_output=True)
            with self.subTest(command=command, workers=workers):
                self.assertEqual(result.returncode, expected_code, result.stdout + result.stderr)
                output = json.loads(result.stdout)
                if expected_code:
                    self.assertEqual(output['error']['code'], 'execution_unsupported')
                else:
                    self.assertEqual(output['result']['status'], 'complete')
                    native = [row for row in output['result']['nodes'] if row['role'].startswith(('I:onspd.', 'I:nsul.'))]
                    self.assertEqual(len(native), 12)
                    self.assertTrue(all(row['outputs']['quarantine']['row_count'] == 1 for row in native))
                    if workers == 2:
                        self.assertTrue(all(row['decision'] == 'verified_reuse' for row in native))
