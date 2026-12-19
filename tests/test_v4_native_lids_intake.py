"""Native-layout invented members through the existing owned PostgreSQL executor."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
sys.path.insert(0, str(ROOT / "scripts/v4_registry"))
import harness
from pipeline.v4 import canonical as c, manifest, service
from pipeline.v4.errors import V4Error
from pipeline.v4.executor import run_lock
from pipeline.v4.fixtures.golden import generate_fixture
from pipeline.v4.fixtures.request import refresh_request
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_native_lids import HEADER, csv_bytes, record, versions
from v4_m2_store_fixture import database, register_grants


def native_request(root, fingerprint):
    generate_fixture(root)
    request = refresh_request(root, engine_fingerprint=fingerprint)
    request['as_of'] = '2026-12-19'
    request['grants'][0]['fields'] = sorted(set(request['grants'][0]['fields']) | set(HEADER))
    for item in request['inputs']:
        item['envelope']['coverage']['source_epoch'] = '2026-12-01'
        product = item['envelope']['product']
        if product not in ('lids_10', 'lids_11'):
            continue
        raw = csv_bytes([record(product), record(product)])
        (root / item['acquisition']['path']).write_bytes(raw)
        versions_path = item['acquisition']['path'].removesuffix('.csv') + '_versions.json'
        metadata = json.dumps(versions(product)).encode()
        (root / versions_path).write_bytes(metadata)
        item['acquisition'].update(versions_path=versions_path, expected_header=HEADER)
        item['parser'] = manifest.native_lids_parser_descriptor(product, hashlib.sha256(metadata).hexdigest())
        item['mapping'] = manifest.native_lids_mapping()
        item['selection']['fields'] = sorted(HEADER)
        for name in ('bytes', 'records', 'member_sha256'):
            item['envelope'][name] = None
        for name in ('parser', 'mapping', 'selection'):
            item['envelope'][name + '_digest'] = c.canonical_digest(item[name])
    return request


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class NativeLidsIntakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-lids-'); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.dsn, self.target = database(self.lab, self.root)
        self.store = PostgresStore(self.dsn, self.target)
        with self.store.connect() as conn:
            self.fingerprint = engine_fingerprint(conn)
        self.request = native_request(self.root, self.fingerprint)
        self.request_path = self.root / 'request.json'
        self.request_path.write_text(json.dumps(self.request))
        self.lock = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        self.lock_path = self.root / 'lock.json'
        service.write_lock(self.lock, self.lock_path)
        with self.store.connect() as conn:
            register_grants(conn, self.lock)

    def run_intake(self, **kwargs):
        return run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40, through='I', **kwargs)

    def test_native_members_use_existing_materialization_and_verified_reuse(self):
        first = self.run_intake(workers=1)
        second = self.run_intake(workers=2)
        native = [node for node in first['nodes'] if node['role'].startswith(('I:lids_10.', 'I:lids_11.'))]
        self.assertEqual(len(native), 2)
        for node in native:
            self.assertEqual(node['outputs']['source']['row_count'], 2)
            reused = next(row for row in second['nodes'] if row['role'] == node['role'])
            self.assertEqual(reused['decision'], 'verified_reuse')
            self.assertEqual(reused['semantic_sha256'], node['semantic_sha256'])
        plan = service.plan_lock(self.lock_path, environment='lab', root=self.root)
        self.assertFalse(plan['execution_supported'])
        self.assertIn('native_intake_only', plan['reason_codes'])
        with self.assertRaises(V4Error) as caught:
            run_lock(self.dsn, self.target, self.lock_path, checkout='a' * 40)
        self.assertEqual(caught.exception.code, 'execution_unsupported')

    def test_versions_only_change_is_rejected_and_new_descriptor_changes_input_identity(self):
        item = next(item for item in self.lock['inputs'] if manifest.is_native_lids(item))
        path = self.root / item['acquisition']['versions_path']
        changed = path.read_bytes() + b'\n'
        path.write_bytes(changed)
        with self.assertRaises(V4Error) as caught: self.run_intake()
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')
        request = deepcopy(self.request)
        updated = next(row for row in request['inputs'] if row['role'] == item['role'])
        updated['parser'] = manifest.native_lids_parser_descriptor(item['envelope']['product'], hashlib.sha256(changed).hexdigest())
        updated['envelope']['parser_digest'] = c.canonical_digest(updated['parser'])
        self.request_path.write_text(json.dumps(request))
        resolved = service.resolve_lock(self.request_path, environment='lab', root=self.root)
        actual = next(row for row in resolved['inputs'] if row['role'] == item['role'])
        self.assertNotEqual(actual['input_id'], item['input_id'])

    def test_missing_or_extra_sidecar_is_not_silently_ignored(self):
        item = next(item for item in self.lock['inputs'] if manifest.is_native_lids(item))
        source = self.root / item['acquisition']['versions_path']
        source.rename(source.with_suffix('.unexpected'))
        with self.assertRaises(V4Error) as caught:
            service.validate_lock(self.lock, environment='lab', root=self.root)
        self.assertEqual(caught.exception.code, 'required_part_missing')

    def test_late_hash_failure_rolls_back_copy_and_resume_reuses_completed_members(self):
        from pipeline.v4 import native_lids_intake
        original = native_lids_intake.materialize
        target_item = next(item for item in self.lock['inputs'] if item['envelope']['product'] == 'lids_11')
        path = self.root / target_item['acquisition']['path']
        raw = path.read_bytes()
        def changed_after_initial_audit(conn, root, item, tables):
            if item['role'] == target_item['role']:
                # A valid, same-size change reaches COPY and fails the locked hash
                # at EOF. It cannot become visible as an admitted native member.
                path.write_bytes(raw.replace(b'20261201090000', b'20261202090000'))
            return original(conn, root, item, tables)
        with patch.object(native_lids_intake, 'materialize', side_effect=changed_after_initial_audit):
            with self.assertRaises(V4Error) as caught: self.run_intake(workers=1)
        self.assertEqual(caught.exception.code, 'input_digest_mismatch')
        with self.store.connect() as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM v4_meta.materialization m JOIN v4_meta.node n USING(node_key) WHERE n.manifest->>'stage'='I' AND n.manifest::text LIKE '%lids_11.%'").fetchone()[0], 0)
            run_id = str(conn.execute('SELECT run_id FROM v4_meta.run').fetchone()[0])
        path.write_bytes(raw)
        resumed = self.run_intake(workers=2, resume=run_id)
        self.assertTrue(any(row['decision'] == 'verified_reuse' for row in resumed['nodes']))
        self.assertEqual(resumed['status'], 'complete')

    def test_current_grant_denial_precedes_any_native_source_read(self):
        record_value = deepcopy(self.lock['grants'][0])
        record_value['decision'] = 'deny'
        record_value['revision'] = '2'
        with self.store.connect() as conn:
            register_grants(conn, {'grants': [record_value]})
        with patch('pipeline.v4.native_lids_intake.read_member', side_effect=AssertionError('must not read')):
            with self.assertRaises(V4Error): self.run_intake()

    @unittest.skipUnless(os.environ.get('V4_INSTALLED_CLI'), 'requires fresh installed CLI acceptance')
    def test_installed_cli_ingests_reuses_and_refuses_native_full_build(self):
        env = {key: value for key, value in os.environ.items() if not key.startswith(('PYTHON', 'PG', 'PIPELINE_'))}
        env['PIPELINE_DSN'] = self.dsn
        for command, workers, expected_code in (('ingest', 1, 0), ('ingest', 2, 0), ('build', 1, 2)):
            result = subprocess.run([os.environ['V4_INSTALLED_CLI'], 'v4', command,
                '--environment', 'lab', '--root', str(self.root), '--lock', str(self.lock_path),
                '--checkout', 'a' * 40, '--workers', str(workers)], cwd=self.root, env=env,
                text=True, capture_output=True)
            with self.subTest(command=command, workers=workers):
                self.assertEqual(result.returncode, expected_code, result.stdout + result.stderr)
                output = json.loads(result.stdout)
                if expected_code:
                    self.assertEqual(output['error']['code'], 'execution_unsupported')
                else:
                    self.assertEqual(output['result']['status'], 'complete')
                    native = [row for row in output['result']['nodes'] if row['role'].startswith(('I:lids_10.', 'I:lids_11.'))]
                    self.assertEqual(len(native), 2)
                    self.assertTrue(all(row['outputs']['source']['row_count'] == 2 for row in native))
                    if workers == 2:
                        self.assertTrue(all(row['decision'] == 'verified_reuse' for row in native))
