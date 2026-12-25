"""Independent authority and frozen-encoding checks for per-operation grouping."""
from copy import deepcopy
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
sys.path.insert(0, str(ROOT / 'scripts/v4_registry'))
import harness
from pipeline.v4 import canonical, manifest, policy, service
from pipeline.v4.errors import V4Error
from pipeline.v4.store import PostgresStore
from v4_m2_store_fixture import database, register_grants
from v4_policy_fixture import make_request

spec = importlib.util.spec_from_file_location('c0_independent_oracle',
        ROOT / 'docs/spec/pipeline_v4/contracts/validate_vectors.py')
oracle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(oracle)


class IndependentGroupedAuthorizationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='m3-quinn-authorization-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.request = make_request(self.root)
        second = deepcopy(self.request['grants'][0])
        second.update(id='fixture-second', attribution='Invented bilingual attribution: Dŵr.')
        self.request['grants'].append(second)
        for item in self.request['inputs'][1::2]:
            item['grant_id'] = second['id']

    def resolve(self):
        path = self.root / 'request.json'
        path.write_text(json.dumps(self.request))
        return service.resolve_lock(path, environment='lab', root=self.root)

    def test_interleaved_grant_groups_check_every_later_product_and_permission(self):
        for mutation in ('product', 'purpose', 'territory', 'environment', 'fixture_authority'):
            value = deepcopy(self.request)
            grant = value['grants'][1]
            if mutation == 'product':
                final = next(item for item in reversed(value['inputs']) if item['grant_id'] == grant['id'])
                grant['products'].remove(final['envelope']['product'])
            elif mutation == 'purpose':
                grant['purposes']['derivation'] = False
            elif mutation == 'territory':
                grant['territories'] = ['GB-WLS']
            elif mutation == 'environment':
                grant['environments'] = ['production']
            else:
                grant['fixture_only'] = False
            with self.subTest(mutation=mutation), self.assertRaises(V4Error) as raised:
                manifest.validate_shared(value, environment='lab', resolved=False)
            self.assertEqual(raised.exception.code, 'grant_scope_mismatch')
        malformed = deepcopy(self.request)
        malformed['inputs'][-1]['mapping']['unknown'] = 'private-invalid-input'
        with self.assertRaises(V4Error) as raised:
            manifest.validate_shared(malformed, environment='lab', resolved=False)
        self.assertEqual(raised.exception.code, 'schema_mismatch')
        self.assertNotIn('private-invalid-input', str(raised.exception))

    def test_grouped_semantic_lock_matches_frozen_oracle_for_multiple_grants(self):
        lock = self.resolve()
        grants = {grant['id']: grant for grant in lock['grants']}
        expected = {
            'schema': 'v4.lock/1', 'profile': lock['profile'], 'as_of': lock['as_of'],
            'scope_digest': oracle.digest(lock['scope']), 'policy_digest': oracle.digest(lock['policy']),
            'inputs': [{'role': item['role'], 'input_id': item['input_id'],
                        'grant_digest': oracle.digest(grants[item['grant_id']])} for item in lock['inputs']],
            'config_digest': oracle.digest(lock['config'])}
        self.assertEqual(canonical.canonical_bytes(manifest.semantic_lock(lock)), oracle.canonical(expected))
        self.assertEqual(lock['lock_digest'], oracle.digest(expected))
        changed = deepcopy(lock)
        changed['grants'][1]['attribution'] += ' Revised.'
        self.assertNotEqual(manifest.semantic_lock(changed), expected)
        for before, after in zip(expected['inputs'], manifest.semantic_lock(changed)['inputs']):
            item = next(item for item in lock['inputs'] if item['role'] == before['role'])
            self.assertEqual(before['grant_digest'] == after['grant_digest'], item['grant_id'] != 'fixture-second')

    def test_ascii_fast_path_matches_frozen_oracle_inside_mixed_nested_values(self):
        samples = ['', ''.join(map(chr, range(128))), 'plain ASCII / \\ "',
                   'e\u0301', '\u1100\u1161', 'x\U0001f4cd', '\uffff', '\U0010ffff']
        for value in samples:
            nested = {'z': [value, None, True, -9], 'e\u0301': {'ascii': value}, 'a': value}
            with self.subTest(value=repr(value)):
                self.assertEqual(canonical.canonical_bytes(nested), oracle.canonical(nested))
                self.assertEqual(canonical.loads(canonical.canonical_bytes(nested), sealed=True), oracle.normalized(nested))
        for bad in ({'é': 1, 'e\u0301': 2}, {'plain': '\ud800'}, {'\udfff': 'plain'}):
            with self.subTest(bad=repr(bad)), self.assertRaises(ValueError):
                oracle.canonical(bad)
            with self.assertRaises(V4Error):
                canonical.canonical_bytes(bad)
        with patch.object(canonical.unicodedata, 'unidata_version', '16.0.0'):
            with self.assertRaises(V4Error) as raised:
                canonical.canonical_bytes({'ascii': 'must still check runtime'})
        self.assertEqual(raised.exception.code, 'unicode_runtime_unsupported')


@unittest.skipUnless(os.environ.get('V4_TEST_POSTGRES_BIN'), 'requires owned PostgreSQL/PostGIS')
class IndependentCurrentAuthorizationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = harness.postgres(Path(os.environ['V4_TEST_POSTGRES_BIN']))
        cls.lab = cls.cluster.__enter__()
        cls.addClassCleanup(cls.cluster.__exit__, None, None, None)

    def test_new_authorization_observes_clock_and_registry_changes_without_mutating_lock(self):
        with tempfile.TemporaryDirectory(prefix='m3-quinn-current-grants-') as directory:
            root = Path(directory).resolve()
            request = make_request(root)
            path = root / 'request.json'; path.write_text(json.dumps(request))
            lock = service.resolve_lock(path, environment='lab', root=root)
            original = canonical.canonical_bytes(lock)
            dsn, target = database(self.lab, root)
            store = PostgresStore(dsn, target)
            with store.connect() as conn:
                register_grants(conn, lock)
                store.authorize(conn, lock)
                with patch.object(policy, 'operation_time', return_value=datetime(2099, 1, 1, tzinfo=timezone.utc)):
                    with self.assertRaises(V4Error) as raised:
                        store.authorize(conn, lock)
                self.assertEqual(raised.exception.code, 'grant_expired')
                store.authorize(conn, lock)
                for revision, decision, expected in [('2', 'revoked', 'grant_revoked'),
                                                       ('3', 'allow', 'grant_revision_changed')]:
                    changed = deepcopy(lock['grants'][0]); changed.update(revision=revision, decision=decision)
                    register_grants(conn, {'grants': [changed]})
                    with self.subTest(revision=revision), self.assertRaises(V4Error) as raised:
                        store.authorize(conn, lock)
                    self.assertEqual(raised.exception.code, expected)
                self.assertEqual(canonical.canonical_bytes(lock), original)


if __name__ == '__main__':
    unittest.main()
