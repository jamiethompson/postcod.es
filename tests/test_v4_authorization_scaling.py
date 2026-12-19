"""Grouped declarations preserve per-input permission and canonical semantics."""
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4 import canonical as c, manifest, policy, service
from pipeline.v4.errors import V4Error
from v4_policy_fixture import make_request


class AuthorizationScalingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.request = make_request(self.root)
        self.grant = self.request['grants'][0]

    def evaluate(self, inputs=None):
        policy.evaluate_inputs(self.grant, self.request['inputs'] if inputs is None else inputs,
                               profile='fixture', environment='lab', scope=self.request['scope'])

    def test_each_member_retains_its_own_role_release_and_field_checks(self):
        for mutation in ('role', 'release', 'field'):
            inputs = deepcopy(self.request['inputs'])
            if mutation == 'role': inputs[-1]['role'] = 'unreviewed.part01'
            if mutation == 'release': inputs[-1]['envelope']['source_release'] = 'unreviewed'
            if mutation == 'field': inputs[-1]['acquisition']['expected_header'].append('UNREVIEWED')
            with self.subTest(mutation=mutation), self.assertRaises(V4Error) as caught:
                self.evaluate(inputs)
            self.assertEqual(caught.exception.code, 'grant_scope_mismatch')

    def test_expiry_is_rechecked_for_a_later_member_in_the_same_call(self):
        before = datetime(2097, 12, 31, tzinfo=timezone.utc)
        due = datetime(2098, 1, 1, tzinfo=timezone.utc)
        with patch.object(policy, 'operation_time', side_effect=[before, due]), self.assertRaises(V4Error) as caught:
            self.evaluate(self.request['inputs'][:2])
        self.assertEqual(caught.exception.code, 'grant_review_required')

    def test_no_permission_or_declaration_result_survives_between_calls(self):
        self.evaluate()
        self.grant['decision'] = 'revoked'
        with self.assertRaises(V4Error) as caught: self.evaluate()
        self.assertEqual(caught.exception.code, 'grant_revoked')
        self.grant['decision'] = 'allow'
        self.grant['roles'].append(self.grant['roles'][0])
        with self.assertRaises(V4Error): self.evaluate()

    def test_semantic_lock_matches_repeated_digest_reference(self):
        spec = self.root / 'request.json'; spec.write_text(json.dumps(self.request))
        lock = service.resolve_lock(spec, environment='lab', root=self.root)
        expected = deepcopy(lock['lock'])
        grants = {grant['id']: grant for grant in lock['grants']}
        expected['inputs'] = sorted(({'role': item['role'], 'input_id': item['input_id'],
            'grant_digest': c.canonical_digest(grants[item['grant_id']])} for item in lock['inputs']),
            key=lambda item: item['role'].encode())
        self.assertEqual(c.canonical_bytes(manifest.semantic_lock(lock)), c.canonical_bytes(expected))

    def test_ascii_fast_path_preserves_control_escaping_and_unicode_refusals(self):
        text = ''.join(map(chr, range(128)))
        self.assertEqual(c.canonical_bytes({'text': text}),
                         json.dumps({'text': text}, ensure_ascii=False, separators=(',', ':')).encode())
        self.assertEqual(c.canonical_bytes('e\u0301'), '"é"'.encode())
        for value in ('\ud800', '\udfff', 'ascii\ud800', '\ud800\udfff'):
            with self.subTest(value=repr(value)), self.assertRaises(V4Error): c.canonical_bytes(value)
