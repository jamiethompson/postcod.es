"""Real local fixture boundary for M1 resolution and planning (no source network)."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
sys.path.insert(0, str(ROOT / "tests"))
from pipeline.v4 import canonical as c
from pipeline.v4.errors import V4Error
from pipeline.v4.identity import identity_digest, relation_bytes, validate_envelope
from pipeline.v4.service import resolve_lock, write_lock, plan_lock
from v4_policy_fixture import make_request, refresh_request


class IdentityRuntimeTests(unittest.TestCase):
    def test_frozen_envelope_hashes_and_rejections(self):
        vectors = json.loads((ROOT / "docs/spec/pipeline_v4/contracts/golden-v1.json").read_text())
        for vector in vectors["envelopes"]:
            with self.subTest(vector=vector["id"]):
                self.assertEqual(identity_digest(vector["value"]), vector["sha256"])
        for vector in vectors["invalid_envelopes"]:
            with self.subTest(vector=vector["id"]), self.assertRaises(V4Error):
                validate_envelope(vector["value"])

    def test_frozen_relation_streams_and_decimal_rounding(self):
        vectors = json.loads((ROOT / "docs/spec/pipeline_v4/contracts/golden-v1.json").read_text())
        for vector in vectors["relations"]:
            actual = relation_bytes(vector["schema"], vector["rows"])
            self.assertEqual(actual.decode(), vector["stream_utf8"].replace('\\n', '\n'))
            self.assertEqual(hashlib.sha256(actual).hexdigest(), vector["sha256"])
        for vector in vectors["decimals"]:
            self.assertEqual(c.fixed_decimal(vector["input"], vector["scale"]), vector["expected"])

    def test_normative_nullable_and_descending_order_and_duplicate_keys(self):
        schema = {"schema": "v4.relation-schema/1", "name": "nullable-key", "fields": [{"name": "id", "type": "int64", "nullable": True}],
                  "order_by": [{"field": "id", "direction": "desc", "nulls": "first"}]}
        actual = relation_bytes(schema, [[1], [None], [10]])
        self.assertEqual(actual.splitlines()[1:], [b'[null]', b'[10]', b'[1]'])
        schema["order_by"][0]["nulls"] = "last"
        self.assertEqual(relation_bytes(schema, [[None], [2], [1]]).splitlines()[1:], [b'[2]', b'[1]', b'[null]'])
        with self.assertRaises(V4Error):
            relation_bytes(schema, [[None], [None]])


class LocalPlanningTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.spec = make_request(self.root)

    def resolve(self, spec=None, environment="lab"):
        path = self.root / "request.json"
        path.write_text(json.dumps(self.spec if spec is None else spec))
        return resolve_lock(path, environment=environment, root=self.root)

    def plan(self, lock, records=None, name="lock.json"):
        path = self.root / name
        write_lock(lock, path)
        return plan_lock(path, environment="lab", root=self.root, cache_records=records)

    def test_resolve_write_plan_is_real_but_does_not_claim_materialization(self):
        (self.root / "v4-target.json").write_text('{"operator":"fixture"}')
        lock = self.resolve()
        self.assertEqual(len(lock["inputs"]), 7)
        plan = self.plan(lock)
        self.assertEqual(len(plan["nodes"]), 16)
        self.assertEqual(plan["status"], "planned")
        self.assertFalse(plan["execution_supported"])
        self.assertTrue(all(node["reason_codes"] for node in plan["nodes"]))
        self.assertEqual(plan["nodes"][0]["decision"], "recheck")
        with self.assertRaises(V4Error) as caught:
            write_lock(lock, self.root / "lock.json")
        self.assertEqual(caught.exception.code, "lock_already_exists")

    def test_ranking_config_preserves_every_upstream_identity(self):
        first = self.plan(self.resolve())
        changed = deepcopy(self.spec)
        changed["config"]["R"]["revision"] = "rank-change/2"
        refresh_request(changed)
        second = self.plan(self.resolve(changed), name="rank.json")
        a, b = ({node["role"]: node["node_key"] for node in plan["nodes"]} for plan in (first, second))
        self.assertTrue(all(a[role] == b[role] for role in a if role not in ("P", "R", "L")))
        self.assertTrue(all(a[role] != b[role] for role in ("P", "R", "L")))

    def test_input_hash_size_and_roster_fail_explicitly(self):
        for field, value in (("bytes", 1), ("records", 9), ("member_sha256", "f" * 64)):
            spec = deepcopy(self.spec)
            spec["inputs"][0]["envelope"][field] = value
            with self.subTest(field=field), self.assertRaises(V4Error) as caught:
                self.resolve(spec)
            self.assertEqual(caught.exception.code, "input_digest_mismatch")
        (self.root / "inputs/extra.csv").write_text("ID\n2\n")
        with self.assertRaises(V4Error) as caught:
            self.resolve()
        self.assertEqual(caught.exception.code, "unexpected_part")

    def test_expiry_uses_operation_time_and_fixture_production_is_separate(self):
        expired = deepcopy(self.spec)
        expired["as_of"] = "2020-01-02"
        expired["grants"][0]["valid_until"] = "2020-01-03T00:00:00Z"
        with self.assertRaises(V4Error) as caught:
            self.resolve(expired)
        self.assertEqual((caught.exception.code, caught.exception.exit_code), ("grant_expired", 3))
        with self.assertRaises(V4Error) as caught:
            self.resolve(environment="production")
        self.assertEqual(caught.exception.code, "target_scope_forbidden")

    def test_current_registry_is_pending_or_evaluated_without_rewriting_lock(self):
        lock = self.resolve()
        path = self.root / "immutable.json"
        write_lock(lock, path)
        original = path.read_bytes()
        self.assertEqual(plan_lock(path, environment="lab", root=self.root)["current_grant_state"], "pending")
        records = {grant["id"]: deepcopy(grant) for grant in lock["grants"]}
        self.assertEqual(plan_lock(path, environment="lab", root=self.root, grant_records=records)["current_grant_state"], "checked")
        for record, code in (({}, "grant_review_required"),
                             ({"fixture-local": dict(records["fixture-local"], decision="revoked", revision="2")}, "grant_revoked"),
                             ({"fixture-local": dict(records["fixture-local"], revision="2")}, "grant_revision_changed")):
            with self.subTest(code=code), self.assertRaises(V4Error) as caught:
                plan_lock(path, environment="lab", root=self.root, grant_records=record)
            self.assertEqual((caught.exception.code, caught.exception.exit_code), (code, 3))
            self.assertEqual(path.read_bytes(), original)

    def test_malformed_native_role_is_a_safe_failure(self):
        malformed = deepcopy(self.spec)
        malformed["inputs"][0]["envelope"]["role"] = []
        with self.assertRaises(V4Error) as caught:
            self.resolve(malformed)
        self.assertEqual(caught.exception.code, "schema_mismatch")
