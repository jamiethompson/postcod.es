"""Real local fixture boundary for M1 resolution and planning (no source network)."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import os
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
sys.path.insert(0, str(ROOT / "tests"))
from pipeline.v4 import canonical as c
from pipeline.v4.errors import V4Error
from pipeline.v4.identity import identity_digest, relation_bytes, validate_envelope
from pipeline.v4.service import resolve_lock, write_lock, plan_lock
from pipeline.v4.execution import new_attempt, validate_fence, validate_lease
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

    def test_duplicate_json_and_closed_nested_fields_fail_safely(self):
        path = self.root / "duplicate.json"
        path.write_text('{"é":1,"e\\u0301":2}')
        with self.assertRaises(V4Error) as caught:
            resolve_lock(path, environment="lab", root=self.root)
        self.assertEqual(caught.exception.code, "duplicate_json_key")
        for field in ("envelope", "acquisition", "mapping", "selection"):
            changed = deepcopy(self.spec)
            changed["inputs"][0][field]["secret_unknown_field"] = "NEVER_LOG_RAW"
            with self.subTest(field=field), self.assertRaises(V4Error) as caught:
                self.resolve(changed)
            self.assertEqual(caught.exception.code, "schema_mismatch")
            self.assertNotIn("NEVER_LOG_RAW", str(caught.exception))

    def test_traversal_and_escaping_symlink_are_rejected(self):
        changed = deepcopy(self.spec)
        changed["inputs"][0]["acquisition"]["path"] = "inputs/../secret.csv"
        with self.assertRaises(V4Error) as caught:
            self.resolve(changed)
        self.assertEqual(caught.exception.code, "unsafe_path")
        source = self.root / self.spec["inputs"][0]["acquisition"]["path"]
        outside = self.root / "outside.csv"
        outside.write_bytes(source.read_bytes())
        # Point outside the declared data root, not merely outside inputs/.
        with tempfile.TemporaryDirectory() as elsewhere:
            target = Path(elsewhere) / "private.csv"
            target.write_bytes(source.read_bytes())
            source.unlink(); source.symlink_to(target)
            with self.assertRaises(V4Error) as caught:
                self.resolve()
            self.assertEqual(caught.exception.code, "unsafe_path")

    def test_missing_and_repeated_physical_members_are_explicit(self):
        first = self.root / self.spec["inputs"][0]["acquisition"]["path"]
        raw = first.read_bytes()
        first.unlink()
        with self.assertRaises(V4Error) as caught:
            self.resolve()
        self.assertEqual(caught.exception.code, "required_part_missing")
        first.write_bytes(raw)
        second = self.root / self.spec["inputs"][1]["acquisition"]["path"]
        second.unlink(); os.link(first, second)
        with self.assertRaises(V4Error) as caught:
            self.resolve()
        self.assertEqual(caught.exception.code, "duplicate_file_identity")

    def test_pending_members_are_resolved_without_mutating_original_request_or_raw(self):
        request = deepcopy(self.spec)
        for item in request["inputs"]:
            for key in ("bytes", "records", "member_sha256"):
                item["envelope"][key] = None
        before = deepcopy(request)
        bytes_before = {path.name: path.read_bytes() for path in (self.root / "inputs").iterdir()}
        lock = self.resolve(request)
        self.assertEqual(request, before)
        self.assertTrue(all(item["envelope"]["records"] == 1 for item in lock["inputs"]))
        self.assertEqual({path.name: path.read_bytes() for path in (self.root / "inputs").iterdir()}, bytes_before)

    def test_denied_and_out_of_scope_grants_stop_before_source_audit(self):
        for decision, code in (("deny", "grant_denied"), ("review", "grant_review_required"), ("qa_only", "grant_scope_mismatch"), ("revoked", "grant_revoked")):
            changed = deepcopy(self.spec)
            changed["grants"][0]["decision"] = decision
            with patch("pipeline.v4.manifest.csv_parser.audit") as audit:
                with self.subTest(decision=decision), self.assertRaises(V4Error) as caught:
                    self.resolve(changed)
                self.assertEqual((caught.exception.code, caught.exception.exit_code), (code, 3))
                audit.assert_not_called()
        for field, value in (("fields", ["OTHER"]), ("territories", ["GB-SCT"]), ("source_releases", ["other-release"])):
            changed = deepcopy(self.spec); changed["grants"][0][field] = value
            with self.subTest(field=field), self.assertRaises(V4Error) as caught:
                self.resolve(changed)
            self.assertEqual(caught.exception.code, "grant_scope_mismatch")
        changed = deepcopy(self.spec); changed["grants"][0]["purposes"]["ranking"] = False
        with self.assertRaises(V4Error) as caught:
            self.resolve(changed)
        self.assertEqual(caught.exception.code, "grant_scope_mismatch")

    def test_valid_until_is_exclusive_and_review_due_is_current(self):
        with patch("pipeline.v4.policy.operation_time", return_value=datetime(2099, 1, 1, tzinfo=timezone.utc)):
            with self.assertRaises(V4Error) as caught:
                self.resolve()
        self.assertEqual(caught.exception.code, "grant_expired")
        with patch("pipeline.v4.policy.operation_time", return_value=datetime(2098, 1, 1, tzinfo=timezone.utc)):
            with self.assertRaises(V4Error) as caught:
                self.resolve()
        self.assertEqual(caught.exception.code, "grant_review_required")

    def test_csv_schema_mismatch_never_logs_source_values(self):
        source = self.root / self.spec["inputs"][0]["acquisition"]["path"]
        source.write_bytes(b'ID\n1\nPRIVATE_VALUE,TOO_MANY_COLUMNS\n')
        changed = deepcopy(self.spec)
        for key in ("bytes", "records", "member_sha256"):
            changed["inputs"][0]["envelope"][key] = None
        with self.assertRaises(V4Error) as caught:
            self.resolve(changed)
        self.assertEqual(caught.exception.code, "schema_mismatch")
        self.assertNotIn("PRIVATE_VALUE", str(caught.exception))

    def test_relocation_and_retrieval_metadata_do_not_change_semantic_keys(self):
        first = self.plan(self.resolve())
        with tempfile.TemporaryDirectory() as elsewhere:
            root = Path(elsewhere)
            shutil.copytree(self.root / "inputs", root / "native")
            moved = deepcopy(self.spec); moved["input_directory"] = "native"
            for item in moved["inputs"]:
                item["acquisition"]["path"] = item["acquisition"]["path"].replace("inputs/", "native/", 1)
                item["acquisition"]["retrieved_utc"] = "2026-12-19T01:02:03Z"
            path = root / "request.json"; path.write_text(json.dumps(moved))
            lock = resolve_lock(path, environment="lab", root=root)
            write_lock(lock, root / "lock.json")
            second = plan_lock(root / "lock.json", environment="lab", root=root)
        self.assertEqual(first["lock_digest"], second["lock_digest"])
        self.assertEqual([n["node_key"] for n in first["nodes"]], [n["node_key"] for n in second["nodes"]])

    def test_language_order_invalidates_names_and_downstream_display_decisions(self):
        def keys(languages):
            request = deepcopy(self.spec)
            request["config"]["N"]["parameters"]["languages"] = languages
            lock = self.resolve(refresh_request(request))
            plan = self.plan(lock, name=languages[0] + ".json")
            return {node["role"]: node["node_key"] for node in plan["nodes"]}

        english = keys(["en", "cy"])
        welsh = keys(["cy", "en"])
        changed = {role for role in english if english[role] != welsh[role]}
        self.assertEqual(changed, {"P", "N", "E", "S", "R", "L"})

    def test_names_change_preserves_property_support_and_unrelated_grant_changes_are_scoped(self):
        first = self.plan(self.resolve())
        changed = deepcopy(self.spec); changed["config"]["N"]["parameters"]["aliases"] = ["STREET=>ST"]
        second = self.plan(self.resolve(refresh_request(changed)), name="names.json")
        a, b = ({node["role"]: node["node_key"] for node in plan["nodes"]} for plan in (first, second))
        self.assertEqual(a["U"], b["U"]); self.assertEqual(a["D"], b["D"]); self.assertNotEqual(a["N"], b["N"])
        scoped = deepcopy(self.spec); template = scoped["grants"].pop()
        for item in scoped["inputs"]:
            grant = dict(deepcopy(template), id=item["envelope"]["product"] + "-grant", products=[item["envelope"]["product"]], roles=[item["role"]])
            scoped["grants"].append(grant); item["grant_id"] = grant["id"]
        before = self.plan(self.resolve(scoped), name="scoped-before.json")
        next(grant for grant in scoped["grants"] if grant["id"] == "os_open_names-grant")["revision"] = "2"
        after = self.plan(self.resolve(scoped), name="scoped-after.json")
        a, b = ({node["role"]: node["node_key"] for node in plan["nodes"]} for plan in (before, after))
        self.assertEqual(a["U"], b["U"]); self.assertNotEqual(a["N"], b["N"])

    @staticmethod
    def catalogue(plan):
        return {node["node_key"]: {"state": "committed", "envelope": deepcopy(node["envelope"]),
                "semantic_sha256": "1" * 64, "lineage_sha256": "2" * 64, "physical_sha256": "3" * 64,
                "storage_uri": "fixture://cache/" + node["node_key"], "durability": "file", "physical_state": "unchecked"}
                for node in plan["nodes"] if node["stage"] != "P"}

    def test_catalogue_matches_are_pending_and_bad_ancestors_invalidate_descendants(self):
        lock = self.resolve(); first = self.plan(lock)
        records = self.catalogue(first)
        second = self.plan(lock, records, name="cached.json")
        self.assertTrue(all(node["decision"] == "reuse_pending_checks" for node in second["nodes"] if node["stage"] != "P"))
        self.assertTrue(all("physical_content" in node["physical_checks"] for node in second["nodes"] if node["stage"] != "P"))
        key = next(node["node_key"] for node in first["nodes"] if node["role"] == "I:nsul.part01")
        records[key]["durability"] = "unlogged"
        third = self.plan(lock, records, name="lost-ancestor.json")
        nodes = {node["role"]: node for node in third["nodes"]}
        self.assertIn("non_durable_object", nodes["I:nsul.part01"]["reason_codes"])
        self.assertIn("ancestor_requires_rebuild", nodes["U"]["reason_codes"])
        self.assertEqual(nodes["N"]["decision"], "reuse_pending_checks")

    def test_catalogue_corruption_refuses_reuse(self):
        lock = self.resolve(); first = self.plan(lock); records = self.catalogue(first)
        key = next(iter(records)); records[key]["physical_state"] = "corrupt"
        with self.assertRaises(V4Error) as caught:
            self.plan(lock, records, name="bad-cache.json")
        self.assertEqual((caught.exception.code, caught.exception.exit_code), ("cache_integrity_mismatch", 4))

    def test_immutable_writer_refuses_incoherent_retained_preimages(self):
        lock = self.resolve()
        changed = deepcopy(lock)
        changed["config"]["R"]["revision"] = "silently-edited"
        with self.assertRaises(V4Error):
            write_lock(changed, self.root / "should-not-exist.json")
        self.assertFalse((self.root / "should-not-exist.json").exists())
        self.assertEqual(list(self.root.glob(".v4-lock-*")), [])

    def test_credentialed_references_and_unknown_crs_are_rejected(self):
        for reference in ("https://user:password@example.invalid/terms", "https://example.invalid/terms?token=NEVER_LOG", "https://example.invalid/terms#secret"):
            changed = deepcopy(self.spec); changed["grants"][0]["terms_uri"] = reference
            with self.subTest(reference=reference), self.assertRaises(V4Error) as caught:
                self.resolve(changed)
            self.assertEqual(caught.exception.code, "schema_mismatch")
            self.assertNotIn("NEVER_LOG", str(caught.exception))
        changed = deepcopy(self.spec); changed["inputs"][0]["envelope"]["crs"] = "EPSG:999999"
        with self.assertRaises(V4Error) as caught:
            self.resolve(changed)
        self.assertEqual(caught.exception.code, "crs_mismatch")


class LeaseContractTests(unittest.TestCase):
    def test_attempts_are_audit_identities_and_stale_fences_fail(self):
        first = new_attempt("1" * 64); second = new_attempt("1" * 64)
        self.assertNotEqual(first["run_id"], second["run_id"])
        lease = dict(first, schema="v4.lease/1", owner="worker-a", fence=2,
                     issued_at="2026-12-18T00:00:00Z", expires_at="2026-12-18T01:00:00Z")
        self.assertEqual(validate_lease(lease), lease)
        active = datetime(2026, 12, 18, 0, 30, tzinfo=timezone.utc)
        validate_fence(lease, deepcopy(lease), now=active)
        for mutation in ({"owner": "other"}, {"fence": 1}, {"try_number": 2}, {"run_id": second["run_id"]}):
            with self.subTest(mutation=mutation), self.assertRaises(V4Error) as caught:
                validate_fence(lease, dict(lease, **mutation), now=active)
            self.assertEqual((caught.exception.code, caught.exception.exit_code), ("lease_conflict", 6))
        with self.assertRaises(V4Error) as caught:
            validate_fence(lease, lease, now=datetime(2026, 12, 18, 1, tzinfo=timezone.utc))
        self.assertEqual(caught.exception.exit_code, 6)

class OperationLocalRightsTests(unittest.TestCase):
    def test_role_membership_and_grant_hashing_grow_linearly(self):
        from pipeline.v4 import policy, planner
        from unittest.mock import patch
        for size in (100, 1000):
            with self.subTest(size=size), tempfile.TemporaryDirectory() as directory:
                value = make_request(Path(directory))
                original = value['inputs']
                value['inputs'] = []
                for index in range(size):
                    item = deepcopy(original[index % len(original)])
                    item['role'] = f'role{index:04d}'
                    item['input_id'] = c.canonical_digest(item['role'])
                    value['inputs'].append(item)
                grant = value['grants'][0]
                grant['roles'] = [item['role'] for item in value['inputs']]
                value['lock_digest'] = 'a' * 64
                counts = {'sets': 0, 'lookups': 0}
                class Membership(set):
                    def __init__(self, entries):
                        super().__init__(entries)
                        if entries is grant['roles']:
                            counts['sets'] += 1
                    def __contains__(self, role):
                        counts['lookups'] += 1
                        return super().__contains__(role)
                with patch.object(policy, 'set', Membership, create=True):
                    policy.evaluate_inputs(grant, value['inputs'], profile='fixture', environment='lab', scope=value['scope'])
                self.assertEqual(counts['sets'], 1)
                self.assertEqual(counts['lookups'], size)
                comparisons = []
                class Role(str):
                    __hash__ = str.__hash__
                    def __eq__(self, other):
                        comparisons.append(1)
                        return str.__eq__(self, other)
                validate = policy.validate_grant
                ordered_roles = grant['roles']
                def validated_roles(declaration):
                    validate(declaration)
                    declaration['roles'] = [Role(role) for role in ordered_roles]
                try:
                    with patch.object(policy, 'validate_grant', validated_roles):
                        policy.evaluate_inputs(grant, value['inputs'], profile='fixture', environment='lab', scope=value['scope'])
                finally:
                    grant['roles'] = ordered_roles
                self.assertEqual(len(comparisons), size)
                expected = planner.build_plan(value, environment='lab')
                hashed = []
                digest = c.canonical_digest
                def tracked(obj):
                    if obj is grant:
                        hashed.append(len(c.canonical_bytes(obj)))
                    return digest(obj)
                with patch.object(c, 'canonical_digest', tracked):
                    actual = planner.build_plan(value, environment='lab')
                self.assertEqual(actual, expected)
                self.assertEqual(hashed, [len(c.canonical_bytes(grant))])
                # The policy closure separately hashes the entire policy/grants object.
                grant['revision'] = '2'
                self.assertNotEqual(planner.build_plan(value, environment='lab'), actual)
