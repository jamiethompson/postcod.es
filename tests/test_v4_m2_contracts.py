"""Executable fixture boundaries, independent of PostgreSQL table construction."""
from pathlib import Path
import tempfile
import unittest

from pipeline.v4 import capabilities, manifest
from pipeline.v4.errors import V4Error


class FixtureContractTests(unittest.TestCase):
    def test_executable_lock_binds_actual_family_code_and_engine(self):
        from copy import deepcopy
        from pipeline.v4 import canonical, service, planner
        from pipeline.v4.fixtures.golden import generate_fixture
        from pipeline.v4.fixtures.request import make_request
        fingerprint = {"postgres_version_num": 180001, "postgis_full_version": "unit-test-only", "server_encoding": "UTF8",
                       "lc_collate": "C", "lc_ctype": "C"}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate_fixture(root)
            request = make_request(root, engine_fingerprint=fingerprint)
            path = root / "request.json"
            path.write_bytes(canonical.canonical_bytes(request))
            lock = service.resolve_lock(path, environment="lab", root=root)
            manifest.validate_execution(lock, environment="lab", engine_fingerprint=fingerprint)
            plan = planner.build_plan(lock, environment="lab")
            self.assertTrue(plan["execution_supported"])
            self.assertEqual(len(plan["nodes"]), 17)
            nodes = {node["role"]: node for node in plan["nodes"]}
            self.assertEqual({edge["role"] for edge in nodes["S"]["envelope"]["dependencies"]}, {"D", "E", "N"})
            self.assertEqual({edge["role"] for edge in nodes["L"]["envelope"]["dependencies"]}, set("DUNOESR"))
            for changed, actual in ((lock, {**fingerprint, "postgres_version_num": 180002}),
                                    (deepcopy(lock), fingerprint)):
                if changed is not lock:
                    changed["transforms"]["U"]["code"][0]["sha256"] = "0" * 64
                with self.assertRaises(V4Error) as raised:
                    manifest.validate_execution(changed, environment="lab", engine_fingerprint=actual)
                self.assertEqual(raised.exception.code, "semantic_dependency_mismatch")
            mixed = deepcopy(lock)
            mixed["transforms"]["U"] = manifest.default_transforms(lock["config"])["U"]
            with self.assertRaises(V4Error):
                manifest.validate_transforms(mixed["transforms"], mixed["config"])
            for mutation, code in (("old_epoch", "temporal_alignment_unsupported"), ("old_bounds", "temporal_alignment_unsupported"), ("mapping", "unsupported_adapter"),
                                   ("selection", "unsupported_adapter")):
                changed = deepcopy(lock)
                item = next(item for item in changed["inputs"] if item["envelope"]["product"] == "nsul")
                if mutation == "old_epoch":
                    item["envelope"]["coverage"]["source_epoch"] = "2019-11-01"
                elif mutation == "old_bounds":
                    item["envelope"]["coverage"].update(start="2019-01-01", end="2019-11-01")
                elif mutation == "mapping":
                    item["mapping"]["columns"][0]["target"] = "ignored_alias"
                else:
                    item["selection"]["partitions"] = ["ignored_filter"]
                with self.subTest(mutation=mutation), self.assertRaises(V4Error) as raised:
                    manifest.validate_execution(changed, environment="lab", engine_fingerprint=fingerprint)
                self.assertEqual(raised.exception.code, code)

    def test_packaged_rules_are_the_reviewed_c0_bytes(self):
        from importlib.resources import files
        source = Path(__file__).resolve().parents[1] / "docs/spec/pipeline_v4/contracts"
        for name in capabilities.RULE_FILES:
            with self.subTest(name=name):
                self.assertEqual(files("pipeline.v4").joinpath("contracts/" + name).read_bytes(), (source / name).read_bytes())

    def test_complete_synthetic_coverage_cannot_claim_national_absence(self):
        lock = {"profile": "fixture", "scope": {"kind": "fixture", "complete": True}, "policy": {}, "as_of": "2026-11-30"}
        descriptor = capabilities.fixture_capabilities(lock, coverage_evidence_digest="a" * 64)
        self.assertFalse(descriptor["production_scope_eligible"])
        self.assertTrue(all(not row["absence_claims"] for row in descriptor["domains"]))
        domains = {row["domain"]: row for row in descriptor["domains"]}
        self.assertEqual(domains["BT"]["directory"], "denied")
        self.assertEqual(domains["STANDARD"]["evidence_completeness"], "complete")
        lock["scope"]["complete"] = False
        partial = capabilities.fixture_capabilities(lock, coverage_evidence_digest="b" * 64)
        self.assertIsNone(partial["scope"]["closure_digest"])
        self.assertEqual(next(row for row in partial["domains"] if row["domain"] == "STANDARD")["evidence_completeness"], "incomplete")

    def test_planning_intent_cannot_be_executed(self):
        value = {"transforms": manifest.default_transforms(manifest.default_config())}
        with self.assertRaises(V4Error) as raised:
            manifest.validate_execution(value, environment="lab", engine_fingerprint={})
        self.assertEqual(raised.exception.code, "execution_unsupported")

    def test_engine_encoding_is_checked_before_executable_identity(self):
        fingerprint = {"postgres_version_num": 180001, "postgis_full_version": "unit-test", "server_encoding": "LATIN1",
                       "lc_collate": "C", "lc_ctype": "C"}
        with self.assertRaises(V4Error) as raised:
            manifest.engine_dependency(fingerprint)
        self.assertEqual(raised.exception.code, "semantic_dependency_mismatch")
