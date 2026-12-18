"""Executable fixture boundaries, independent of PostgreSQL table construction."""
from pathlib import Path
import unittest

from pipeline.v4 import capabilities, manifest
from pipeline.v4.errors import V4Error


class FixtureContractTests(unittest.TestCase):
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
