"""C0 resolver oracles are in-memory policy fixtures, never candidate grants."""
from copy import deepcopy
import json
from pathlib import Path
import unittest
from unittest.mock import Mock

from pipeline.v4 import canonical as c
from pipeline.v4.capabilities import fixture_capabilities
from pipeline.v4.resolver import normalize_postcode, postcode_domain, resolve_postcode


def oracle_metadata(case):
    lock = {"profile": "fixture", "scope": {"kind": "fixture", "complete": True}, "policy": {}, "as_of": "2026-11-30"}
    capabilities = fixture_capabilities(lock, coverage_evidence_digest="a" * 64)
    # This is expressly an abstract national absence oracle, not a releasable
    # synthetic candidate. Real fixture descriptors always forbid absence.
    capabilities["profile"] = "gb_open"
    capabilities["scope"]["kind"] = "national"
    compact = normalize_postcode(case["input"])
    selected = postcode_domain(compact) if compact else "STANDARD"
    for domain in capabilities["domains"]:
        if domain["domain"] == selected and selected != "BT":
            domain["directory"] = case["directory"]
            domain["directory_completeness"] = case["completeness"]
            domain["absence_claims"] = case["absence_claims"] and case["directory"] == "supported" and case["completeness"] == "complete"
            if domain["directory"] != "supported":
                domain.update(directory_completeness="unavailable", evidence_completeness="unavailable", absence_claims=False)
            elif selected == "STANDARD":
                domain["evidence_completeness"] = case["completeness"]
    release_id = case["dataset_version"][3:] + "0" * 40
    state = {"schema": "v4.active-state/1", "environment": "lab", "generation": 1,
             "availability": "available" if case["available"] else "unavailable", "active_release_id": release_id,
             "dataset_version": case["dataset_version"], "capability_digest": c.canonical_digest(capabilities),
             "verification_receipt_id": "b" * 64, "effective_policy_digest": "c" * 64,
             "health": "healthy", "eligibility": "eligible", "reason_codes": [], "revocation_receipt_id": None}
    return {"state": state, "capabilities": capabilities, "policy_validated": True}


class ResolverTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases = json.loads((Path(__file__).resolve().parents[1] / "docs/spec/pipeline_v4/contracts/acceptance-v1.json").read_text())["resolver"]

    def test_all_c0_results_and_membership_read_counts(self):
        for case in self.cases:
            with self.subTest(case=case["id"]):
                reads = {"metadata": 0, "row": 0}
                metadata = oracle_metadata(case)
                def read_metadata():
                    reads["metadata"] += 1
                    return metadata
                def read_row(postcode_norm, release_id):
                    reads["row"] += 1
                    self.assertEqual(release_id, metadata["state"]["active_release_id"])
                    return case["row"]
                value = "".join(map(chr, case["input_codepoints"])) if "input_codepoints" in case else case["input"]
                result = resolve_postcode(value, read_metadata=read_metadata, read_row=read_row)
                self.assertEqual(result, case["expected"])
                self.assertEqual(reads["row"], case["expected_membership_queries"])
                if case["expected"]["result"] == "invalid_format" or case["id"].startswith("bt_"):
                    self.assertEqual(reads["metadata"], 0)

    def test_corrupt_metadata_fails_before_membership(self):
        case = next(case for case in self.cases if case["id"] == "complete_unknown")
        for field, value in (("dataset_version", "v4_" + "0" * 24), ("active_release_id", "d" * 64),
                             ("capability_digest", "d" * 64), ("health", "unknown"), ("eligibility", "ineligible"),
                             ("generation", True), ("verification_receipt_id", None)):
            with self.subTest(field=field):
                metadata = oracle_metadata(case)
                metadata["state"][field] = value
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata,
                                          read_row=lambda *_: self.fail("corrupt metadata must not query membership"))
                self.assertEqual(result["result"], "unavailable")
        metadata = oracle_metadata(case)
        metadata["policy_validated"] = False
        self.assertEqual(resolve_postcode(case["input"], read_metadata=lambda: metadata,
                         read_row=lambda *_: self.fail("denied policy must not query membership"))["result"], "unavailable")

    def test_complete_island_absence_requires_its_declared_territory(self):
        for case_id in ("island_gy", "island_im", "island_je"):
            with self.subTest(case=case_id):
                case = next(case for case in self.cases if case["id"] == case_id)
                metadata = oracle_metadata(dict(case, completeness="complete", absence_claims=True))
                code = normalize_postcode(case["input"])
                domain = next(row for row in metadata["capabilities"]["domains"] if row["domain"] == postcode_domain(code))
                read_row = Mock(return_value=None)
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
                self.assertEqual((result["result"], result["reason_codes"]), ("unknown", ["not_in_release"]))
                read_row.assert_called_once_with(code, metadata["state"]["active_release_id"])

                read_row.reset_mock()
                domain["territories"] = []
                metadata["state"]["capability_digest"] = c.canonical_digest(metadata["capabilities"])
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
                self.assertEqual((result["result"], result["reason_codes"]), ("unavailable", ["lookup_unavailable"]))
                read_row.assert_not_called()

                # Even without a negative answer, a complete island
                # directory cannot omit the one territory it represents.
                metadata["capabilities"]["scope"]["kind"] = "region"
                domain["absence_claims"] = False
                metadata["state"]["capability_digest"] = c.canonical_digest(metadata["capabilities"])
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
                self.assertEqual(result["result"], "unavailable")
                read_row.assert_not_called()

    def test_partial_standard_directory_can_be_complete_for_a_region(self):
        case = next(case for case in self.cases if case["id"] == "complete_unknown")
        metadata = oracle_metadata(case)
        capability = metadata["capabilities"]
        standard = next(row for row in capability["domains"] if row["domain"] == "STANDARD")
        standard["territories"] = ["ENG"]
        metadata["state"]["capability_digest"] = c.canonical_digest(capability)
        read_row = Mock(return_value=None)
        result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
        self.assertEqual((result["result"], result["reason_codes"]), ("unavailable", ["lookup_unavailable"]))
        read_row.assert_not_called()

        capability["scope"]["kind"] = "region"
        standard["absence_claims"] = False
        metadata["state"]["capability_digest"] = c.canonical_digest(capability)
        result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
        self.assertEqual((result["result"], result["reason_codes"]), ("incomplete", ["incomplete_coverage"]))
        read_row.assert_called_once()

    def test_incomplete_matching_withholds_stale_streets(self):
        case = next(case for case in self.cases if case["id"] == "found_incomplete_evidence")
        row = deepcopy(case["row"])
        row.update(street_state="suggested", decision="offer", reason_codes=[], streets=[
            {"rank": 1, "name": "St Peter's Road", "usrn": "103", "confidence": "medium", "support_share": "1.0000"}])
        result = resolve_postcode(case["input"], read_metadata=lambda: oracle_metadata(case), read_row=lambda *_: row)
        self.assertEqual(result, case["expected"])
        self.assertEqual(len(row["streets"]), 1)

    def test_real_fixture_absence_stays_incomplete(self):
        case = next(case for case in self.cases if case["id"] == "complete_unknown")
        metadata = oracle_metadata(case)
        lock = {"profile": "fixture", "scope": {"kind": "fixture", "complete": True}, "policy": {}, "as_of": "2026-11-30"}
        metadata["capabilities"] = fixture_capabilities(lock, coverage_evidence_digest="a" * 64)
        metadata["state"]["capability_digest"] = c.canonical_digest(metadata["capabilities"])
        result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=lambda *_: None)
        self.assertEqual((result["result"], result["reason_codes"]), ("incomplete", ["incomplete_coverage"]))

    def test_rounded_zero_share_remains_a_choice_but_suggested_requires_one(self):
        case = next(case for case in self.cases if case["id"] == "active_no_link")
        row = deepcopy(case["row"])
        row.update(street_state="ambiguous", decision="offer", reason_codes=["multiple_streets"], streets=[
            {"rank": 1, "name": "Main Street", "usrn": "101", "confidence": "medium", "support_share": "1.0000"},
            {"rank": 2, "name": "Side Street", "usrn": "102", "confidence": "medium", "support_share": "0.0000"}])
        resolve = lambda: resolve_postcode(case["input"], read_metadata=lambda: oracle_metadata(case), read_row=lambda *_: row)
        self.assertEqual(resolve()["result"], "available")
        row["street_state"] = "suggested"
        self.assertEqual(resolve()["result"], "unavailable")
        row["street_state"] = "ambiguous"
        row["streets"][0]["usrn"] = str(2**63)
        self.assertEqual(resolve()["result"], "unavailable")

    def test_contradictory_environment_and_status_only_capabilities_refuse_membership(self):
        case = next(case for case in self.cases if case["id"] == "active_no_link")
        for mutation in ("production_fixture", "production_ineligible", "profile_scope", "GY", "IM", "JE", "SPECIAL"):
            with self.subTest(mutation=mutation):
                metadata = oracle_metadata(case)
                capability = metadata["capabilities"]
                if mutation == "production_fixture":
                    capability["profile"] = "fixture"
                    capability["scope"]["kind"] = "fixture"
                    for domain in capability["domains"]:
                        domain["absence_claims"] = False
                    metadata["state"]["environment"] = "production"
                elif mutation == "production_ineligible":
                    metadata["state"]["environment"] = "production"
                elif mutation == "profile_scope":
                    capability["scope"]["kind"] = "fixture"
                else:
                    domain = next(domain for domain in capability["domains"] if domain["domain"] == mutation)
                    domain.update(street_mode="property", evidence_completeness="complete")
                metadata["state"]["capability_digest"] = c.canonical_digest(capability)
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata,
                    read_row=lambda *_: self.fail("contradictory metadata must not query membership"))
                self.assertEqual(result["result"], "unavailable")

    def test_repeated_lookup_uses_installed_constants_but_rechecks_policy(self):
        from unittest.mock import patch
        from pipeline.v4 import capabilities, resolver
        case = next(case for case in self.cases if case["id"] == "active_no_link")
        metadata = oracle_metadata(case)
        # Warm immutable package constants, then reject any package reads.
        resolver.consumer_enums()
        capabilities.contract_digest()
        capabilities.rule_digest("territories-v1.md")
        reads = []
        def read_metadata():
            reads.append("metadata")
            return metadata
        with patch("pipeline.v4.capabilities.files", side_effect=AssertionError("repeated rule read")), \
             patch("pipeline.v4.relations.files", side_effect=AssertionError("repeated schema read")):
            for _ in range(2):
                result = resolve_postcode(case["input"], read_metadata=read_metadata, read_row=lambda *_: case["row"])
                self.assertEqual(result["result"], "available")
            metadata["policy_validated"] = False
            result = resolve_postcode(case["input"], read_metadata=read_metadata,
                read_row=lambda *_: self.fail("revoked policy must not query membership"))
            self.assertEqual(result["result"], "unavailable")
        self.assertEqual(reads, ["metadata"] * 3)

    def test_production_eligibility_requires_complete_supported_coverage(self):
        case = next(case for case in self.cases if case["id"] == "active_no_link")
        for mutation in (None, "closure", "territories", "directory", "matching", "mode", "island"):
            with self.subTest(mutation=mutation):
                metadata = oracle_metadata(case)
                capability = metadata["capabilities"]
                capability["production_scope_eligible"] = True
                metadata["state"]["environment"] = "production"
                domains = {row["domain"]: row for row in capability["domains"]}
                if mutation == "closure": capability["scope"]["closure_digest"] = None
                if mutation == "territories": domains["STANDARD"]["territories"] = ["ENG"]
                if mutation == "directory": domains["STANDARD"].update(directory_completeness="incomplete", absence_claims=False)
                if mutation == "matching": domains["STANDARD"]["evidence_completeness"] = "incomplete"
                if mutation == "mode": domains["STANDARD"]["street_mode"] = "status_only"
                if mutation == "island": domains["GY"].update(directory_completeness="incomplete", absence_claims=False)
                metadata["state"]["capability_digest"] = c.canonical_digest(capability)
                def read_row(*_):
                    if mutation is not None: self.fail("ineligible coverage must not query membership")
                    return case["row"]
                result = resolve_postcode(case["input"], read_metadata=lambda: metadata, read_row=read_row)
                self.assertEqual(result["result"], "unavailable" if mutation else "available")
