"""Independent provenance identity and flattening controls."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline/src"))
from pipeline.v4.errors import V4Error
from pipeline.v4.lineage import evidence_id, lineage_record_id
from pipeline.v4 import lineage, relations


def source():
    return {"schema": "v4.evidence/1", "input_id": "a" * 64,
            "source_record": "row:1", "method": "fixture-csv/1",
            "grant_digests": ["b" * 64], "parents": [], "facts": {"uprn": 7}}


def edge():
    return {"kind": "parent", "subject_kind": "evidence", "subject_id": "c" * 64,
            "parent_ids": ["d" * 64], "parent_role": "property", "purpose": None,
            "input_id": None, "source_record": None, "method": None,
            "grant_digests": [], "decision": None, "reason_codes": [], "facts": {}}


class LineageIdentityTests(unittest.TestCase):
    def test_pinned_contract_is_prepared_once_without_changing_row_hashes(self):
        lineage._lineage_contract.cache_clear()
        self.addCleanup(lineage._lineage_contract.cache_clear)
        with patch.object(Path, "read_bytes", autospec=True, side_effect=Path.read_bytes) as reads, \
                patch.object(relations, "loads", wraps=relations.loads) as decodes:
            for index in range(1000):
                row = {**edge(), "subject_id": f"{index:064x}"}
                expected = hashlib.sha256(json.dumps({"schema": "v4.lineage-record/1", **row},
                    sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                self.assertEqual(lineage_record_id(row), expected)
                if index == 0:
                    self.assertEqual((reads.call_count, decodes.call_count), (1, 1))
            self.assertEqual((reads.call_count, decodes.call_count), (1, 1))
            for change in ({"kind": "invented_kind"}, {"kind": []}, {"subject_kind": {}},
                           {"reason_codes": [[]]}, {"reason_codes": ["invented_reason"]}):
                with self.subTest(change=change), self.assertRaises(V4Error):
                    lineage_record_id({**row, **change})
            self.assertEqual((reads.call_count, decodes.call_count), (1, 1))
        names, enums = lineage._lineage_contract()
        self.assertIsInstance(names, tuple)
        self.assertIsInstance(enums["lineage_kind"], frozenset)
        with self.assertRaises(TypeError):
            enums["lineage_kind"] = frozenset()
        fresh = relations.relation_bundle()
        fresh["enums"]["lineage_kind"].clear()
        self.assertEqual(lineage_record_id(row), expected)
        self.assertIn("parent", relations.relation_bundle()["enums"]["lineage_kind"])

    def test_source_claim_uses_closed_independent_hash(self):
        claim = source()
        expected = hashlib.sha256(json.dumps(claim, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        self.assertEqual(evidence_id(claim), expected)
        for change in ({"source_record": None}, {"grant_digests": []}, {"extra": True},
                       {"input_id": None, "source_record": None}):
            with self.subTest(change=change), self.assertRaises(V4Error):
                evidence_id({**claim, **change})

    def test_parent_roles_and_grant_revisions_change_identity(self):
        claim = {**source(), "input_id": None, "source_record": None,
                 "parents": [{"role": "property", "parent_evidence_id": "c" * 64}]}
        original = evidence_id(claim)
        changed = copy.deepcopy(claim)
        changed["parents"][0]["role"] = "name"
        self.assertNotEqual(original, evidence_id(changed))
        changed = copy.deepcopy(claim)
        changed["grant_digests"] = ["d" * 64]
        self.assertNotEqual(original, evidence_id(changed))

    def test_flattening_retains_role_purpose_and_kind(self):
        parent = edge()
        original = lineage_record_id(parent)
        self.assertNotEqual(original, lineage_record_id({**parent, "parent_role": "name"}))
        influence = {**parent, "kind": "influence", "subject_kind": "candidate",
                     "parent_role": None, "purpose": "ranking", "decision": "included"}
        self.assertNotEqual(original, lineage_record_id(influence))
        self.assertNotEqual(lineage_record_id(influence),
                            lineage_record_id({**influence, "purpose": "evaluation"}))
        expected = hashlib.sha256(json.dumps({"schema": "v4.lineage-record/1", **influence},
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        self.assertEqual(lineage_record_id(influence), expected)

    def test_wrong_kind_fields_and_unknown_reasons_fail(self):
        for change in ({"purpose": "ranking"}, {"parent_role": None},
                       {"reason_codes": ["invented_reason"]}, {"record_id": "a" * 64}):
            with self.subTest(change=change), self.assertRaises(V4Error):
                lineage_record_id({**edge(), **change})


if __name__ == "__main__":
    unittest.main()
