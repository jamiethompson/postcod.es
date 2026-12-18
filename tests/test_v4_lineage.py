"""Independent provenance identity and flattening controls."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline/src"))
from pipeline.v4.errors import V4Error
from pipeline.v4.lineage import evidence_id, lineage_record_id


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
