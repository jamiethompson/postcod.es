"""Frozen relation contracts and stage-dependency boundaries."""

import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
from pipeline.v4 import relations
from pipeline.v4.errors import V4Error


class RelationContracts(unittest.TestCase):
    def test_descriptors_are_closed_and_keys_exist(self):
        bundle = relations.relation_bundle()
        for name, descriptor in bundle["relations"].items():
            self.assertEqual(set(descriptor), {"schema", "name", "fields", "order_by"})
            self.assertEqual(descriptor["name"], name)
            self.assertEqual(descriptor["schema"], "v4.relation-schema/1")
            names = [field["name"] for field in descriptor["fields"]]
            self.assertEqual(len(names), len(set(names)))
            self.assertTrue(descriptor["order_by"])
            for key in descriptor["order_by"]:
                self.assertIn(key["field"], names)
            # Independent encoder for the ASCII-only descriptor vocabulary.
            expected = hashlib.sha256(json.dumps(descriptor, sort_keys=True,
                separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
            self.assertEqual(relations.schema_digest(name), expected)

    def test_public_set_and_labels_do_not_enter_semantic_outputs(self):
        bundle = relations.relation_bundle()
        self.assertEqual(set(bundle["release_outputs"]),
                         {"capabilities", "directory", "lineage", "notices", "street"})
        self.assertEqual(set(bundle["public_views"]), {"postcode_lookup",
            "postcode_street_lookup", "release_capability", "release_status", "notices"})
        for name in bundle["release_outputs"]:
            fields = {f["name"] for f in bundle["relations"][name]["fields"]}
            self.assertFalse(fields & {"release_id", "dataset_version", "produced_build_run_id"})
        self.assertIn("independent_site_count",
                      {f["name"] for f in relations.relation_schema("street")["fields"]})
        self.assertNotIn("street_state",
                         {f["name"] for f in relations.relation_schema("directory_base")["fields"]})

    def test_ranking_schema_change_preserves_upstream_schema_keys(self):
        before = {stage: relations.stage_schema_digest(stage) for stage in "PIDUNOESRL"}
        bundle = copy.deepcopy(relations.relation_bundle())
        bundle["enums"]["confidence"].append("future-reviewed-confidence")
        with patch.object(relations, "relation_bundle", return_value=bundle):
            for stage in "PIDUNOES":
                self.assertEqual(before[stage], relations.stage_schema_digest(stage))
            self.assertNotEqual(before["R"], relations.stage_schema_digest("R"))
            self.assertNotEqual(before["L"], relations.stage_schema_digest("L"))

    def test_foreign_and_enum_bindings_resolve(self):
        bundle = relations.relation_bundle()
        for edge in bundle["constraints"]["foreign_keys"]:
            for role, fields in (("relation", "fields"), ("target", "target_fields")):
                available = {f["name"] for f in bundle["relations"][edge[role]]["fields"]}
                self.assertTrue(set(edge[fields]) <= available)
        for name, mapping in bundle["enum_bindings"].items():
            available = {f["name"] for f in bundle["relations"][name]["fields"]}
            for field, enum in mapping.items():
                self.assertIn(field, available)
                self.assertIn(enum, bundle["enums"])

    def test_empty_choice_decisions_and_factual_pairs_are_retained(self):
        bundle = relations.relation_bundle()
        self.assertIn("postcode_evidence", bundle["stage_outputs"]["E"])
        self.assertIn("postcode_decision", bundle["stage_outputs"]["R"])
        self.assertEqual(bundle["constraints"]["exact_key_sets"],
            {"postcode_evidence": "directory_base", "postcode_decision": "directory_base"})
        self.assertEqual(bundle["constraints"]["paired_nulls"]["directory_base"],
                         bundle["constraints"]["paired_nulls"]["directory"])
        self.assertEqual(bundle["array_enum_bindings"]["postcode_evidence"]["reason_codes"], "internal_reason")
        self.assertEqual(bundle["array_enum_bindings"]["postcode_decision"]["reason_codes"], "public_reason")

    def test_caller_mutation_cannot_change_installed_contract(self):
        original = relations.schema_digest("street")
        descriptor = relations.relation_schema("street")
        descriptor["fields"].clear()
        self.assertEqual(original, relations.schema_digest("street"))

    def test_missing_installed_resource_is_a_safe_contract_error(self):
        with patch.object(relations, "files", side_effect=FileNotFoundError("PRIVATE-CANARY")):
            with self.assertRaises(V4Error) as caught:
                relations.relation_bundle()
        self.assertEqual(caught.exception.code, "package_resource_missing")
        self.assertNotIn("PRIVATE-CANARY", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
