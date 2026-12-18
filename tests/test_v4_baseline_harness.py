"""Offline safety and regression-receipt checks for the opt-in V3 baseline lab."""
import json
import os
import subprocess
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "scripts/v4_baseline"
sys.path.insert(0, str(HARNESS))
import run as baseline
import cli_probe
import export_evidence


class BaselineHarnessTests(unittest.TestCase):
    def test_inherited_database_and_python_routes_are_removed(self):
        hostile = {"PGHOSTADDR": "remote", "PGHOST": "remote", "PGSERVICE": "shared", "PGPASSWORD": "secret",
                   "PGOPTIONS": "-c search_path=shared", "PGPASSFILE": "credentials", "PGDATABASE": "live",
                   "PGUSER": "administrator", "PIPELINE_DSN": "remote", "PIPELINE_OTHER": "x",
                   "PYTHONPATH": "foreign", "PATH": "/bin"}
        with patch.dict(os.environ, hostile, clear=True):
            env = baseline.lab_environment(Path("/lab"), Path("/lab/src"))
        self.assertEqual(env["PGHOST"], "/lab")
        self.assertEqual(env["PGUSER"], "baseline_owner")
        self.assertEqual(env["PGDATABASE"], "postgres")
        self.assertEqual(env["PYTHONPATH"], "/lab/src/pipeline/src")
        for key in ("PGHOSTADDR", "PGSERVICE", "PGPASSWORD", "PGOPTIONS", "PGPASSFILE", "PIPELINE_DSN", "PIPELINE_OTHER"):
            self.assertNotIn(key, env)
        with patch.dict(os.environ, hostile, clear=True):
            with baseline.owned_pg_defaults(env):
                self.assertNotIn("PGHOSTADDR", os.environ)
                self.assertNotIn("PGSERVICE", os.environ)
                self.assertEqual(os.environ["PGHOST"], "/lab")
            self.assertEqual(os.environ["PGHOSTADDR"], "remote")

    def test_diagnostic_repairs_are_counted_and_incremental(self):
        original = subprocess.check_output(["git", "show", f"{baseline.REFERENCE}:{baseline.WORKFLOW}"], cwd=ROOT, text=True)
        self.assertEqual(baseline.repair_text(original, 0), original)
        geometry = baseline.repair_text(original, 1)
        self.assertEqual(geometry.count("WHEN %s::text IS NULL"), 2)
        self.assertIn("COUNT(*)::bigint FILTER", geometry)
        filters = baseline.repair_text(original, 2)
        self.assertNotIn("COUNT(*)::bigint FILTER", filters)
        self.assertIn("'tie_break_basis', %s,", filters)
        self.assertIn("'tie_break_basis', %s::text,", baseline.repair_text(original, 3))
        with self.assertRaises(ValueError):
            baseline.repair_text(original.replace("WHEN %s IS NULL", "WHEN NULL IS NULL", 1), 1)

    def test_renamed_migration_copy_preserves_sql_bytes_and_originals(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "original"
            source.mkdir()
            names = ("0019_v3_open_names_feature_expansion_spatial_fallback.sql", "0019_v3_usrn_street_type_metadata.sql")
            for name in names:
                (source / name).write_bytes(b"BEGIN;\r\nSELECT 1;\r\nCOMMIT;\n")
            receipt = baseline.copy_migrations(source, root / "copy", rename=True)
            self.assertEqual([r["temporary"][:4] for r in receipt], ["0019", "0020"])
            self.assertEqual(sorted(p.name for p in source.iterdir()), list(names))
            for row in receipt:
                self.assertEqual((source / row["original"]).read_bytes(), (root / "copy" / row["temporary"]).read_bytes())

    def test_semantic_comparison_ignores_row_order_but_preserves_answer_details(self):
        rows = [{"name": "Downing Street", "usrn": None, "streets": ["A", "B"]}, {"name": "OTHER", "usrn": 1}]
        self.assertEqual(baseline.canonical_rows(rows), baseline.canonical_rows(list(reversed(rows))))
        for changed in ([dict(rows[0], name="DOWNING STREET"), rows[1]],
                        [dict(rows[0], usrn=""), rows[1]],
                        [dict(rows[0], streets=["B", "A"]), rows[1]]):
            self.assertNotEqual(baseline.canonical_rows(rows), baseline.canonical_rows(changed))

    def test_probe_preserves_success_and_exception_and_records_monotonic_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "samples.jsonl"
            result = {"rows": 2}
            wrapped = cli_probe.timed(lambda: result, "pass", log)
            self.assertIs(wrapped(), result)
            def fail():
                raise ValueError("fixture failure")
            with self.assertRaisesRegex(ValueError, "fixture failure"):
                cli_probe.timed(fail, "reader", log)()
            rows = [json.loads(line) for line in log.read_text().splitlines()]
            self.assertEqual([r["status"] for r in rows], ["ok", "failed"])
            self.assertEqual(rows[0]["counts"], result)
            self.assertTrue(all(r["wall_ns"] >= 0 and r["cpu_ns"] >= 0 for r in rows))

    def test_committed_real_database_collision_receipt_is_not_a_success(self):
        cases = json.loads((ROOT / "docs/spec/pipeline_v4/m0/evidence/migration-cases.json").read_text())
        baseline.validate_migration_cases(cases)
        cases["fresh_failure"]["exit"] = 0
        with self.assertRaises(AssertionError):
            baseline.validate_migration_cases(cases)

    def test_evidence_export_refuses_unredacted_paths(self):
        self.assertEqual(export_evidence.sanitize("/fixture/lab/src", {"/fixture/lab": "<LAB>"}), "<LAB>/src")
        with self.assertRaisesRegex(ValueError, "Unredacted"):
            export_evidence.sanitize("/Users/someone/private.csv", {})

    def test_json_export_roundtrips_quoted_postgis_and_nested_values(self):
        version = 'POSTGIS="3.6.2" PROJ="9.7.1 USER_WRITABLE_DIRECTORY=/Users/fixture/App Support/proj DATABASE_PATH=/opt/proj/share/proj.db" (compiled against PROJ 9.7.1)'
        original = {"versions": [version], "/Users/fixture/key": {"path": "/Users/fixture/file", "quote": 'a "quoted" value',
                    "null": None, "bool": True, "number": 0.76, "count": 19}}
        replacements = {"/Users/fixture": "<USER>"}
        expected = {"versions": ['POSTGIS="3.6.2" PROJ="9.7.1 USER_WRITABLE_DIRECTORY=<PROJ_USER_DATA> DATABASE_PATH=<PROJ_DATABASE>" (compiled against PROJ 9.7.1)'],
                    "<USER>/key": dict(original["/Users/fixture/key"], path="<USER>/file")}
        exported = export_evidence.serialize_evidence("receipt.json", json.dumps(original), replacements)
        self.assertEqual(json.loads(exported), expected)
        lines = export_evidence.serialize_evidence("receipt.jsonl", json.dumps(original) + "\n" + json.dumps([original, None]) + "\n", replacements)
        self.assertEqual([json.loads(line) for line in lines.splitlines()], [expected, [expected, None]])
        with self.assertRaises(json.JSONDecodeError):
            export_evidence.serialize_evidence("broken.json", '{"unterminated":', replacements)
        with self.assertRaisesRegex(ValueError, "merge distinct"):
            export_evidence.sanitize_value({"a": 1, "b": 2}, {"a": "same", "b": "same"})

    def test_all_committed_machine_evidence_parses(self):
        evidence = ROOT / "docs/spec/pipeline_v4/m0/evidence"
        for path in sorted(evidence.glob("*.json")):
            with self.subTest(path=path.name):
                json.loads(path.read_text())
        for path in sorted(evidence.glob("*.jsonl")):
            for line_number, line in enumerate(path.read_text().splitlines(), 1):
                with self.subTest(path=path.name, line=line_number):
                    json.loads(line)

    def test_smoke_inventory_hashes_actual_fixture_bytes(self):
        files = baseline.smoke_inventory(ROOT)
        self.assertEqual(len(files), 7)
        self.assertEqual(sum(row["rows"] for row in files), 9)
        self.assertTrue(all(len(row["sha256"]) == 64 and row["bytes"] > 0 for row in files))


if __name__ == "__main__":
    unittest.main()
