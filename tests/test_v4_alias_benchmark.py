"""Small offline checks for the isolated experiment, not pipeline DB assertions."""
from pathlib import Path
import importlib.util
import unittest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/v4_baseline/alias_benchmark.py"
SPEC = importlib.util.spec_from_file_location("v4_alias_benchmark", SCRIPT)
benchmark = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark)


class AliasBenchmarkTests(unittest.TestCase):
    def test_cache_is_scoped_to_one_mapping_and_falls_back_for_another(self):
        first, second = {"name": "NAME1"}, {"name": "NAME2"}
        calls = []
        def original(mapping, key):
            calls.append((dict(mapping), key))
            return (mapping[key], key)
        cached = benchmark.alias_cache(original, first)
        self.assertEqual(cached(first, "name"), ("NAME1", "name"))
        self.assertEqual(cached(first, "name"), ("NAME1", "name"))
        self.assertEqual(cached(second, "name"), ("NAME2", "name"))
        self.assertEqual(len(calls), 2)

    def test_open_names_corpus_keeps_mixed_aliases_and_all_families(self):
        rows = benchmark.synthetic_rows("os_open_names", 100)
        counts = {family: sum(r["LOCAL_TYPE"] == family for r in rows)
                  for family in ("Postcode", "Named Road", "Village")}
        self.assertEqual(counts, {"Postcode": 60, "Named Road": 30, "Village": 10})
        self.assertEqual(sum("name1" in row for row in rows), 10)

    def test_onspd_corpus_has_terminated_and_active_rows(self):
        rows = benchmark.synthetic_rows("onspd", 30)
        self.assertEqual(sum(bool(r["doterm"]) for r in rows), 10)
        self.assertTrue(all(r["ctry25cd"] == "E92000001" for r in rows))

    def test_corpus_refuses_a_silent_change_to_family_proportions(self):
        for count in (0, 9, 11):
            with self.assertRaises(ValueError):
                benchmark.synthetic_rows("os_open_names", count)

    @unittest.skipUnless(importlib.util.find_spec("psycopg"), "pipeline runtime dependency required")
    def test_real_functions_keep_typed_outputs_and_restore_patched_helpers(self):
        repo = SCRIPT.parents[2]
        workflow = benchmark.load_workflow(repo)
        original = workflow._field_name_candidates
        report = benchmark.benchmark(repo, 20, 2)
        self.assertIs(workflow._field_name_candidates, original)
        self.assertTrue(all(r["all_full_tuples_equal"] for r in report["results"]))
        self.assertTrue(all(r["output_rows"] == 20 for r in report["results"]))
        self.assertTrue(all(r["orders"] == [["v3", "alias_cache"], ["alias_cache", "v3"]]
                            for r in report["results"]))
