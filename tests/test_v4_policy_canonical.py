"""Runtime producer is independent of the documentation's encoding oracle."""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
from pipeline.v4.canonical import canonical_bytes, canonical_digest, loads, require_unicode
from pipeline.v4.errors import V4Error


class CanonicalRuntimeTests(unittest.TestCase):
    def test_pinned_vectors_have_identical_runtime_bytes(self):
        vectors = json.loads((ROOT / "docs/spec/pipeline_v4/contracts/golden-v1.json").read_text())
        for item in vectors["envelopes"] + vectors["json"]:
            with self.subTest(vector=item["id"]):
                self.assertEqual(canonical_bytes(item["value"]).decode(), item["canonical_utf8"])
                self.assertEqual(canonical_digest(item["value"]), item["sha256"])

    def test_runtime_rejects_normalized_duplicates_and_numeric_tokens(self):
        for raw in ('{"é":1,"e\\u0301":2}', '{"a":1,"a":1}', '0.0', '1e1', 'NaN', 'Infinity', '01', '"\\ud800"'):
            with self.subTest(raw=raw), self.assertRaises(V4Error):
                loads(raw)

    def test_sealed_bytes_must_be_canonical(self):
        value = {"é": [None, 1, True]}
        self.assertEqual(loads(canonical_bytes(value), sealed=True), value)
        self.assertEqual(loads('-0'), 0)
        with self.assertRaises(V4Error):
            loads('-0', sealed=True)
        with self.assertRaises(V4Error) as caught:
            loads(' {"a":1}', sealed=True)
        self.assertEqual(caught.exception.code, "noncanonical_json")

    def test_wrong_unicode_fails_only_when_v4_is_used(self):
        with patch("pipeline.v4.canonical.unicodedata.unidata_version", "16.0.0"):
            with self.assertRaises(V4Error) as caught:
                require_unicode()
        self.assertEqual(caught.exception.code, "unicode_runtime_unsupported")
