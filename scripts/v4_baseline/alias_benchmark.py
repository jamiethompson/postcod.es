"""Reproduce the handover's Python-only alias experiment without database I/O.

The production functions and mappings stay unchanged. Only their input iterators,
batch sink, duplicate-count query, and optional alias helper are substituted in
this process. This is not an ingest, SQL, end-to-end, or national benchmark.
"""

from __future__ import annotations

import argparse
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import importlib
import json
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import time
from unittest.mock import patch

REFERENCE = "42a12f7adfa1141664b3cd34dc2ec313d816ae8e"


def load_workflow(repo: Path):
    sys.path.insert(0, str(repo / "pipeline/src"))
    module = importlib.import_module("pipeline.build.workflows")
    expected = (repo / "pipeline/src/pipeline/build/workflows.py").resolve()
    if Path(module.__file__).resolve() != expected:
        raise RuntimeError("A different checkout's pipeline module is already loaded")
    return module


def synthetic_rows(source: str, count: int) -> list[dict]:
    if count < 10 or count % 10:
        raise ValueError("rows must be a positive multiple of ten, at least ten")
    rows = []
    for i in range(count):
        if source == "onspd":
            rows.append({"pcds": "LN1 1AA", "doterm": "202001" if i % 3 == 0 else "",
                         "lat": "53.234000", "long": "-0.540000", "east1m": "497000",
                         "north1m": "372000", "ctry25cd": "E92000001"})
        elif source == "os_open_names":
            family = "Postcode" if i < count * 6 // 10 else (
                "Named Road" if i < count * 9 // 10 else "Village")
            row = {"ID": f"synthetic-{i}", "LOCAL_TYPE": family,
                   "TYPE": "populatedPlace" if family == "Village" else "transportNetwork",
                   "NAME1": "LN1 1AA" if family == "Postcode" else f"Example Name {i}",
                   "NAME2": "", "RELATED_SPATIAL_OBJECT": f"osgb{i}",
                   "POSTCODE_DISTRICT": "LN1", "postcode": "LN1 1AA",
                   "GEOMETRY_X": "497000", "GEOMETRY_Y": "372000",
                   "POPULATED_PLACE": "Example", "POPULATED_PLACE_TYPE": "urn:example#Town",
                   "POPULATED_PLACE_URI": "https://example.invalid/place/1",
                   "REGION": "Example", "REGION_URI": "https://example.invalid/region/1",
                   "COUNTY_UNITARY": "Example", "COUNTY_UNITARY_URI": "https://example.invalid/county/1",
                   "COUNTY_UNITARY_TYPE": "https://example.invalid/type/County",
                   "DISTRICT_BOROUGH": "Example", "DISTRICT_BOROUGH_URI": "https://example.invalid/district/1",
                   "DISTRICT_BOROUGH_TYPE": "https://example.invalid/type/District", "COUNTRY": "England"}
            if i % 11 == 0:
                row["name1"] = row.pop("NAME1")
            rows.append(row)
        else:
            raise ValueError(f"Unsupported synthetic source: {source}")
    return rows


def alias_cache(original, field_map):
    """A fresh cache for one fixed stage mapping; other mappings use the original."""
    cached = {}

    def candidates(mapping, key):
        if mapping is not field_map:
            return original(mapping, key)
        if key not in cached:
            cached[key] = original(mapping, key)
        return cached[key]

    return candidates


class MemorySink:
    def __init__(self):
        self.batches = []

    def insert(self, conn, query, rows):
        self.batches.append((query.as_string(), tuple(rows)))
        return len(rows)

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params):
        if "GROUP BY postcode_norm" not in query or "HAVING COUNT(*) > 1" not in query:
            raise AssertionError("Unexpected database query in memory-only benchmark")

    def fetchone(self):
        keys = Counter(row[3] for query, rows in self.batches
                       if "INSERT INTO stage.open_names_postcode_feature" in query for row in rows)
        return (sum(value > 1 for value in keys.values()),)


def measure(workflow, source, rows, mapping, required_fields, cached):
    sink = MemorySink()
    with ExitStack() as stack:
        stack.enter_context(patch.object(workflow, "_iter_validated_raw_rows", lambda *a, **k: iter(rows)))
        stack.enter_context(patch.object(workflow, "_iter_validated_raw_rows_with_rownum",
                                        lambda *a, **k: enumerate(rows, start=1)))
        stack.enter_context(patch.object(workflow, "_schema_insert_rows", sink.insert))
        if cached:
            stack.enter_context(patch.object(workflow, "_field_name_candidates",
                                            alias_cache(workflow._field_name_candidates, mapping)))
        fn = workflow._populate_stage_onspd if source == "onspd" else workflow._populate_stage_open_names
        start = time.perf_counter()
        result = fn(sink, "synthetic-build", "synthetic-ingest", mapping, tuple(required_fields))
        elapsed = time.perf_counter() - start
    return elapsed, (result, sink.batches)


def output_digest(output):
    def encode(value):
        if isinstance(value, Decimal):
            return {"decimal": str(value)}
        raise TypeError(type(value).__name__)
    return hashlib.sha256(json.dumps(output, ensure_ascii=False, separators=(",", ":"),
                                     sort_keys=True, default=encode).encode()).hexdigest()


def benchmark(repo, count, trials):
    if trials < 1:
        raise ValueError("trials must be positive")
    for relative in ("pipeline/src/pipeline/build/workflows.py", "pipeline/config/source_schema.yaml"):
        expected = subprocess.check_output(["git", "show", f"{REFERENCE}:{relative}"], cwd=repo)
        if (repo / relative).read_bytes() != expected:
            raise ValueError(f"Benchmark requires pinned V3 reference bytes: {relative}")
    started_at = datetime.now(timezone.utc).isoformat()
    workflow = load_workflow(repo)
    configs = json.loads((repo / "pipeline/config/source_schema.yaml").read_text())["sources"]
    reports = []
    for source in ("os_open_names", "onspd"):
        rows = synthetic_rows(source, count)  # Corpus construction is outside timing.
        config = configs[source]
        times = {"v3": [], "alias_cache": []}
        reference = None
        orders = []
        for trial in range(-1, trials):  # One untimed warm-up of each arm.
            order = (False, True) if trial % 2 == 0 else (True, False)
            trial_outputs = []
            for cached in order:
                elapsed, output = measure(workflow, source, rows, config["field_map"],
                                          config["required_fields"], cached)
                if reference is None:
                    reference = output
                if output != reference:  # Full typed tuples compared outside the timer.
                    raise AssertionError(f"Output mismatch: {source}, trial={trial}, cache={cached}")
                if trial >= 0:
                    times["alias_cache" if cached else "v3"].append(elapsed)
                trial_outputs.append("alias_cache" if cached else "v3")
            if trial >= 0:
                orders.append(trial_outputs)
        reports.append({"source": source, "input_rows": len(rows), "orders": orders,
                        "wall_seconds": times, "median_seconds": {k: statistics.median(v) for k, v in times.items()},
                        "range_seconds": {k: [min(v), max(v)] for k, v in times.items()},
                        "all_full_tuples_equal": True, "output_sha256": output_digest(reference),
                        "output_rows": sum(len(batch) for _, batch in reference[1])})
    return {"kind": "python_only_alias_experiment", "schema": 1,
            "reference_revision": REFERENCE, "started_at_utc": started_at,
            "checkout": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip(),
            "workflow_sha256": hashlib.sha256(Path(workflow.__file__).read_bytes()).hexdigest(),
            "mapping_sha256": hashlib.sha256((repo / "pipeline/config/source_schema.yaml").read_bytes()).hexdigest(),
            "python": platform.python_version(), "platform": platform.platform(),
            "trials_per_arm": trials, "warmups_per_arm": 1,
            "included": "Python transforms, function-internal config reads, in-memory iteration and batch collection; fresh alias cache each call",
            "excluded": "Database, SQL execution, source validation, disk import, network, national processing; source mapping/corpus load and tuple comparison/hash outside timer",
            "load_control": "OS caches and other machine activity uncontrolled; concurrent lab work may affect timings",
            "results": reports}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if args.out.exists():
        parser.error("output already exists; use a new evidence file")
    report = benchmark(args.repo.resolve(), args.rows, args.trials)
    with args.out.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
    print(json.dumps({"output": str(args.out), "sources": len(report["results"]), "all_full_tuples_equal": True}))


if __name__ == "__main__":
    main()
