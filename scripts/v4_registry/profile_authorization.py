"""Measure bounded fresh authorization operations against disposable fixtures."""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tests'))
from test_v4_native_names_intake import NativeNamesIntakeTests, manifest, policy, register_grants
from pipeline.v4 import store
import psycopg


def install_counter(stack, counts, module, name, *, detail):
    original = getattr(module, name)

    def measured(*args, **kwargs):
        started = time.perf_counter()
        try:
            return original(*args, **kwargs)
        finally:
            label = module.__name__ + '.' + name
            if detail and name == 'canonical_digest' and args and isinstance(args[0], dict):
                label += ':' + str(args[0].get('schema', 'untyped'))
            result = counts[label]
            result[0] += 1
            result[1] += time.perf_counter() - started

    stack.enter_context(patch.object(module, name, measured))


def measure_authorizations(fixture, lock, operation_count, *, detail):
    counts = defaultdict(lambda: [0, 0.0])
    hooks = [
        (manifest, ['validate_input', 'check_roster', 'sha256_file', 'native_names_parser_descriptor']),
        (policy, ['_evaluate', 'check_grant_times']),
        (store, ['inspect', 'locked_current_grants', 'check_grant_times']),
        (psycopg, ['connect']),
    ]
    if detail:
        hooks.extend([
            (manifest, ['deepcopy', 'validate_envelope', 'identity_digest', 'text_set']),
            (manifest.c, ['canonical_digest', 'fields', 'text', 'ordered', 'relative_member']),
        ])
    with ExitStack() as stack:
        for module, names in hooks:
            for name in names:
                install_counter(stack, counts, module, name, detail=detail)
        started = time.perf_counter()
        for _ in range(operation_count):
            with fixture.store.connect() as connection:
                fixture.store.authorize(connection, lock)
        elapsed = time.perf_counter() - started
    return {
        'operations': operation_count,
        'inputs': len(lock['inputs']),
        'wall_seconds': elapsed,
        'inclusive_counts_seconds': dict(counts),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--detail', action='store_true', help='Include validation helpers and digest schemas.')
    options = parser.parse_args()
    if not os.environ.get('V4_TEST_POSTGRES_BIN'):
        parser.error('Set V4_TEST_POSTGRES_BIN to the PostgreSQL 18 tools directory.')
    NativeNamesIntakeTests.setUpClass()
    fixture = NativeNamesIntakeTests()
    try:
        fixture.setUp()
        lock = fixture.resolve()
        with fixture.store.connect() as connection:
            register_grants(connection, lock)
        for operation_count in (1, 10):
            result = measure_authorizations(fixture, lock, operation_count, detail=options.detail)
            print(json.dumps(result, sort_keys=True), flush=True)
    finally:
        fixture.doCleanups()
        NativeNamesIntakeTests.doClassCleanups()


if __name__ == '__main__':
    main()
