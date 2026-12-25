"""Measure invented native CSV/spatial intake in a new, owned PostgreSQL cluster.

This is a per-member diagnostic, not a national or full-executor benchmark.
Run each product/size in a fresh process; no existing DSN or source is accepted.
"""
import argparse
from copy import deepcopy
import csv
import hashlib
import json
from pathlib import Path
import platform
import resource
import subprocess
import sys
import tempfile
import time
import tracemalloc
from unittest.mock import patch

import psycopg

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'pipeline/src'), str(ROOT / 'tests')]
import harness
from pipeline.v4 import materialization, native_geopackage_intake, native_lids_intake
from pipeline.v4.engines.common import create_tables
from pipeline.v4.errors import V4Error
from pipeline.v4.store import PostgresStore, engine_fingerprint
from test_v4_m3_geopackage_independent import invented_feature, write_invented_package
from test_v4_native_geopackage_intake import bare_item
from test_v4_native_lids import HEADER, record, versions
from v4_m2_store_fixture import database


def file_digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def prepare(root, product, count):
    if product == 'os_open_roads':
        path = write_invented_package(root / 'roads.gpkg', product,
            (invented_feature(product, key) for key in range(1, count + 1)))
        return native_geopackage_intake, bare_item(product, path.name), path
    path = root / 'lids.csv'
    with path.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=HEADER)
        writer.writeheader()
        for key in range(1, count + 1):
            row = record(product)
            row['IDENTIFIER_1'] = str(key)
            row['CORRELATION_ID'] = f'BLPU_{key}_Street_123456_11'
            writer.writerow(row)
    sidecar = root / 'lids_versions.json'
    sidecar.write_text(json.dumps(versions(product), sort_keys=True))
    return native_lids_intake, {'input_id': 'pending',
        'acquisition': {'path': path.name, 'versions_path': sidecar.name},
        'envelope': {'product': product, 'bytes': None, 'records': None, 'member_sha256': None},
        'parser': {'versions_sha256': file_digest(sidecar)}}, path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--product', choices=('lids_11', 'os_open_roads'), required=True)
    parser.add_argument('--rows', type=int, choices=(10000, 100000), required=True)
    parser.add_argument('--postgres-bin', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    # Refuse existing evidence before doing any work.
    with args.output.open('x') as output:
        report = {'schema': 'v4.native-intake-measurement/1', 'status': 'running',
            'checkout': subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip(),
            'helper_sha256': file_digest(Path(__file__)),
            'product': args.product, 'rows': args.rows, 'python': platform.python_version(),
            'platform': platform.platform(), 'machine': platform.machine(), 'phases': [],
            'limits': ['invented inputs', 'source-module per-member path, not installed CLI or executor',
                'fresh tables, not operating-system cold caches', 'tracemalloc adds timing overhead',
                'RSS is process lifetime high-water mark; PostgreSQL memory not measured',
                'database bytes are snapshots, not disk peaks; WAL is owned-cluster LSN growth']}
        try:
            with tempfile.TemporaryDirectory(prefix='v4-native-measure-') as directory, harness.postgres(args.postgres_bin) as lab:
                root = Path(directory).resolve()
                dsn, selected = database(lab, root)
                store = PostgresStore(dsn, selected)
                adapter, item, path = prepare(root, args.product, args.rows)
                before_hash = file_digest(path)
                report.update(input_bytes=path.stat().st_size, input_sha256=before_hash)
                with store.connect() as conn:
                    report['engine'] = engine_fingerprint(conn)
                def database_state():
                    with store.connect() as conn:
                        return conn.execute('SELECT pg_current_wal_insert_lsn()::text, pg_database_size(current_database())').fetchone()
                def measure(name, operation):
                    before_lsn, before_bytes = database_state()
                    tracemalloc.start()
                    started = time.perf_counter()
                    fetches = {}
                    fetch_limits = set()
                    original_fetch = psycopg.ServerCursor._fetch_gen
                    def counted_fetch(cursor, count):
                        # Instrument the real cursor's generator: each invocation
                        # sends one PostgreSQL FETCH, including empty EOF reads.
                        fetches[cursor.name] = fetches.get(cursor.name, 0) + 1
                        fetch_limits.add(count)
                        return original_fetch(cursor, count)
                    try:
                        with patch.object(psycopg.ServerCursor, '_fetch_gen', counted_fetch):
                            result = operation()
                    finally:
                        seconds = time.perf_counter() - started
                        _, peak = tracemalloc.get_traced_memory()
                        tracemalloc.stop()
                    after_lsn, after_bytes = database_state()
                    with store.connect() as conn:
                        wal_bytes = int(conn.execute('SELECT pg_wal_lsn_diff(%s,%s)', (after_lsn, before_lsn)).fetchone()[0])
                    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                    if platform.system() != 'Darwin': rss *= 1024
                    row = {'phase': name, 'seconds': seconds, 'rows_per_second': args.rows / seconds,
                        'python_peak_bytes': peak, 'process_peak_rss_bytes': rss, 'wal_bytes': wal_bytes,
                        'database_before_bytes': before_bytes, 'database_after_bytes': after_bytes,
                        'server_cursor_fetches': sum(fetches.values()),
                        'fetches_by_cursor': dict(sorted(fetches.items())),
                        'fetch_row_limits': sorted(fetch_limits)}
                    report['phases'].append(row)
                    print(json.dumps(row), flush=True)
                    return result
                def audit():
                    receipt = {}
                    with store.connect() as conn:
                        kwargs = {'connection': conn} if args.product == 'os_open_roads' else {}
                        observed = sum(1 for _ in adapter.read_member(root, item, receipt=receipt, **kwargs))
                    assert observed == args.rows and receipt['member_sha256'] == before_hash
                    item['envelope'].update(receipt)
                    item['input_id'] = before_hash
                    return receipt
                report['receipt'] = measure('audit', audit)
                tables = {'source': ('v4_work', 'measured_source'), 'quarantine': ('v4_work', 'measured_quarantine')}
                retry_tables = {'source': ('v4_work', 'retry_source'), 'quarantine': ('v4_work', 'retry_quarantine')}
                with store.connect() as conn:
                    create_tables(conn, tables)
                    create_tables(conn, retry_tables)
                def validate(destination):
                    with store.connect() as conn:
                        adapter.validate(conn, root, item, destination)
                        outputs = [materialization.verify_relation(conn, role, destination[role]) for role in sorted(destination)]
                    return materialization.summarize(outputs)
                def build(destination, selected_item):
                    with store.connect() as conn:
                        adapter.materialize(conn, root, selected_item, destination)
                measure('fresh_copy', lambda: build(tables, item))
                first = measure('fresh_verification', lambda: validate(tables))
                assert measure('warm_verification', lambda: validate(tables)) == first
                invalid = deepcopy(item)
                invalid['envelope']['records'] += 1
                def late_failure():
                    try:
                        build(retry_tables, invalid)
                    except V4Error as error:
                        assert error.code == 'input_digest_mismatch', error.code
                    else:
                        raise AssertionError('EOF mismatch unexpectedly passed')
                    with store.connect() as conn:
                        assert conn.execute('SELECT count(*) FROM v4_work.retry_source').fetchone()[0] == 0
                measure('late_eof_rollback', late_failure)
                measure('recovery_copy', lambda: build(retry_tables, item))
                assert measure('recovery_verification', lambda: validate(retry_tables)) == first
                assert file_digest(path) == before_hash
                report['semantic_lineage_physical'] = first
                report['status'] = 'passed'
        except BaseException:
            report['status'] = 'failed'
            raise
        finally:
            json.dump(report, output, sort_keys=True, indent=2)
            output.write('\n')


if __name__ == '__main__':
    main()
