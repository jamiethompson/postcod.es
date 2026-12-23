"""Authorized, bounded GeoPackage intake on the caller's PostGIS connection."""
from contextlib import closing
import hashlib
from itertools import islice
import math
import os
from pathlib import Path
import struct

from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import canonical
from .adapters import native_geopackage
from .errors import V4Error, require
from .manifest import safe_path


SQLITE_ENCODING = 'v4.sqlite-cells/1'


def encode_native(native):
    """Retain SQLite's returned value classes without JSON floats or NFC loss."""
    cells = {}
    for name, value in native.items():
        if value is None:
            kind, encoded = 'null', None
        elif type(value) is int:
            kind, encoded = 'integer', value
        elif type(value) is float:
            require(math.isfinite(value), detail='A native SQLite real cell is not finite.')
            kind, encoded = 'real', struct.pack('>d', value).hex()
        elif isinstance(value, bytes):
            kind, encoded = 'blob', value.hex()
        else:
            require(isinstance(value, str), detail='A native SQLite cell has an unsupported value class.')
            kind, encoded = 'text', value.encode('utf-8').hex()
        cells[name] = {'storage_class': kind, 'value': encoded}
    return {'encoding': SQLITE_ENCODING, 'cells': cells}


def _state(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _file_digest(path, expected_state):
    digest = hashlib.sha256()
    count = 0
    with path.open('rb') as stream:
        require(_state(os.fstat(stream.fileno())) == expected_state, 'input_changed_during_read',
                'The GeoPackage member changed during reading.', 'Restore immutable source members.')
        while block := stream.read(1024 * 1024):
            count += len(block)
            digest.update(block)
        require(_state(os.fstat(stream.fileno())) == expected_state and count == expected_state[2],
                'input_changed_during_read', 'The GeoPackage member changed during reading.',
                'Restore immutable source members.')
    require(not path.is_symlink() and _state(path.stat()) == expected_state,
            'input_changed_during_read', 'The GeoPackage member changed during reading.',
            'Restore immutable source members.')
    return digest.hexdigest()


def _standalone(path):
    require(not path.is_symlink() and not any(path.with_name(path.name + suffix).exists()
            for suffix in ('-wal', '-shm', '-journal')), 'source_not_immutable',
            'The GeoPackage member is not a standalone immutable file.', 'Restore immutable source members.')


def read_member(root, item, *, connection, receipt=None):
    """Reconcile every file byte and selected-layer row before successful EOF.

    Geometry validation runs SELECTs on connection. Callers must consume a full
    bounded batch before opening COPY, and exhaust this iterator before commit.
    """
    require(connection is not None, 'target_connection_required',
            'Native GeoPackage intake requires the caller-owned PostGIS connection.',
            'Select the designated lab connection before reading source members.', 3)
    try:
        path = safe_path(root, item['acquisition']['path'])
        require(path == Path(root).resolve() / item['acquisition']['path'], 'source_not_immutable',
                'The GeoPackage member uses a symlink path.', 'Select the original immutable member directly.')
        _standalone(path)
        before = _state(path.stat())
        first_digest = _file_digest(path, before)
        declared = item['envelope']
        for name, actual in (('bytes', before[2]), ('member_sha256', first_digest)):
            require(declared[name] is None or declared[name] == actual, 'input_digest_mismatch',
                    'GeoPackage bytes differ from the declaration.', 'Restore the immutable locked member.')
        records = 0
        with closing(native_geopackage.read_rows(path, product=declared['product'], member=declared['member'],
                layer=declared['layer'], release=item['parser']['release'], connection=connection)) as rows:
            for record in rows:
                records += 1
                yield record
        _standalone(path)
        final_digest = _file_digest(path, before)
        require(first_digest == final_digest, 'input_changed_during_read',
                'The GeoPackage member changed during reading.', 'Restore immutable source members.')
    except OSError:
        raise V4Error('document_unavailable', 'A declared GeoPackage member cannot be read.',
                      'Restore the complete immutable source roster.') from None
    require(declared['records'] is None or declared['records'] == records, 'input_digest_mismatch',
            'GeoPackage records differ from the declaration.', 'Restore the immutable locked member.')
    if receipt is not None:
        receipt.update(bytes=before[2], records=records, member_sha256=final_digest)


def source_row(item, record):
    number, native, typed = record
    return {'input_id': item['input_id'], 'row_number': number, 'layer': typed['layer'],
            'feature_id': typed['feature_id'], 'fields': {'native': encode_native(native), 'typed': canonical.normalized(typed)}}


def materialize(conn, root, item, tables):
    query = sql.SQL('COPY {} FROM STDIN').format(sql.Identifier(*tables['source']))
    with closing(read_member(root, item, connection=conn)) as records:
        while batch := list(islice(records, native_geopackage.BATCH_ROWS)):
            # No geometry SELECT is issued while the connection has active COPY.
            with conn.cursor() as cursor, cursor.copy(query) as copy:
                for record in batch:
                    row = source_row(item, record)
                    copy.write_row((row['input_id'], row['row_number'], row['layer'], row['feature_id'], Jsonb(row['fields'])))


def validate(conn, root, item, tables):
    require(conn.execute(sql.SQL('SELECT NOT EXISTS (SELECT FROM {})').format(
            sql.Identifier(*tables['quarantine']))).fetchone()[0], 'provenance_broken',
            'Native GeoPackage intake has unexpected quarantine records.', 'Rebuild the complete source relation.', 4)
    query = sql.SQL('SELECT * FROM {} ORDER BY input_id COLLATE "C", row_number').format(
        sql.Identifier(*tables['source']))
    with conn.cursor(name='v4_native_geopackage_source', row_factory=dict_row) as source, \
            closing(read_member(root, item, connection=conn)) as records:
        source.itersize = 512
        source.execute(query)
        stored = iter(source)
        for record in records:
            actual = next(stored, None)
            require(actual is not None and canonical.canonical_bytes(actual) == canonical.canonical_bytes(source_row(item, record)),
                    'provenance_broken', 'Native GeoPackage materialization differs from its original member.',
                    'Rebuild the complete source relation from its immutable member.', 4)
        require(next(stored, None) is None, 'provenance_broken', 'Native GeoPackage materialization has extra records.',
                'Rebuild the complete source relation from its immutable member.', 4)
