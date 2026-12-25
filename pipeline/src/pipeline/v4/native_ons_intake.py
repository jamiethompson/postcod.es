"""Bounded native ONS member intake and source/quarantine reconciliation."""
import hashlib

from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .adapters import native_ons
from . import canonical
from .errors import V4Error, require
from .manifest import safe_path


def _state(stat):
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def read_member(root, item, *, receipt=None):
    """Reconcile the original member's complete bytes/count at EOF, including exclusions."""
    try:
        path = safe_path(root, item['acquisition']['path'])
        before = path.stat()
        digest = hashlib.sha256()
        class HashedLines:
            def readline(self, size):
                raw = stream.readline(size)
                digest.update(raw)
                return raw
        records = 0
        with path.open('rb') as stream:
            for record in native_ons.read_rows(HashedLines(), product=item['envelope']['product'],
                                              member=item['envelope']['member'], release=item['parser']['release']):
                records += 1
                yield record
        require(_state(before) == _state(path.stat()), 'input_changed_during_read',
                'The ONS CSV member changed during reading.', 'Restore immutable source members.')
    except OSError:
        raise V4Error('document_unavailable', 'A declared native ONS member cannot be read.',
                      'Restore the complete immutable source roster.') from None
    actual = {'bytes': before.st_size, 'records': records, 'member_sha256': digest.hexdigest()}
    require(records > 0, 'required_part_empty', 'A required native ONS member is empty.',
            'Restore every declared nonempty data member.')
    for name, value in actual.items():
        require(item['envelope'][name] is None or item['envelope'][name] == value,
                'input_digest_mismatch', 'Native ONS bytes or records differ from the declaration.',
                'Restore the immutable locked member; never replace a mismatched digest.')
    if receipt is not None:
        receipt.update(actual)


def validate_scope(typed, scope, grant):
    if typed['excluded']:
        return
    territory = {'ENG': 'GB-ENG', 'WLS': 'GB-WLS', 'SCT': 'GB-SCT',
                 'GG': 'GY', 'JE': 'JE', 'IM': 'IM', 'SPECIAL': 'SPECIAL'}[typed['territory']]
    require(territory in scope['territories'] and territory in grant['territories'],
            'grant_scope_mismatch', 'An observed ONS territory falls outside the declared scope or grant.',
            'Review the source country evidence and permitted scope.', 3)


def source_row(item, record):
    number, native, typed = record
    return {'input_id': item['input_id'], 'row_number': number, 'layer': None, 'feature_id': None,
            'fields': {'native': native, 'typed': typed}}


def quarantine_row(item, record):
    return {'input_id': item['input_id'], 'source_record': 'row:' + str(record[0]),
            'rule_id': 'territory_excluded', 'severity': 'excluded', 'count': 1, 'diagnostic_reference': None}


def materialize(conn, root, item, tables, *, scope, grant):
    # Sequential COPY streams avoid buffering exclusions or inventing a staging
    # relation. The enclosing executor transaction admits both outputs together.
    for relation in ('source', 'quarantine'):
        query = sql.SQL('COPY {} FROM STDIN').format(sql.Identifier(*tables[relation]))
        with conn.cursor() as cursor:
            with cursor.copy(query) as copy:
                for record in read_member(root, item):
                    validate_scope(record[2], scope, grant)
                    if record[2]['excluded']:
                        if relation == 'quarantine':
                            copy.write_row(tuple(quarantine_row(item, record).values()))
                    elif relation == 'source':
                        row = source_row(item, record)
                        copy.write_row((row['input_id'], row['row_number'], None, None, Jsonb(row['fields'])))


def validate(conn, root, item, tables, *, scope, grant):
    source_query = sql.SQL('SELECT * FROM {} ORDER BY input_id COLLATE "C", row_number').format(
        sql.Identifier(*tables['source']))
    # Canonical row:N coordinates sort numerically by length then bytes. This
    # also exposes malformed coordinates without casting untrusted table text.
    quarantine_query = sql.SQL('''SELECT * FROM {} ORDER BY input_id COLLATE "C",
        length(source_record), source_record COLLATE "C", rule_id COLLATE "C"''').format(
        sql.Identifier(*tables['quarantine']))
    with conn.cursor(name='v4_native_ons_source', row_factory=dict_row) as source, \
            conn.cursor(name='v4_native_ons_quarantine', row_factory=dict_row) as quarantine:
        source.itersize = quarantine.itersize = 512
        source.execute(source_query); quarantine.execute(quarantine_query)
        stored_source, stored_quarantine = iter(source), iter(quarantine)
        for record in read_member(root, item):
            validate_scope(record[2], scope, grant)
            if record[2]['excluded']:
                actual, expected = next(stored_quarantine, None), quarantine_row(item, record)
            else:
                actual, expected = next(stored_source, None), source_row(item, record)
            require(actual is not None and canonical.canonical_bytes(actual) == canonical.canonical_bytes(expected),
                    'provenance_broken', 'Native ONS materialization differs from its original member.',
                    'Rebuild the complete source and sanitized exclusion receipts.', 4)
        require(next(stored_source, None) is None and next(stored_quarantine, None) is None,
                'provenance_broken', 'Native ONS materialization has extra records.',
                'Rebuild the complete source and sanitized exclusion receipts.', 4)
