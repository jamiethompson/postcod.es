"""Disk-backed provenance closure; Python retains only a cursor batch and one claim."""
from uuid import uuid4

from psycopg import sql
from psycopg.rows import dict_row

from ..canonical import canonical_digest
from ..errors import require
from ..lineage import evidence_id, lineage_record_id
from .common import table


def lineage_rows(conn, lock, parents):
    """Validate and flatten closure inside the caller's transaction.

    Temporary relations persist until transaction end, including on errors. Names
    are invocation unique; no existing session relation is replaced or dropped.
    Cycle detection uses SQL topological pruning, one scan per graph depth.
    """
    prefix = 'closure_' + uuid4().hex
    refs = {kind: sql.Identifier('pg_temp', prefix + '_' + kind)
            for kind in ('evidence', 'parent', 'influence', 'pending')}
    def execute(statement, params=None):
        return conn.execute(statement, params)
    def stream(statement):
        with conn.cursor(name=prefix + '_cursor', row_factory=dict_row) as cursor:
            cursor.execute(statement)
            while batch := cursor.fetchmany(500):
                yield from batch
    def check(statement, detail, code='lineage_mismatch'):
        require(not execute(statement).fetchone()[0], code, detail,
                'Rebuild the complete provenance closure.', 4)
    for kind in ('evidence', 'parent', 'influence'):
        execute(sql.SQL('CREATE TEMP TABLE {} (body jsonb) ON COMMIT DROP').format(refs[kind]))
        seen = set()
        for outputs in parents.values():
            if kind not in outputs or tuple(outputs[kind]) in seen:
                continue
            seen.add(tuple(outputs[kind]))
            execute(sql.SQL('INSERT INTO {} SELECT to_jsonb(t) FROM {} t').format(refs[kind], table(outputs[kind])))
    for kind in ('evidence', 'parent', 'influence'):
        dedup = sql.Identifier('pg_temp', prefix + '_dedup')
        execute(sql.SQL('CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT DISTINCT body FROM {}').format(dedup, refs[kind]))
        execute(sql.SQL('TRUNCATE {}').format(refs[kind]))
        execute(sql.SQL('INSERT INTO {} SELECT body FROM {}').format(refs[kind], dedup))
        execute(sql.SQL('DROP TABLE {}').format(dedup))
    e, p, i, pending = (refs[k] for k in ('evidence', 'parent', 'influence', 'pending'))
    check(sql.SQL("SELECT EXISTS(SELECT 1 FROM {} GROUP BY body->>'evidence_id' HAVING count(*)>1)").format(e), 'Provenance rows conflict.')
    execute(sql.SQL("CREATE UNIQUE INDEX ON {} ((body->>'evidence_id'))").format(e))
    grant_digests = {g['id']: canonical_digest(g) for g in lock['grants']}
    grants = {item['input_id']: grant_digests[item['grant_id']] for item in lock['inputs']}
    for wrapped in stream(sql.SQL('SELECT body FROM {}').format(e)):
        row = wrapped['body']
        require(evidence_id({'schema': 'v4.evidence/1', **{k:v for k,v in row.items() if k != 'evidence_id'}}) == row['evidence_id'], 'lineage_mismatch', 'An evidence digest differs from its contents.', 'Rebuild the affected closure.', 4)
        if row['input_id'] is not None:
            require(row['input_id'] in grants and row['grant_digests'] == [grants[row['input_id']]], 'grant_scope_mismatch', 'Source provenance lacks its exact locked grant.', 'Review the source grant and rebuild.', 3)
    claimed = sql.SQL("SELECT jsonb_build_object('evidence_id',body->'evidence_id') || parent AS body FROM {} CROSS JOIN LATERAL jsonb_array_elements(body->'parents') parent WHERE body->>'input_id' IS NULL").format(e)
    check(sql.SQL('SELECT EXISTS((SELECT body FROM {} EXCEPT {}) UNION ALL ({} EXCEPT SELECT body FROM {}))').format(p, claimed, claimed, p), 'Parent edges differ from evidence claims.')
    check(sql.SQL("SELECT EXISTS(SELECT 1 FROM {} p LEFT JOIN {} e ON e.body->>'evidence_id'=p.body->>'parent_evidence_id' WHERE e.body IS NULL)").format(p,e), 'An evidence parent is unavailable.')
    check(sql.SQL("""WITH grants AS (
        SELECT DISTINCT p.body->>'evidence_id' AS id, g
        FROM {} p JOIN {} a ON a.body->>'evidence_id'=p.body->>'parent_evidence_id'
        CROSS JOIN LATERAL jsonb_array_elements(a.body->'grant_digests') g
    ), unions AS (SELECT id, jsonb_agg(g ORDER BY g) AS grants FROM grants GROUP BY id)
    SELECT EXISTS(SELECT 1 FROM {} e LEFT JOIN unions u ON u.id=e.body->>'evidence_id'
    WHERE e.body->>'input_id' IS NULL AND e.body->'grant_digests' <> COALESCE(u.grants,'[]'::jsonb))
    """).format(p,e,e), 'Derived grants differ from the lawful parent union.')
    check(sql.SQL("SELECT EXISTS(SELECT 1 FROM {} i LEFT JOIN {} e ON e.body->>'evidence_id'=i.body->>'evidence_id' WHERE e.body IS NULL)").format(i,e), 'An influence points outside the evidence closure.')
    execute(sql.SQL("CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT body->>'evidence_id' AS id FROM {}").format(pending,e))
    execute(sql.SQL('CREATE UNIQUE INDEX ON {} (id)').format(pending))
    while execute(sql.SQL("DELETE FROM {} n WHERE NOT EXISTS(SELECT 1 FROM {} p JOIN {} a ON a.id=p.body->>'parent_evidence_id' WHERE p.body->>'evidence_id'=n.id)").format(pending,p,pending)).rowcount:
        pass
    check(sql.SQL('SELECT EXISTS(SELECT 1 FROM {})').format(pending), 'The provenance graph contains a cycle.')
    for kind in ('evidence', 'parent', 'influence'):
        for wrapped in stream(sql.SQL('SELECT body FROM {}').format(refs[kind])):
            row = wrapped['body']
            record = dict(kind=kind, subject_kind='evidence', subject_id=None, parent_ids=[], parent_role=None, purpose=None, input_id=None, source_record=None, method=None, grant_digests=[], decision=None, reason_codes=[], facts={})
            if kind == 'evidence':
                record.update(subject_id=row['evidence_id'], parent_ids=sorted({p['parent_evidence_id'] for p in row['parents']}), **{f:row[f] for f in ('input_id','source_record','method','grant_digests','facts')})
            elif kind == 'parent':
                record.update(subject_id=row['evidence_id'], parent_ids=[row['parent_evidence_id']], parent_role=row['role'])
            else:
                record.update(**{f:row[f] for f in ('subject_kind','subject_id','purpose','decision','reason_codes')}, parent_ids=[row['evidence_id']])
            yield {'record_id': lineage_record_id(record), **record}
    for ref in refs.values():
        execute(sql.SQL('DROP TABLE {}').format(ref))
