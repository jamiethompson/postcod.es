"""Disk-backed provenance closure; Python retains only a cursor batch and one claim."""
from uuid import uuid4

from psycopg import sql

from ..canonical import canonical_digest
from ..errors import require
from ..lineage import evidence_id, lineage_record_id, validate_subject
from .common import column_definitions, stream, table


def _check_cycles(conn, evidence, parents, prefix):
    """Check for cycles using Kahn's algorithm, one ready generation at a time.

    A source has no parents. The earlier checks have already verified its
    identity and grants. For each other claim, count its outstanding links
    to derived parents. Resolve each such link once, including distinct roles.
    If the queue empties with links outstanding, a cycle blocks those claims.
    """
    if not conn.execute(sql.SQL('SELECT EXISTS(SELECT 1 FROM {})').format(parents)).fetchone()[0]:
        return
    refs = {kind: sql.Identifier("pg_temp", prefix + "_" + kind)
            for kind in ("node", "edge", "ready")}
    node, edge, ready = refs["node"], refs["edge"], refs["ready"]
    execute = conn.execute
    execute(sql.SQL("""CREATE TEMP TABLE {} ON COMMIT DROP AS
        SELECT p.parent_evidence_id AS parent_id, p.evidence_id AS child_id
        FROM {} p JOIN {} e ON e.evidence_id=p.parent_evidence_id
        WHERE e.input_id IS NULL""").format(edge, parents, evidence))
    if not execute(sql.SQL('SELECT EXISTS(SELECT 1 FROM {})').format(edge)).fetchone()[0]:
        execute(sql.SQL('DROP TABLE {}').format(edge))
        return
    execute(sql.SQL('CREATE INDEX ON {} (parent_id) INCLUDE (child_id)').format(edge))
    execute(sql.SQL("""CREATE TEMP TABLE {} ON COMMIT DROP AS
        SELECT id, count(*) FILTER (WHERE is_child) AS remaining,
               bool_or(NOT is_child) AS has_children
        FROM (SELECT child_id AS id, true AS is_child FROM {}
              UNION ALL SELECT parent_id, false FROM {}) dependencies
        GROUP BY id""").format(node, edge, edge))
    execute(sql.SQL('CREATE UNIQUE INDEX ON {} (id)').format(node))
    execute(sql.SQL('CREATE TEMP TABLE {} (generation bigint, id text) ON COMMIT DROP').format(ready))
    execute(sql.SQL('CREATE INDEX ON {} (generation) INCLUDE (id)').format(ready))
    # A leaf still needs a counter to detect a blocked claim, but processing
    # it would only probe the edge index for children it cannot have.
    execute(sql.SQL('INSERT INTO {} SELECT 0, id FROM {} WHERE remaining=0 AND has_children').format(ready, node))
    execute(sql.SQL('ANALYZE {}').format(edge))
    # OFFSET 0 keeps the reverse-edge lookup parameterized by the frontier.
    # Small graphs otherwise choose a full edge scan per ready node. Prefer
    # the available indexes only for this loop, restoring the caller setting.
    # On a SQL failure the local change rolls back with the failed statement.
    # Bulk upserts probe the counter's unique index instead of allowing a join
    # UPDATE to rescan every node at every depth. All counter IDs already exist.
    execute(sql.SQL("""DO $closure$
    DECLARE
        current_generation bigint := 0;
        previous_enable_seqscan text := current_setting('enable_seqscan');
    BEGIN
        PERFORM set_config('enable_seqscan', 'off', true);
        LOOP
            WITH decrements AS (
                SELECT e.child_id, -count(*) AS remaining
                FROM {ready} f CROSS JOIN LATERAL (
                    SELECT child_id FROM {edge} WHERE parent_id=f.id OFFSET 0
                ) e WHERE f.generation=current_generation GROUP BY e.child_id
            ), changed AS (
                INSERT INTO {node} AS n (id, remaining)
                SELECT child_id, remaining FROM decrements
                ON CONFLICT (id) DO UPDATE
                SET remaining=n.remaining + EXCLUDED.remaining
                RETURNING id, remaining, has_children
            )
            INSERT INTO {ready}
            SELECT current_generation+1, id FROM changed WHERE remaining=0 AND has_children;
            EXIT WHEN NOT FOUND;
            current_generation := current_generation+1;
        END LOOP;
        PERFORM set_config('enable_seqscan', previous_enable_seqscan, true);
    END
    $closure$""").format(node=node, edge=edge, ready=ready))
    require(not execute(sql.SQL('SELECT EXISTS(SELECT 1 FROM {} WHERE remaining>0)').format(node)).fetchone()[0],
            'lineage_mismatch', 'The provenance graph contains a cycle.',
            'Rebuild the complete provenance closure.', 4)
    for ref in refs.values():
        execute(sql.SQL('DROP TABLE {}').format(ref))


def lineage_rows(conn, lock, parents, *, flatten=True):
    """Validate and flatten closure inside the caller's transaction.

    Temporary relations persist until transaction end, including on errors. Names
    are invocation unique; no existing session relation is replaced or dropped.
    Cycle detection uses indexed SQL frontiers, visiting each dependency once.
    """
    prefix = 'closure_' + uuid4().hex
    refs = {kind: sql.Identifier("pg_temp", prefix + "_" + kind)
            for kind in ("evidence", "parent", "influence")}
    execute = conn.execute

    def check(statement, detail):
        require(not execute(statement).fetchone()[0], "lineage_mismatch", detail,
                "Rebuild the complete provenance closure.", 4)

    # Keep the typed columns separate. Extracting a small ID or grant list
    # from a single JSON document per edge would repeatedly unpack every
    # parent and fact on a widely shared claim.
    for kind, target in refs.items():
        relations = sorted({tuple(outputs[kind]) for outputs in parents.values() if kind in outputs})
        execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(target, column_definitions(kind)))
        if relations:
            # These stage tables have the same verified contract column order.
            selects = [sql.SQL("SELECT * FROM {}").format(table(ref)) for ref in relations]
            execute(sql.SQL("INSERT INTO {} SELECT DISTINCT * FROM ({}) t")
                    .format(target, sql.SQL(" UNION ALL ").join(selects)))
    e, p, i = (refs[k] for k in ('evidence', 'parent', 'influence'))
    check(sql.SQL("SELECT EXISTS(SELECT 1 FROM {} GROUP BY evidence_id HAVING count(*)>1)").format(e),
          'Provenance rows conflict.')
    execute(sql.SQL("CREATE UNIQUE INDEX ON {} (evidence_id)").format(e))
    grant_digests = {g['id']: canonical_digest(g) for g in lock['grants']}
    grants = {item['input_id']: grant_digests[item['grant_id']] for item in lock['inputs']}
    for row in stream(conn, sql.SQL('SELECT * FROM {}').format(e)):
        claim = {key: value for key, value in row.items() if key != "evidence_id"}
        require(evidence_id({"schema": "v4.evidence/1", **claim}) == row["evidence_id"],
                "lineage_mismatch", "An evidence digest differs from its contents.",
                "Rebuild the affected closure.", 4)
        if row["input_id"] is not None:
            require(row["input_id"] in grants and row["grant_digests"] == [grants[row["input_id"]]],
                    "grant_scope_mismatch", "Source provenance lacks its exact locked grant.",
                    "Review the source grant and rebuild.", 3)
    check(sql.SQL("""
        WITH claimed AS (
            SELECT e.evidence_id, link.parent_evidence_id, link.role
            FROM {} e CROSS JOIN LATERAL jsonb_to_recordset(e.parents)
                AS link(parent_evidence_id text, role text)
            WHERE e.input_id IS NULL
        )
        SELECT EXISTS(
            (SELECT evidence_id, parent_evidence_id, role FROM {} EXCEPT SELECT * FROM claimed)
            UNION ALL
            (SELECT * FROM claimed EXCEPT SELECT evidence_id, parent_evidence_id, role FROM {})
        )
    """).format(e, p, p), 'Parent edges differ from evidence claims.')
    check(sql.SQL("""
        SELECT EXISTS(SELECT 1 FROM {} p LEFT JOIN {} e ON e.evidence_id=p.parent_evidence_id
                      WHERE e.evidence_id IS NULL)
    """).format(p, e), 'An evidence parent is unavailable.')
    # Compare both complete sets by claim ID. A left join under EXISTS can
    # rescan the entire spilled union for each claim when there is no error.
    # A missing side or a different, extra or missing grant must still fail.
    check(sql.SQL("""
        WITH unions AS (
            SELECT p.evidence_id, jsonb_agg(DISTINCT g ORDER BY g) AS grants
            FROM {} p JOIN {} a ON a.evidence_id=p.parent_evidence_id
            CROSS JOIN LATERAL jsonb_array_elements(a.grant_digests) g
            GROUP BY p.evidence_id
        ), derived AS (
            SELECT evidence_id, grant_digests FROM {} WHERE input_id IS NULL
        )
        SELECT EXISTS(
            SELECT 1 FROM derived d FULL JOIN unions u USING (evidence_id)
            WHERE d.grant_digests IS DISTINCT FROM u.grants
        )
    """).format(p, e, e), 'Derived grants differ from the lawful parent union.')
    check(sql.SQL("""
        SELECT EXISTS(SELECT 1 FROM {} i LEFT JOIN {} e USING (evidence_id)
                      WHERE e.evidence_id IS NULL)
    """).format(i, e), 'An influence points outside the evidence closure.')
    # Flattened records call the same validator when computing their IDs.
    # Earlier stages verify only the two subject fields, one batch at a time.
    if not flatten:
        subjects = sql.SQL("SELECT subject_kind, subject_id FROM {}").format(i)
        for subject in stream(conn, subjects):
            validate_subject(subject["subject_kind"], subject["subject_id"])
    _check_cycles(conn, e, p, prefix)
    if flatten:
        for kind, ref in refs.items():
            for row in stream(conn, sql.SQL('SELECT * FROM {}').format(ref)):
                yield _lineage_record(kind, row)
    for ref in refs.values():
        execute(sql.SQL('DROP TABLE {}').format(ref))


def _lineage_record(kind, row):
    """Keep roles on the individual links, even when two links share a parent."""
    record = dict(kind=kind, subject_kind="evidence", subject_id=None, parent_ids=[],
                  parent_role=None, purpose=None, input_id=None, source_record=None,
                  method=None, grant_digests=[], decision=None, reason_codes=[], facts={})
    if kind == "evidence":
        record["subject_id"] = row["evidence_id"]
        record["parent_ids"] = sorted({parent["parent_evidence_id"] for parent in row["parents"]})
        for field in ("input_id", "source_record", "method", "grant_digests", "facts"):
            record[field] = row[field]
    elif kind == "parent":
        record.update(subject_id=row["evidence_id"], parent_ids=[row["parent_evidence_id"]],
                      parent_role=row["role"])
    else:
        record["parent_ids"] = [row["evidence_id"]]
        for field in ("subject_kind", "subject_id", "purpose", "decision", "reason_codes"):
            record[field] = row[field]
    return {"record_id": lineage_record_id(record), **record}
