"""Directory history membership, status and explicit coordinates in PostgreSQL."""
from itertools import batched

from psycopg.types.json import Jsonb

from ..errors import require
from ..relations import relation_schema
from .common import Evidence, insert, sources, stream


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    template = {field["name"]: None for field in relation_schema("directory_base")["fields"]}
    directory_fields = set(template) - {"status", "evidence_ids"}
    conn.execute("CREATE TEMP TABLE v4_history (entry jsonb, parent text) ON COMMIT DROP")
    for batch in batched(sources(conn, parents, {"onspd"}), 500):
        # Keep supplier-only fields in the immutable evidence, outside the
        # equality check on projected directory facts.
        records = []
        for row in batch:
            typed = row["fields"]["typed"]
            entry = {k: v for k, v in typed.items() if k in directory_fields}
            records.append((Jsonb(entry), evidence.source(row)))
        with conn.cursor() as cursor:
            cursor.executemany("INSERT INTO pg_temp.v4_history VALUES (%s,%s)", records)
        evidence.flush(conn, tables)

    # Collapse exact duplicates before comparing adjacent intervals. Any
    # overlapping set has at least one adjacent overlapping pair in start order.
    overlap = conn.execute("""
        WITH periods AS (
          SELECT DISTINCT entry->>'postcode_norm' pc,
            coalesce(entry->>'introduced_ym','000001') start_month,
            coalesce(entry->>'terminated_ym','999999') end_month, entry
          FROM pg_temp.v4_history
        ), history AS (
          SELECT start_month, lag(end_month) OVER (PARTITION BY pc ORDER BY start_month,end_month) previous_end
          FROM periods
        )
        SELECT 1 FROM history WHERE previous_end >= start_month LIMIT 1
    """).fetchone()
    require(not overlap, "directory_lifetime_overlap", "Directory lifetimes overlap or conflict.",
            "Review source histories before materializing.")
    cutoff = lock["as_of"].replace("-", "")[:6]
    selected = stream(conn, """
        WITH parents AS (
          SELECT entry->>'postcode_norm' pc, array_agg(parent) parents
          FROM pg_temp.v4_history GROUP BY entry->>'postcode_norm'
        ), selected AS (
          SELECT DISTINCT ON (entry->>'postcode_norm') entry->>'postcode_norm' pc, entry,
            CASE WHEN nullif(entry->>'terminated_ym','') <= %s THEN 'terminated' ELSE 'active' END status
          FROM pg_temp.v4_history WHERE coalesce(entry->>'introduced_ym','000001') <= %s
          ORDER BY entry->>'postcode_norm', entry->>'introduced_ym' DESC NULLS LAST
        )
        SELECT * FROM selected JOIN parents USING (pc) ORDER BY pc COLLATE "C"
    """, (cutoff, cutoff))
    evidence.parents = [tables["evidence"]]
    for group in batched(selected, 500):
        evidence.load_grants(parent for row in group for parent in row["parents"])
        values = []
        for row in group:
            claim = evidence.derived("directory_history/1", [("directory", p) for p in row["parents"]],
                {"postcode_norm": row["pc"], "status": row["status"], "as_of": lock["as_of"]})
            values.append({**template, **row["entry"], "status": row["status"], "evidence_ids": [claim]})
        insert(conn, tables, "directory_base", values)
        evidence.flush(conn, tables)
    conn.execute("DROP TABLE pg_temp.v4_history")
