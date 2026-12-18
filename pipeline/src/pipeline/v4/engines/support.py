"""Deduplicate whole-property assignments and detect global ambiguity in SQL."""
from psycopg import sql
from .common import Evidence, insert, query, sources, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    for row in sources(conn, parents, {"nsul", "lids_11"}):
        typed = row["fields"]["typed"]
        relation = "property_postcode" if "postcode_norm" in typed else "property_street"
        insert(conn, tables, relation, [{**typed, "eligible": True, "reason_codes": [], "evidence_ids": [evidence.source(row)]}])
    postcode_pairs = query(conn, sql.SQL("""
      WITH pairs AS (SELECT uprn,postcode_norm,jsonb_agg(e.value ORDER BY e.value::text) evidence_ids
        FROM {} CROSS JOIN LATERAL jsonb_array_elements(evidence_ids) e(value)
        GROUP BY uprn,postcode_norm)
      SELECT *,count(*) OVER (PARTITION BY uprn) assignment_count FROM pairs
      ORDER BY uprn,postcode_norm COLLATE "C"
    """).format(table(tables["property_postcode"])))
    conn.execute(sql.SQL("TRUNCATE {}").format(table(tables["property_postcode"])))
    for row in postcode_pairs:
        reasons = ["multiple_current_postcodes"] if row["assignment_count"] > 1 else []
        claim = evidence.derived("property_postcode_pair/1", [("assignment", parent) for parent in row["evidence_ids"]],
            {"uprn": row["uprn"], "postcode_norm": row["postcode_norm"], "reason_codes": reasons})
        insert(conn, tables, "property_postcode", [{"uprn": row["uprn"], "postcode_norm": row["postcode_norm"],
              "eligible": not reasons, "reason_codes": reasons, "evidence_ids": [claim]}])
    street_pairs = query(conn, sql.SQL("""
      WITH pairs AS (SELECT uprn,usrn,jsonb_agg(e.value ORDER BY e.value::text) evidence_ids
        FROM {} CROSS JOIN LATERAL jsonb_array_elements(evidence_ids) e(value) GROUP BY uprn,usrn),
      counted AS (SELECT *,count(*) OVER(PARTITION BY uprn) street_count FROM pairs)
      SELECT *,EXISTS(SELECT 1 FROM {} p WHERE p.uprn=c.uprn AND NOT p.eligible) postcode_conflict
      FROM counted c ORDER BY uprn,usrn
    """).format(table(tables["property_street"]), table(tables["property_postcode"])))
    conn.execute(sql.SQL("TRUNCATE {}").format(table(tables["property_street"])))
    for row in street_pairs:
        reasons = sorted((["multiple_current_usrns"] if row["street_count"] > 1 else []) +
                         (["multiple_current_postcodes"] if row["postcode_conflict"] else []))
        parent_pairs = [("street_link", parent) for parent in row["evidence_ids"]]
        if row["postcode_conflict"]:
            parent_pairs += [("assignment", parent) for pair in postcode_pairs if pair["uprn"] == row["uprn"] for parent in pair["evidence_ids"]]
        claim = evidence.derived("property_street_pair/1", parent_pairs,
                 {"uprn": row["uprn"], "usrn": row["usrn"], "reason_codes": reasons})
        insert(conn, tables, "property_street", [{"uprn": row["uprn"], "usrn": row["usrn"], "eligible": not reasons,
              "reason_codes": reasons, "evidence_ids": [claim]}])
    evidence.flush(conn, tables)
