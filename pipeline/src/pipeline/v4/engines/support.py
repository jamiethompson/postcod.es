"""Deduplicate immutable property pairs; directory-aware eligibility belongs to E."""
from psycopg import sql
from .common import Evidence, insert, query, sources, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    raw_pairs = {"property_postcode": [], "property_street": []}
    for row in sources(conn, parents, {"nsul", "lids_11"}):
        typed = row["fields"]["typed"]
        relation = "property_postcode" if "postcode_norm" in typed else "property_street"
        source = evidence.source(row)
        if relation == "property_postcode" and typed["postcode_norm"] is None:
            evidence.derived("property_unassigned/1", [("assignment", source)],
                {"uprn": typed["uprn"], "postcode_missing_reason": typed["postcode_missing_reason"]})
            continue
        pair_fields = ("uprn", "postcode_norm") if relation == "property_postcode" else ("uprn", "usrn")
        raw_pairs[relation].append({**{field: typed[field] for field in pair_fields},
                                    "eligible": True, "reason_codes": [], "evidence_ids": [source]})
    # One field preparation and executemany call per relation, rather than a
    # descriptor decode and SQL call for each raw or deduplicated pair.
    for relation, values in raw_pairs.items():
        insert(conn, tables, relation, values)
    postcode_pairs = query(conn, sql.SQL("""
      SELECT uprn,postcode_norm,jsonb_agg(e.value ORDER BY e.value::text) evidence_ids
      FROM {} CROSS JOIN LATERAL jsonb_array_elements(evidence_ids) e(value)
      GROUP BY uprn,postcode_norm ORDER BY uprn,postcode_norm COLLATE "C"
    """).format(table(tables["property_postcode"])))
    conn.execute(sql.SQL("TRUNCATE {}").format(table(tables["property_postcode"])))
    postcode_values = []
    for row in postcode_pairs:
        claim = evidence.derived("property_postcode_pair/1",
            [("assignment", parent) for parent in row["evidence_ids"]],
            {"uprn": row["uprn"], "postcode_norm": row["postcode_norm"], "reason_codes": []})
        postcode_values.append({"uprn": row["uprn"], "postcode_norm": row["postcode_norm"],
                                "eligible": True, "reason_codes": [], "evidence_ids": [claim]})
    insert(conn, tables, "property_postcode", postcode_values)
    street_pairs = query(conn, sql.SQL("""
      WITH pairs AS (SELECT uprn,usrn,jsonb_agg(e.value ORDER BY e.value::text) evidence_ids
        FROM {} CROSS JOIN LATERAL jsonb_array_elements(evidence_ids) e(value) GROUP BY uprn,usrn)
      SELECT *,count(*) OVER(PARTITION BY uprn) street_count FROM pairs ORDER BY uprn,usrn
    """).format(table(tables["property_street"])))
    conn.execute(sql.SQL("TRUNCATE {}").format(table(tables["property_street"])))
    street_values = []
    for row in street_pairs:
        reasons = ["multiple_current_usrns"] if row["street_count"] > 1 else []
        claim = evidence.derived("property_street_pair/1",
            [("street_link", parent) for parent in row["evidence_ids"]],
            {"uprn": row["uprn"], "usrn": row["usrn"], "reason_codes": reasons})
        street_values.append({"uprn": row["uprn"], "usrn": row["usrn"], "eligible": not reasons,
                              "reason_codes": reasons, "evidence_ids": [claim]})
    insert(conn, tables, "property_street", street_values)
    evidence.flush(conn, tables)
