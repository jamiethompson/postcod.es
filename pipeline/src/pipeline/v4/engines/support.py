"""Deduplicate immutable property pairs while keeping every source parent."""
from itertools import batched

from psycopg import sql
from .common import Evidence, insert, sources, stream, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    staging = {role: ("pg_temp", "v4_raw_" + role) for role in ("property_postcode", "property_street")}
    for role, ref in staging.items():
        conn.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP").format(
            sql.Identifier(ref[1]), table(tables[role])))
    for batch in batched(sources(conn, parents, {"nsul", "lids_11"}), 500):
        pairs = {role: [] for role in staging}
        for row in batch:
            typed = row["fields"]["typed"]
            source = evidence.source(row)
            if "postcode_norm" in typed and typed["postcode_norm"] is None:
                evidence.derived("property_unassigned/1", [("assignment", source)],
                    {"uprn": typed["uprn"], "postcode_missing_reason": typed["postcode_missing_reason"]})
                continue
            role, field = ("property_postcode", "postcode_norm") if "postcode_norm" in typed else ("property_street", "usrn")
            pairs[role].append({"uprn": typed["uprn"], field: typed[field], "eligible": True,
                                "reason_codes": [], "evidence_ids": [source]})
        for role, values in pairs.items():
            if values:
                insert(conn, staging, role, values)
        evidence.flush(conn, tables)

    # Aggregate all members together. The grant lookup uses the indexed source
    # claims already written in this transaction, including earlier batches.
    evidence.parents = [tables["evidence"]]
    for role, field, parent_role in (("property_postcode", "postcode_norm", "assignment"),
                                      ("property_street", "usrn", "street_link")):
        pairs = stream(conn, sql.SQL("""
            WITH pairs AS (
              SELECT uprn,{key},array_agg(evidence_ids->>0) parents
              FROM {raw} GROUP BY uprn,{key})
            SELECT *, count(*) OVER (PARTITION BY uprn) pair_count FROM pairs ORDER BY uprn,{key}
        """).format(key=sql.Identifier(field), raw=table(staging[role])))
        for group in batched(pairs, 500):
            evidence.load_grants(parent for pair in group for parent in pair["parents"])
            values = []
            for pair in group:
                reasons = ["multiple_current_usrns"] if role == "property_street" and pair["pair_count"] > 1 else []
                facts = {"uprn": pair["uprn"], field: pair[field], "reason_codes": reasons}
                claim = evidence.derived(role + "_pair/1", [(parent_role, p) for p in pair["parents"]], facts)
                values.append({**facts, "eligible": not reasons, "evidence_ids": [claim]})
            insert(conn, tables, role, values)
            evidence.flush(conn, tables)
        conn.execute(sql.SQL("DROP TABLE {}").format(table(staging[role])))
