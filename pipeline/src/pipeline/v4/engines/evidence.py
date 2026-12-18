"""Postcode-wide denominators and exclusion-aware property support in SQL."""
from psycopg import sql
from .common import Evidence, insert, query, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    directory = table(parents["D"]["directory_base"])
    assignments = table(parents["U"]["property_postcode"])
    links = table(parents["U"]["property_street"])
    names = table(parents["N"]["street_name"])
    joined = query(conn, sql.SQL("""
      WITH names AS (
        SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) name_count,
        jsonb_agg(jsonb_build_object('name_key',name_key,'display_name',display_name,'evidence_id',evidence_id)
          ORDER BY name_key COLLATE "C",display_name COLLATE "C",evidence_id)
          FILTER(WHERE (quality->>'eligible_name')::boolean) name_rows,
        jsonb_agg(evidence_id ORDER BY evidence_id) name_evidence FROM {} GROUP BY usrn)
      SELECT p.postcode_norm,p.uprn,p.eligible postcode_eligible,p.reason_codes postcode_reasons,p.evidence_ids postcode_evidence,
        l.usrn,l.eligible link_eligible,l.reason_codes link_reasons,l.evidence_ids link_evidence,
        n.name_count,n.name_rows,n.name_evidence
      FROM {} p LEFT JOIN {} l USING(uprn) LEFT JOIN names n USING(usrn)
      ORDER BY p.postcode_norm COLLATE "C",p.uprn,l.usrn
    """).format(names, assignments, links))
    # SQL counts every assignment before any missing/conflicting-name exclusion.
    summaries = query(conn, sql.SQL("""
      WITH name_counts AS (SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) count
        FROM {} GROUP BY usrn), votes AS (
        SELECT p.postcode_norm,p.uprn,l.usrn FROM {} p JOIN {} l USING(uprn) JOIN name_counts n USING(usrn)
        WHERE p.eligible AND l.eligible AND n.count=1 AND EXISTS(SELECT 1 FROM {} d WHERE d.postcode_norm=p.postcode_norm AND d.status='active')), totals AS (
        SELECT postcode_norm,count(DISTINCT uprn) total FROM {} GROUP BY postcode_norm),
      named AS(SELECT postcode_norm,count(DISTINCT uprn) named FROM votes GROUP BY postcode_norm)
      SELECT d.*,coalesce(t.total,0) property_total,coalesce(n.named,0) named_total
      FROM {} d LEFT JOIN totals t USING(postcode_norm) LEFT JOIN named n USING(postcode_norm)
      ORDER BY d.postcode_norm COLLATE "C"
    """).format(names,assignments,links,directory,assignments,directory))
    supports = query(conn, sql.SQL("""
      WITH names AS (SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) count FROM {} GROUP BY usrn)
      SELECT p.postcode_norm,l.usrn,count(DISTINCT p.uprn) property_count,
        jsonb_agg(DISTINCT p.uprn ORDER BY p.uprn) uprns
      FROM {} p JOIN {} l USING(uprn) JOIN names n USING(usrn) JOIN {} d USING(postcode_norm)
      WHERE p.eligible AND l.eligible AND n.count=1 AND d.status='active' GROUP BY p.postcode_norm,l.usrn
      ORDER BY p.postcode_norm COLLATE "C",l.usrn
    """).format(names,assignments,links,directory))
    summary_by_pc = {row["postcode_norm"]: row for row in summaries}
    for summary in summaries:
        pc = summary["postcode_norm"]
        edges = [("directory", identifier) for identifier in summary["evidence_ids"]]
        reasons = {"temporal_uncertain"} if summary["territory"] == "SPECIAL" else set()
        if summary["status"] != "active":
            reasons.add("temporal_mismatch")
        pc_rows = [row for row in joined if row["postcode_norm"] == pc]
        for row in pc_rows:
            edges += [("property_assignment", identifier) for identifier in row["postcode_evidence"]]
            edges += [("street_link", identifier) for identifier in row["link_evidence"] or []]
            edges += [("street_name", identifier) for identifier in row["name_evidence"] or []]
            reasons.update(row["postcode_reasons"])
            reasons.update(row["link_reasons"] or [])
            if row["usrn"] is None:
                reasons.add("no_current_street_link")
            elif not row["name_count"]:
                reasons.add("no_eligible_name")
            elif row["name_count"] > 1:
                reasons.add("conflicting_names")
        if not pc_rows:
            reasons.add("no_property")
        complete = lock["scope"]["complete"]
        if not complete:
            reasons.add("evidence_incomplete")
        identifier = evidence.derived("postcode_property_summary/1", edges,
            {"postcode_norm": pc, "property_total": summary["property_total"], "named_property_total": summary["named_total"],
             "unresolved_property_total": summary["property_total"] - summary["named_total"], "reason_codes": sorted(reasons)})
        insert(conn,tables,"postcode_evidence",[{"postcode_norm":pc,"directory_status":summary["status"],"non_geographic":None,
            "confirmed_streetless":None,"street_mode":"property" if summary["territory"] in ("ENG","WLS","SCT") else "status_only",
            "evidence_complete":complete,"property_total":summary["property_total"],"named_property_total":summary["named_total"],
            "unresolved_property_total":summary["property_total"]-summary["named_total"],"reason_codes":sorted(reasons),"evidence_ids":[identifier]}])
        influence=[]
        for role,parent in set(edges):
            source = evidence.known[parent]
            excluded = role != "directory" and (summary["status"] != "active" or any(
                row["usrn"] is None or not row["postcode_eligible"] or not row["link_eligible"] or row["name_count"] != 1
                for row in pc_rows if parent in row["postcode_evidence"] + (row["link_evidence"] or []) + (row["name_evidence"] or [])))
            influence.append({"subject_kind":"postcode","subject_id":pc,"evidence_id":parent,"purpose":"derivation",
                              "decision":"excluded" if excluded else "included","reason_codes":sorted(reasons) if excluded else []})
        # One role may lead to the same subject/parent; the identity is the edge.
        insert(conn,tables,"influence",list({(row["subject_id"],row["evidence_id"]):row for row in influence}.values()))
    for support in supports:
        pc, usrn = support["postcode_norm"],support["usrn"]
        relevant=[row for row in joined if row["postcode_norm"]==pc and row["usrn"]==usrn and row["postcode_eligible"] and row["link_eligible"] and row["name_count"]==1]
        edges=[(role,parent) for row in relevant for role,field in (("property_assignment","postcode_evidence"),("street_link","link_evidence"),("street_name","name_evidence")) for parent in row[field] or []]
        name_rows=[name for row in relevant for name in row["name_rows"]]
        chosen=min(name_rows,key=lambda row:(row["name_key"].encode(),row["display_name"].encode(),row["evidence_id"]))
        claim=evidence.derived("eligible_property_support/1",edges,{"postcode_norm":pc,"usrn":usrn,"uprns":support["uprns"],
            "name_key":chosen["name_key"],"display_name":chosen["display_name"],"aliases":sorted({row["display_name"] for row in name_rows})})
        summary=summary_by_pc[pc]
        insert(conn,tables,"support",[{"postcode_norm":pc,"usrn":usrn,"property_count":support["property_count"],
            "property_total":summary["property_total"],"unresolved_count":summary["property_total"]-summary["named_total"],"evidence_ids":[claim]}])
    evidence.flush(conn,tables)
