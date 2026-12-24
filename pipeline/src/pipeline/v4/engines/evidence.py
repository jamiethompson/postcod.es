"""Postcode-wide denominators and exclusion-aware property support in SQL."""
from collections import defaultdict

from psycopg import sql
from .common import Evidence, append_output, flush_outputs, grouped_batches, postcode_groups, stream as query, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    directory = table(parents["D"]["directory_base"])
    assignment_table = table(parents["U"]["property_postcode"])
    # Known retired assignments are history. Missing directory membership remains
    # unresolved and conservatively competes with a live assignment. This rule
    # is shared by all three SQL queries below and is never frozen into U.
    assignment_cte = sql.SQL("""
      assignment_history AS (
        SELECT p.*,d.status assignment_status,d.evidence_ids directory_evidence
        FROM {} p LEFT JOIN {} d USING(postcode_norm)),
      assignment_counts AS (
        SELECT uprn,count(*) FILTER(WHERE assignment_status IS DISTINCT FROM 'terminated') current_count,
          bool_or(assignment_status IS NULL) unresolved_assignment,
          jsonb_agg(jsonb_build_object('assignment_evidence',evidence_ids,
            'directory_evidence',coalesce(directory_evidence,'[]'::jsonb))) assignment_context
        FROM assignment_history GROUP BY uprn),
      assignments AS (
        SELECT p.*,p.eligible AND c.current_count<=1 current_eligible,
          CASE WHEN c.current_count>1 AND p.assignment_status IS DISTINCT FROM 'terminated'
            THEN p.reason_codes || '["multiple_current_postcodes"]'::jsonb ELSE p.reason_codes END current_reasons,
          c.current_count,c.unresolved_assignment,c.assignment_context
        FROM assignment_history p JOIN assignment_counts c USING(uprn))
    """).format(assignment_table,directory)
    links = table(parents["U"]["property_street"])
    names = table(parents["N"]["street_name"])
    joined = query(conn, sql.SQL("""
      WITH {}, names AS (
        SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) name_count,
        jsonb_agg(jsonb_build_object('name_key',name_key,'display_name',display_name,'evidence_id',evidence_id)
          ORDER BY name_key COLLATE "C",display_name COLLATE "C",evidence_id)
          FILTER(WHERE (quality->>'eligible_name')::boolean) name_rows,
        jsonb_agg(evidence_id ORDER BY evidence_id) name_evidence FROM {} GROUP BY usrn)
      SELECT p.postcode_norm,p.uprn,p.current_eligible postcode_eligible,p.current_reasons postcode_reasons,p.evidence_ids postcode_evidence,
        p.current_count,p.unresolved_assignment,p.assignment_context,
        l.usrn,l.eligible link_eligible,l.reason_codes link_reasons,l.evidence_ids link_evidence,
        n.name_count,n.name_rows,n.name_evidence
      FROM assignments p LEFT JOIN {} l USING(uprn) LEFT JOIN names n USING(usrn)
      ORDER BY p.postcode_norm COLLATE "C",p.uprn,l.usrn
    """).format(assignment_cte,names,links))
    # SQL counts every assignment before any missing/conflicting-name exclusion.
    summaries = query(conn, sql.SQL("""
      WITH {}, name_counts AS (SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) count
        FROM {} GROUP BY usrn), votes AS (
        SELECT p.postcode_norm,p.uprn,l.usrn FROM assignments p JOIN {} l USING(uprn) JOIN name_counts n USING(usrn)
        WHERE p.current_eligible AND l.eligible AND n.count=1 AND EXISTS(SELECT 1 FROM {} d WHERE d.postcode_norm=p.postcode_norm AND d.status='active')), totals AS (
        SELECT postcode_norm,count(DISTINCT uprn) total FROM assignments GROUP BY postcode_norm),
      named AS(SELECT postcode_norm,count(DISTINCT uprn) named FROM votes GROUP BY postcode_norm)
      SELECT d.*,coalesce(t.total,0) property_total,coalesce(n.named,0) named_total
      FROM {} d LEFT JOIN totals t USING(postcode_norm) LEFT JOIN named n USING(postcode_norm)
      ORDER BY d.postcode_norm COLLATE "C"
    """).format(assignment_cte,names,links,directory,directory))
    supports = query(conn, sql.SQL("""
      WITH {}, names AS (SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) count FROM {} GROUP BY usrn)
      SELECT p.postcode_norm,l.usrn,count(DISTINCT p.uprn) property_count,
        jsonb_agg(DISTINCT p.uprn ORDER BY p.uprn) uprns
      FROM assignments p JOIN {} l USING(uprn) JOIN names n USING(usrn) JOIN {} d USING(postcode_norm)
      WHERE p.current_eligible AND l.eligible AND n.count=1 AND d.status='active' GROUP BY p.postcode_norm,l.usrn
      ORDER BY p.postcode_norm COLLATE "C",l.usrn
    """).format(assignment_cte,names,links,directory))
    batches = {}
    for group in grouped_batches(postcode_groups(summaries, joined, supports)):
        evidence.load_grants(parent_ids(group))
        for summary, pc_rows, support_rows in group:
            write_postcode(conn, tables, lock, evidence, batches, summary, pc_rows, support_rows)
        evidence.flush(conn, tables)
    flush_outputs(conn, tables, batches)


def parent_ids(group):
    for summary, assignments, _ in group:
        yield from summary["evidence_ids"]
        for row in assignments:
            yield from row["postcode_evidence"]
            yield from row["link_evidence"] or ()
            yield from row["name_evidence"] or ()
            for context in row["assignment_context"]:
                yield from context["assignment_evidence"]
                yield from context["directory_evidence"]


def write_postcode(conn, tables, lock, evidence, batches, summary, pc_rows, support_rows):
    pc = summary["postcode_norm"]
    edges = [("directory", identifier) for identifier in summary["evidence_ids"]]
    reasons = {"temporal_uncertain"} if summary["territory"] == "SPECIAL" else set()
    if summary["status"] != "active":
        reasons.add("temporal_mismatch")
    eligible_by_street = defaultdict(list)
    excluded_parents = set()
    for row in pc_rows:
        if row["usrn"] is None or not row["postcode_eligible"] or not row["link_eligible"] or row["name_count"] != 1:
            excluded_parents.update(row["postcode_evidence"])
            excluded_parents.update(row["link_evidence"] or [])
            excluded_parents.update(row["name_evidence"] or [])
        else:
            eligible_by_street[row["usrn"]].append(row)
        edges += [("property_assignment", identifier) for identifier in row["postcode_evidence"]]
        edges += [("street_link", identifier) for identifier in row["link_evidence"] or []]
        edges += [("street_name", identifier) for identifier in row["name_evidence"] or []]
        reasons.update(row["postcode_reasons"])
        if row["current_count"] > 1 and row["unresolved_assignment"]:
            reasons.add("temporal_uncertain")
        for context in row["assignment_context"]:
            edges += [("assignment_history", parent) for parent in context["assignment_evidence"]]
            edges += [("directory_history", parent) for parent in context["directory_evidence"]]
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
    append_output(conn,tables,batches,"postcode_evidence",{"postcode_norm":pc,"directory_status":summary["status"],"non_geographic":None,
        "confirmed_streetless":None,"street_mode":"property" if summary["territory"] in ("ENG","WLS","SCT") else "status_only",
        "evidence_complete":complete,"property_total":summary["property_total"],"named_property_total":summary["named_total"],
        "unresolved_property_total":summary["property_total"]-summary["named_total"],"reason_codes":sorted(reasons),"evidence_ids":[identifier]})
    roles_by_parent = defaultdict(set)
    for role, parent in edges:
        roles_by_parent[parent].add(role)
    for parent in sorted(roles_by_parent):
        # Direct directory facts remain included; any invalid direct use
        # excludes other parents, including parents with another valid use.
        excluded = "directory" not in roles_by_parent[parent] and (
            summary["status"] != "active" or parent in excluded_parents)
        append_output(conn,tables,batches,"influence",{"subject_kind":"postcode","subject_id":pc,"evidence_id":parent,"purpose":"derivation",
                          "decision":"excluded" if excluded else "included","reason_codes":sorted(reasons) if excluded else []})
    for support in support_rows:
        pc, usrn = support["postcode_norm"],support["usrn"]
        relevant=eligible_by_street[usrn]
        edges=[(role,parent) for row in relevant for role,field in (("property_assignment","postcode_evidence"),("street_link","link_evidence"),("street_name","name_evidence")) for parent in row[field] or []]
        for row in relevant:
            for context in row["assignment_context"]:
                edges += [("assignment_history", parent) for parent in context["assignment_evidence"]]
                edges += [("directory_history", parent) for parent in context["directory_evidence"]]
        name_rows=[name for row in relevant for name in row["name_rows"]]
        chosen=min(name_rows,key=lambda row:(row["name_key"].encode(),row["display_name"].encode(),row["evidence_id"]))
        claim=evidence.derived("eligible_property_support/1",edges,{"postcode_norm":pc,"usrn":usrn,"uprns":support["uprns"],
            "name_key":chosen["name_key"],"display_name":chosen["display_name"],"aliases":sorted({row["display_name"] for row in name_rows})})
        append_output(conn,tables,batches,"support",{"postcode_norm":pc,"usrn":usrn,"property_count":support["property_count"],
            "property_total":summary["property_total"],"unresolved_count":summary["property_total"]-summary["named_total"],"evidence_ids":[claim]})
