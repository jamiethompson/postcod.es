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
    # Number links before the join so the sort never carries a copy of the
    # entire property history per link. Unknown assignments still affect the
    # counts and history above, but have no directory result to write here.
    joined = query(conn, sql.SQL("""
      WITH {}, numbered_links AS (
        SELECT l.*,row_number() OVER (PARTITION BY uprn ORDER BY usrn) link_number
        FROM {} l)
      SELECT p.postcode_norm,p.uprn,p.current_eligible postcode_eligible,p.current_reasons postcode_reasons,p.evidence_ids postcode_evidence,
        p.current_count,p.unresolved_assignment,
        CASE WHEN coalesce(l.link_number,1)=1 THEN p.assignment_context ELSE '[]'::jsonb END assignment_context,
        l.usrn,l.eligible link_eligible,l.reason_codes link_reasons,l.evidence_ids link_evidence
      FROM assignments p LEFT JOIN numbered_links l USING(uprn)
      WHERE p.assignment_status IS NOT NULL
      ORDER BY p.postcode_norm COLLATE "C",p.uprn,l.usrn
    """).format(assignment_cte,links))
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
    # Group the two sides before joining. A postcode with P properties
    # on one USRN and N names needs P assignments and N name references,
    # never P copies of the N names. Keep streets with no eligible vote:
    # they still supply reasons, parent edges and excluded influences.
    streets = query(conn, sql.SQL("""
      WITH {}, properties AS (
        SELECT p.postcode_norm,l.usrn,
          jsonb_agg(DISTINCT p.uprn ORDER BY p.uprn)
            FILTER (WHERE p.current_eligible AND l.eligible AND p.assignment_status='active') uprns
        FROM assignments p JOIN {} l USING(uprn)
        WHERE p.assignment_status IS NOT NULL
        GROUP BY p.postcode_norm,l.usrn
      ), names AS (
        SELECT usrn,count(DISTINCT name_key) FILTER(WHERE (quality->>'eligible_name')::boolean) name_count,
          max(quality->>'paired_name_key') paired_name_key,
          jsonb_agg(jsonb_build_object('name_key',name_key,'display_name',display_name,
            'language',CASE WHEN NOT (quality ? 'contemporary_fixture') THEN language END,'evidence_id',evidence_id)
            ORDER BY name_key COLLATE "C",display_name COLLATE "C",evidence_id)
            FILTER(WHERE (quality->>'eligible_name')::boolean) name_rows,
          jsonb_agg(evidence_id ORDER BY evidence_id) name_evidence
        FROM {} GROUP BY usrn
      )
      SELECT p.postcode_norm,p.usrn,p.uprns,n.name_count,n.paired_name_key,n.name_rows,n.name_evidence
      FROM properties p LEFT JOIN names n USING(usrn)
      ORDER BY p.postcode_norm COLLATE "C",p.usrn
    """).format(assignment_cte,links,names))
    # Synthetic fixture labels carry no supplied language. Native unknowns
    # retain the explicit und tag and can be requested like any other tag.
    languages = lock["config"]["N"]["parameters"]["languages"]
    language_order = {language: index for index, language in enumerate(languages, start=1)}
    batches = {}
    for group in grouped_batches(postcode_groups(summaries, joined, streets)):
        evidence.load_grants(parent_ids(group))
        for summary, pc_rows, street_rows in group:
            write_postcode(conn, tables, lock, evidence, batches, summary, pc_rows, street_rows, language_order)
        evidence.flush(conn, tables)
    flush_outputs(conn, tables, batches)


def parent_ids(group):
    for summary, assignments, streets in group:
        yield from summary["evidence_ids"]
        for street in streets:
            yield from street["name_evidence"] or ()
        for row in assignments:
            yield from row["postcode_evidence"]
            yield from row["link_evidence"] or ()
            for context in row["assignment_context"]:
                yield from context["assignment_evidence"]
                yield from context["directory_evidence"]


def write_postcode(conn, tables, lock, evidence, batches, summary, pc_rows, street_rows, language_order):
    pc = summary["postcode_norm"]
    edges = [("directory", identifier) for identifier in summary["evidence_ids"]]
    reasons = {"temporal_uncertain"} if summary["territory"] == "SPECIAL" else set()
    if summary["status"] != "active":
        reasons.add("temporal_mismatch")
    eligible_by_street = defaultdict(list)
    exclusion_reasons = defaultdict(set)
    excluded_street_reasons = defaultdict(set)
    name_counts = {street["usrn"]: street["name_count"] for street in street_rows}
    # SQL sends a property's history on its first link only. Keep it once here
    # so an eligible later link retains the same complete historical parents.
    history_by_uprn = {}
    for row in pc_rows:
        if row["assignment_context"]:
            history_by_uprn[row["uprn"]] = row["assignment_context"]
        usrn = row["usrn"]
        row_reasons = set(row["postcode_reasons"]) | set(row["link_reasons"] or ())
        if row["current_count"] > 1 and row["unresolved_assignment"]:
            row_reasons.add("temporal_uncertain")
        if usrn is None:
            row_reasons.add("no_current_street_link")
        elif not name_counts[usrn]:
            row_reasons.add("no_eligible_name")
        elif name_counts[usrn] > 1:
            row_reasons.add("conflicting_names")
        if usrn is None or not row["postcode_eligible"] or not row["link_eligible"] or name_counts[usrn] != 1:
            for parent in (*row["postcode_evidence"], *(row["link_evidence"] or ())):
                exclusion_reasons[parent].update(row_reasons)
            excluded_street_reasons[usrn].update(row_reasons)
        else:
            eligible_by_street[usrn].append(row)
        edges.extend(("property_assignment", parent) for parent in row["postcode_evidence"])
        edges.extend(("street_link", parent) for parent in row["link_evidence"] or ())
        reasons.update(row_reasons)
    for history in history_by_uprn.values():
        for context in history:
            edges.extend(("assignment_history", parent) for parent in context["assignment_evidence"])
            edges.extend(("directory_history", parent) for parent in context["directory_evidence"])
    for street in street_rows:
        name_evidence = street["name_evidence"] or ()
        edges.extend(("street_name", parent) for parent in name_evidence)
        if street["usrn"] in excluded_street_reasons:
            for parent in name_evidence:
                exclusion_reasons[parent].update(excluded_street_reasons[street["usrn"]])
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
    directory_parents = set(summary["evidence_ids"])
    for parent in sorted({identifier for _, identifier in edges}):
        # Direct directory facts remain included; any invalid direct use
        # excludes other parents, including parents with another valid use.
        excluded = parent not in directory_parents and (
            summary["status"] != "active" or parent in exclusion_reasons)
        parent_reasons = set(exclusion_reasons.get(parent, ()))
        if summary["status"] != "active":
            parent_reasons.add("temporal_mismatch")
        append_output(conn,tables,batches,"influence",{"subject_kind":"postcode","subject_id":pc,"evidence_id":parent,"purpose":"derivation",
                          "decision":"excluded" if excluded else "included","reason_codes":sorted(parent_reasons) if excluded else []})
    for street in street_rows:
        # At most one nonconflicting pair can survive name selection for a USRN.
        if not street["uprns"] or street["name_count"] != 1:
            continue
        usrn = street["usrn"]
        relevant = eligible_by_street[usrn]
        edges = [("street_name", parent) for parent in street["name_evidence"]]
        edges.extend((role, parent) for row in relevant for role, field in
                     (("property_assignment", "postcode_evidence"), ("street_link", "link_evidence"))
                     for parent in row[field] or ())
        for row in relevant:
            for context in history_by_uprn.get(row["uprn"], ()):
                edges += [("assignment_history", parent) for parent in context["assignment_evidence"]]
                edges += [("directory_history", parent) for parent in context["directory_evidence"]]
        name_rows = street["name_rows"]
        fallback = len(language_order) + 1
        chosen = min(name_rows, key=lambda row: (
            language_order.get(row["language"], fallback), row["display_name"].encode(), row["evidence_id"]))
        facts = {"postcode_norm": pc, "usrn": usrn, "uprns": street["uprns"],
                 "name_key": chosen["name_key"], "display_name": chosen["display_name"],
                 "aliases": sorted({row["display_name"] for row in name_rows})}
        if street.get("paired_name_key") is not None:
            facts["paired_name_key"] = street["paired_name_key"]
        if chosen["language"] is not None:
            facts["language"] = chosen["language"]
            facts["language_priority"] = language_order.get(chosen["language"], fallback)
        claim = evidence.derived("eligible_property_support/1", edges, facts)
        append_output(conn,tables,batches,"support",{"postcode_norm":pc,"usrn":usrn,"property_count":len(street["uprns"]),
            "property_total":summary["property_total"],"unresolved_count":summary["property_total"]-summary["named_total"],"evidence_ids":[claim]})
