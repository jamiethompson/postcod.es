"""SQL set-union votes, deterministic integer shares and closed decision states."""
from psycopg import sql
from ..identity import identity_digest
from .common import append_output, flush_outputs, postcode_groups, stream as query, table


def decide(summary, candidate_count, multiple_ids=False):
    """The sole material decision rule; spatial QA never supplies a candidate."""
    internal=set(summary["reason_codes"])
    material=bool(internal & {"multiple_current_postcodes","multiple_current_usrns","conflicting_names","independent_contradiction"})
    temporal=bool(internal & {"temporal_uncertain"})
    reasons=[]
    available=summary["street_mode"]=="property" and summary["evidence_complete"] and summary["directory_status"]=="active"
    if summary["directory_status"]=="terminated": state,decision,reasons="not_applicable","manual",["retired"]
    elif summary["non_geographic"] is True: state,decision,reasons="not_applicable","manual",["non_geographic"]
    elif summary["confirmed_streetless"] is True: state,decision,reasons="not_applicable","manual",["no_named_street"]
    elif summary["street_mode"]!="property": state,decision,reasons="unavailable","manual",["status_only"] + (["review_required"] if "temporal_uncertain" in internal else [])
    elif not summary["evidence_complete"]: state,decision,reasons="unavailable","manual",["incomplete_coverage"]
    elif not candidate_count: state,decision,reasons="insufficient","manual",["insufficient_evidence"]
    elif candidate_count>1 or material or temporal or multiple_ids: state,decision="ambiguous","offer"
    else:
        state,decision="suggested","offer"
        if summary["named_property_total"]<summary["property_total"]: reasons.append("insufficient_evidence")
    if available:
        if candidate_count>1: reasons.append("multiple_streets")
        if material: reasons.append("conflicting_evidence")
        if multiple_ids: reasons.append("multiple_ids")
        if temporal: reasons.append("review_required")
    return {"street_state":state,"decision":decision,"street_enrichment_available":available,
            "multi_street":candidate_count>1 and available,"reason_codes":sorted(set(reasons))}


def materialize(conn, *, node, lock, root, tables, parents):
    # Equivalence is local to the postcode. An explicit pair keeps both keys.
    # A single label may join exactly one attested pair, never bridge two.
    # Compare supports before expanding their property IDs.
    candidates=query(conn,sql.SQL("""
      WITH support AS (
        SELECT s.postcode_norm,s.usrn,e.evidence_id,e.facts->>'name_key' name_key,
          e.facts->>'paired_name_key' paired_name_key,
          (e.facts->>'language_priority')::integer language_priority,
          e.facts->>'display_name' display_name,e.facts->'uprns' uprns
        FROM {} s CROSS JOIN LATERAL jsonb_array_elements_text(s.evidence_ids) id(value)
        JOIN {} e ON e.evidence_id=id.value),
      unique_pairs AS (
        SELECT postcode_norm,label,min(name_key) name_key,min(paired_name_key) paired_name_key
        FROM support CROSS JOIN LATERAL (VALUES (name_key),(paired_name_key)) labels(label)
        WHERE paired_name_key IS NOT NULL
        GROUP BY postcode_norm,label
        HAVING count(DISTINCT (name_key,paired_name_key))=1),
      compatible AS (
        SELECT s.postcode_norm,s.usrn,s.evidence_id,s.display_name,s.language_priority,s.uprns,
          coalesce(p.name_key,s.name_key) name_key,
          coalesce(p.paired_name_key,s.paired_name_key) paired_name_key
        FROM support s LEFT JOIN unique_pairs p ON s.paired_name_key IS NULL
          AND s.postcode_norm=p.postcode_norm AND s.name_key=p.label),
      preferred AS (
        SELECT *,first_value(display_name) OVER (
          PARTITION BY postcode_norm,name_key,paired_name_key
          ORDER BY language_priority NULLS LAST,display_name COLLATE "C",evidence_id) preferred_name
        FROM compatible),
      grouped AS(SELECT postcode_norm,name_key,preferred_name display_name,count(DISTINCT u.value::bigint) property_count,
        jsonb_agg(DISTINCT usrn ORDER BY usrn) usrns,jsonb_agg(DISTINCT evidence_id ORDER BY evidence_id) evidence_ids,
        jsonb_agg(DISTINCT display_name ORDER BY display_name) aliases
        FROM preferred CROSS JOIN LATERAL jsonb_array_elements_text(uprns) u(value)
        GROUP BY postcode_norm,name_key,paired_name_key,preferred_name), ranked AS (
        SELECT *,row_number() OVER(PARTITION BY postcode_norm ORDER BY property_count DESC,name_key COLLATE "C",(usrns->>0)::bigint) rank,
          sum(property_count) OVER(PARTITION BY postcode_norm) total FROM grouped),
      shares AS(SELECT *,floor(property_count*10000::numeric/total)::bigint units,
        mod(property_count*10000::numeric,total) remainder FROM ranked), residual AS(
        SELECT *,10000-sum(units) OVER(PARTITION BY postcode_norm) remaining,
          row_number() OVER(PARTITION BY postcode_norm ORDER BY remainder DESC,rank) remainder_rank FROM shares)
      SELECT *,((units+CASE WHEN remainder_rank<=remaining THEN 1 ELSE 0 END)/10000::numeric)::numeric(38,4) support_share
      FROM residual ORDER BY postcode_norm COLLATE "C",rank
    """).format(table(parents["E"]["support"]),table(parents["E"]["evidence"])))
    summaries=query(conn,sql.SQL('SELECT * FROM {} ORDER BY postcode_norm COLLATE "C"').format(table(parents["E"]["postcode_evidence"])))
    batches = {}
    for summary, matched in postcode_groups(summaries, candidates):
        if summary["directory_status"]!="active" or summary["street_mode"]!="property" or not summary["evidence_complete"]:
            matched=[]
        decision=decide(summary,len(matched),any(len(row["usrns"])>1 for row in matched))
        identifiers=[]
        for row in matched:
            identifier=identity_digest({"schema":"v4.candidate/1","postcode_norm":row["postcode_norm"],"evidence_class":"property",
                    "usrns":[str(value) for value in row["usrns"]],"name_key":row["name_key"]})
            identifiers.append(identifier)
            append_output(conn,tables,batches,"ranked",{"postcode_norm":row["postcode_norm"],"rank":row["rank"],"candidate_id":identifier,
                "name_key":row["name_key"],"display_name":row["display_name"],"usrns":row["usrns"],"aliases":row["aliases"],
                "evidence_class":"property","confidence":"medium","frequency_score":str(row["property_count"])+".0000",
                "support_share":row["support_share"],"property_count":row["property_count"],"independent_site_count":0,
                "decision":decision["decision"],"reason_codes":decision["reason_codes"],"evidence_ids":row["evidence_ids"]})
            for parent in row["evidence_ids"]:
                append_output(conn,tables,batches,"influence",{"subject_kind":"candidate","subject_id":identifier,"evidence_id":parent,
                     "purpose":"ranking","decision":"included","reason_codes":[]})
        append_output(conn,tables,batches,"postcode_decision",{"postcode_norm":summary["postcode_norm"],**decision,"candidate_ids":identifiers,
               **{field:summary[field] for field in ("property_total","named_property_total","unresolved_property_total")}})
    flush_outputs(conn,tables,batches)
