"""Lookup rows and the products actually consulted by each decision."""
from itertools import batched

from psycopg import sql
from psycopg.types.json import Jsonb

from ..canonical import canonical_digest, fixed_decimal
from ..candidate import coverage_digest
from ..capabilities import fixture_capabilities
from ..lineage import evidence_id, lineage_record_id
from ..errors import require
from .common import rows
from .common import append_output, flush_outputs, insert, postcode_groups, stream, table


def lineage_rows(conn, lock, parents):
    evidence, edges, influences = {}, {}, {}
    for outputs in parents.values():
        for relation, target in (("evidence",evidence),("parent",edges),("influence",influences)):
            if relation not in outputs:
                continue
            for row in rows(conn,outputs[relation]):
                key=canonical_digest(row) if relation!="evidence" else row["evidence_id"]
                require(key not in target or target[key]==row,"lineage_mismatch","Provenance rows conflict.","Rebuild the affected closure.",4)
                target[key]=row
    grants={item["input_id"]:canonical_digest(next(grant for grant in lock["grants"] if grant["id"]==item["grant_id"])) for item in lock["inputs"]}
    visited,visiting=set(),set()
    expected_edges={}
    def visit(identifier):
        require(identifier in evidence,"lineage_mismatch","An evidence parent is unavailable.","Rebuild the complete provenance closure.",4)
        if identifier in visited: return
        require(identifier not in visiting,"lineage_mismatch","The provenance graph contains a cycle.","Rebuild the complete provenance closure.",4)
        visiting.add(identifier)
        row=evidence[identifier]
        require(evidence_id({"schema":"v4.evidence/1",**{key:value for key,value in row.items() if key!="evidence_id"}})==identifier,
                "lineage_mismatch","An evidence digest differs from its contents.","Rebuild the affected closure.",4)
        if row["input_id"] is not None:
            require(row["input_id"] in grants and row["grant_digests"]==[grants[row["input_id"]]],"grant_scope_mismatch",
                    "Source provenance lacks its exact locked grant.","Review the source grant and rebuild.",3)
        else:
            for parent in row["parents"]:
                visit(parent["parent_evidence_id"])
                edge={"evidence_id":identifier,**parent}
                expected_edges[canonical_digest(edge)]=edge
            expected=sorted({grant for parent in row["parents"] for grant in evidence[parent["parent_evidence_id"]]["grant_digests"]})
            require(row["grant_digests"]==expected,"lineage_mismatch","Derived grants differ from the lawful parent union.","Rebuild the affected closure.",4)
        visiting.remove(identifier); visited.add(identifier)
    for identifier in evidence: visit(identifier)
    require(edges==expected_edges,"lineage_mismatch","Parent edges differ from evidence claims.","Rebuild the complete provenance closure.",4)
    result=[]
    def append(**values):
        record={"kind":None,"subject_kind":None,"subject_id":None,"parent_ids":[],"parent_role":None,"purpose":None,
                "input_id":None,"source_record":None,"method":None,"grant_digests":[],"decision":None,"reason_codes":[],"facts":{}}
        record.update(values)
        result.append({"record_id":lineage_record_id(record),**record})
    for identifier,row in evidence.items():
        append(kind="evidence",subject_kind="evidence",subject_id=identifier,parent_ids=sorted({parent["parent_evidence_id"] for parent in row["parents"]}),
               **{field:row[field] for field in ("input_id","source_record","method","grant_digests","facts")})
    for row in edges.values():
        append(kind="parent",subject_kind="evidence",subject_id=row["evidence_id"],parent_ids=[row["parent_evidence_id"]],parent_role=row["role"])
    for row in influences.values():
        require(row["evidence_id"] in evidence,"lineage_mismatch","An influence points outside the evidence closure.","Rebuild the affected closure.",4)
        append(kind="influence",subject_kind=row["subject_kind"],subject_id=row["subject_id"],parent_ids=[row["evidence_id"]],
               purpose=row["purpose"],decision=row["decision"],reason_codes=row["reason_codes"])
    return result


def lookup_rows(conn, parents, lineage, products):
    # Propagate each product once per evidence identity, including through
    # diamonds in the parent graph. Do not walk every path for every postcode.
    directory = table(parents["D"]["directory_base"])
    summary = table(parents["E"]["postcode_evidence"])
    ranked = table(parents["R"]["ranked"])
    decisions = table(parents["R"]["postcode_decision"])
    statement = sql.SQL("""
        WITH RECURSIVE consulted(id,product) AS (
          SELECT l.subject_id, p.value FROM {lineage} l
          JOIN jsonb_each_text(%s) p ON p.key=l.input_id WHERE l.kind='evidence'
          UNION
          SELECT l.subject_id, c.product FROM {lineage} l
          JOIN consulted c ON c.id=l.parent_ids->>0 WHERE l.kind='parent'
        ), roots AS (
          SELECT postcode_norm, jsonb_array_elements_text(evidence_ids) id FROM {directory}
          UNION ALL
          SELECT postcode_norm, jsonb_array_elements_text(evidence_ids) FROM {summary}
          UNION ALL
          SELECT postcode_norm, jsonb_array_elements_text(evidence_ids) FROM {ranked}
        ), used AS (
          SELECT postcode_norm, array_agg(DISTINCT product) products
          FROM roots JOIN consulted USING(id) GROUP BY postcode_norm
        )
        SELECT d.*, s.street_mode, u.products, r.street_enrichment_available,
               r.multi_street, r.street_state, r.decision, r.reason_codes
        FROM {directory} d JOIN {summary} s USING(postcode_norm)
        JOIN {decisions} r USING(postcode_norm) JOIN used u USING(postcode_norm)
        ORDER BY d.postcode_norm COLLATE "C"
    """).format(lineage=table(lineage), directory=directory, summary=summary, ranked=ranked, decisions=decisions)
    directory_rows = stream(conn, statement, [Jsonb(products)])
    ranked_rows = stream(conn, sql.SQL('SELECT * FROM {} ORDER BY postcode_norm COLLATE "C", rank').format(ranked))
    yield from postcode_groups(directory_rows, ranked_rows)


def materialize(conn, *, node, lock, root, tables, parents):
    for batch in batched(lineage_rows(conn, lock, parents), 500):
        insert(conn, tables, "lineage", batch)
    capabilities = fixture_capabilities(lock, coverage_evidence_digest=coverage_digest(conn, tables["lineage"]))
    insert(conn, tables, "capabilities", capabilities["domains"])
    batches = {}
    input_products = {item["input_id"]: item["envelope"]["product"] for item in lock["inputs"]}
    property_sources = set(input_products.values()) & {"nsul", "lids_11", "os_open_usrn", "lids_10", "os_open_names"}
    for directory, candidates in lookup_rows(conn, parents, tables["lineage"], input_products):
        pc = directory["postcode_norm"]
        directory.pop("evidence_ids")
        consulted = set(directory.pop("products"))
        mode = directory.pop("street_mode")
        if directory["status"] == "active" and mode == "property":
            # A negative result depends on the complete permitted inputs too.
            consulted.update(property_sources)
        compact=[]
        for row in candidates:
            usrn=row["usrns"][0] if len(row["usrns"])==1 else None
            compact.append({"rank":row["rank"],"name":row["display_name"],"usrn":str(usrn) if usrn is not None else None,
                            "confidence":row["confidence"],"support_share":fixed_decimal(str(row["support_share"]),4)})
            append_output(conn,tables,batches,"street",{"postcode_norm":pc,"postcode":directory["postcode"],"rank":row["rank"],"candidate_id":row["candidate_id"],
                "street_name":row["display_name"],"usrn":usrn,**{field:row[field] for field in
                ("confidence","frequency_score","support_share","property_count","independent_site_count","evidence_class","reason_codes")}})
        append_output(conn, tables, batches, "directory",
                      {**directory, "streets_json": compact, "sources": sorted(consulted)})
    flush_outputs(conn,tables,batches)
    notices=[]
    for grant in lock["grants"]:
        digest=canonical_digest(grant)
        for product in grant["products"]:
            notices.append({"notice_id":canonical_digest({"grant_digest":digest,"product":product}),"product":product,"grant_digest":digest,
                    "terms_uri":grant["terms_uri"],"notice_text":grant["attribution"],"copyright_years":[]})
    insert(conn,tables,"notices",notices)
