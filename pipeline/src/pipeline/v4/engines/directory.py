"""Directory history membership, status and explicit coordinates in PostgreSQL."""
from collections import defaultdict

from psycopg.types.json import Jsonb
from ..errors import require
from ..relations import relation_schema
from .common import Evidence, insert, sources, query


def materialize(conn, *, node, lock, root, tables, parents):
    evidence=Evidence(conn,lock,parents)
    records=[]
    parents_by_postcode=defaultdict(list)
    template={field["name"]:None for field in relation_schema("directory_base")["fields"]}
    directory_fields=set(template)
    directory_fields-={'status','evidence_ids'}
    for row in sources(conn,parents,{"onspd"}):
        # Supplier-only facts remain in the immutable source evidence. They are
        # not directory columns or grounds for a conflict in projected facts.
        typed={key:value for key,value in row["fields"]["typed"].items() if key in directory_fields}
        identifier=evidence.source(row)
        records.append({**typed,"evidence_id":identifier})
        # Group before as-of selection so retired and future histories remain
        # lawful parents alongside duplicate observations.
        parents_by_postcode[typed["postcode_norm"]].append(("directory",identifier))
    cutoff=lock["as_of"].replace("-","")[:6]
    # Histories with identical semantic dates are one observation with multiple
    # lawful source parents. Different intersecting intervals are a hard failure.
    contradictory=query(conn,"""SELECT 1 FROM jsonb_array_elements(%s) r
      GROUP BY r->>'postcode_norm',r->>'introduced_ym',r->>'terminated_ym'
      HAVING count(DISTINCT (r-'evidence_id'))>1 LIMIT 1""",[Jsonb(records)])
    require(not contradictory,"directory_lifetime_overlap","Directory facts conflict within one lifetime.","Review source histories before materializing.")
    overlaps=query(conn,"""WITH r AS(SELECT DISTINCT postcode_norm,introduced_ym,terminated_ym FROM
      jsonb_to_recordset(%s) x(postcode_norm text,introduced_ym text,terminated_ym text))
      SELECT 1 FROM r a JOIN r b ON a.postcode_norm=b.postcode_norm
      AND (coalesce(a.introduced_ym,''),coalesce(a.terminated_ym,'999999')) < (coalesce(b.introduced_ym,''),coalesce(b.terminated_ym,'999999'))
      AND coalesce(a.introduced_ym,'000001')<=coalesce(b.terminated_ym,'999999')
      AND coalesce(b.introduced_ym,'000001')<=coalesce(a.terminated_ym,'999999') LIMIT 1""",[Jsonb(records)])
    require(not overlaps,"directory_lifetime_overlap","Directory lifetimes overlap.","Review source histories before materializing.")
    selected=query(conn,"""WITH r AS(SELECT value row,value->>'postcode_norm' postcode_norm,
      CASE WHEN nullif(value->>'terminated_ym','') IS NOT NULL AND value->>'terminated_ym'<=%s THEN 'terminated' ELSE 'active' END status
      FROM jsonb_array_elements(%s) value WHERE coalesce(value->>'introduced_ym','000001')<=%s),
      ranked AS(SELECT *,row_number() OVER(PARTITION BY postcode_norm ORDER BY (status='active') DESC,
        row->>'terminated_ym' DESC NULLS LAST,row->>'introduced_ym' DESC NULLS LAST,row::text COLLATE "C") rank FROM r)
      SELECT row,status FROM ranked WHERE rank=1 ORDER BY postcode_norm COLLATE "C"
      """,[cutoff,Jsonb(records),cutoff])
    batch=[]
    for selected_row in selected:
        chosen=selected_row["row"]
        pc=chosen["postcode_norm"]
        claim=evidence.derived("directory_history/1",parents_by_postcode[pc],
            {"postcode_norm":pc,"status":selected_row["status"],"as_of":lock["as_of"]})
        value=template.copy()
        value.update({key:value for key,value in chosen.items() if key!="evidence_id"})
        value.update(status=selected_row["status"],evidence_ids=[claim])
        batch.append(value)
        if len(batch)==500:
            insert(conn,tables,"directory_base",batch)
            batch=[]
    if batch:
        insert(conn,tables,"directory_base",batch)
    evidence.flush(conn,tables)
