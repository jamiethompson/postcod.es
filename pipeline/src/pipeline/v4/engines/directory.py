"""Directory history membership, status and explicit coordinates in PostgreSQL."""
from psycopg.types.json import Jsonb
from ..errors import require
from ..relations import relation_schema
from .common import Evidence, insert, sources, query


def materialize(conn, *, node, lock, root, tables, parents):
    evidence=Evidence(conn,lock,parents)
    records=[]
    directory_fields={field['name'] for field in relation_schema('directory_base')['fields']}
    directory_fields-={'status','evidence_ids'}
    for row in sources(conn,parents,{"onspd"}):
        # Supplier-only facts remain in the immutable source evidence. They are
        # not directory columns or grounds for a conflict in projected facts.
        typed={key:value for key,value in row["fields"]["typed"].items() if key in directory_fields}
        records.append({**typed,"evidence_id":evidence.source(row)})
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
    for selected_row in selected:
        chosen=selected_row["row"]
        pc=chosen["postcode_norm"]
        claim=evidence.derived("directory_history/1",[("directory",row["evidence_id"]) for row in records if row["postcode_norm"]==pc],
            {"postcode_norm":pc,"status":selected_row["status"],"as_of":lock["as_of"]})
        value={field["name"]:None for field in relation_schema("directory_base")["fields"]}
        value.update({key:value for key,value in chosen.items() if key!="evidence_id"})
        value.update(status=selected_row["status"],evidence_ids=[claim])
        insert(conn,tables,"directory_base",[value])
    evidence.flush(conn,tables)
