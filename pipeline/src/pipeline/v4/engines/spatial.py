"""Private residual QA: declared BNG points/lines and unrounded 150 m tests."""
from psycopg import sql
from ..canonical import fixed_decimal
from .common import Evidence, insert, query, table


def materialize(conn, *, node, lock, root, tables, parents):
    evidence=Evidence(conn,lock,parents)
    radius=lock["config"]["S"]["parameters"]["radius_m"]
    found=query(conn,sql.SQL("""
      SELECT d.postcode_norm,r.input_id,r.segment_id,r.quality,r.evidence_ids road_evidence,
        d.evidence_ids directory_evidence,e.evidence_ids summary_evidence,
        ST_Distance(ST_SetSRID(ST_MakePoint(d.easting,d.northing),27700),ST_GeomFromEWKB(decode(r.geometry_ewkb,'hex'))) distance
      FROM {} d JOIN {} e USING(postcode_norm) CROSS JOIN {} r
      WHERE d.status='active' AND d.territory IN('ENG','WLS','SCT') AND e.named_property_total=0
        AND e.evidence_complete AND d.easting IS NOT NULL AND d.northing IS NOT NULL AND d.grid_quality IN('1','2','3','4')
        AND ST_DWithin(ST_SetSRID(ST_MakePoint(d.easting,d.northing),27700),ST_GeomFromEWKB(decode(r.geometry_ewkb,'hex')),%s::numeric)
      ORDER BY d.postcode_norm COLLATE "C",r.input_id,r.segment_id COLLATE "C"
    """).format(table(parents["D"]["directory_base"]),table(parents["E"]["postcode_evidence"]),table(parents["N"]["road_segment"])),[radius])
    for row in found:
        included=row["quality"]["eligible_name"]
        reasons=[] if included else ["no_eligible_name"]
        identifier=evidence.derived("residual_spatial_qa/1",[(role,parent) for role,field in
            (("directory_point","directory_evidence"),("residual_summary","summary_evidence"),("road_segment","road_evidence")) for parent in row[field]],
            {"postcode_norm":row["postcode_norm"],"input_id":row["input_id"],"segment_id":row["segment_id"],
             "distance_m":fixed_decimal(str(row["distance"]),3),"included":included,"reason_codes":reasons,"private_qa_only":True})
        insert(conn,tables,"spatial",[{"postcode_norm":row["postcode_norm"],"input_id":row["input_id"],"segment_id":row["segment_id"],
             "distance_m":fixed_decimal(str(row["distance"]),3),"included":included,"reason_codes":reasons,"evidence_ids":[identifier]}])
    evidence.flush(conn,tables)
