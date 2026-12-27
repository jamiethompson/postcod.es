"""Private residual QA: declared BNG points/lines and unrounded 150 m tests."""
from itertools import batched
from psycopg import sql
from ..errors import require
from ..canonical import fixed_decimal
from .common import Evidence, insert, query, stream, table


def nearby_roads(conn, parents, radius_m):
    """Stream exact private matches using the two scratch tables for this stage."""
    namespace = query(conn, """
        SELECT n.nspname FROM pg_catalog.pg_extension e
        JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace
        WHERE e.extname='postgis'
    """)
    require(len(namespace) == 1, "extension_missing", "The required PostGIS extension is unavailable.",
            "Restore the designated PostGIS lab database.")
    functions = {name: sql.Identifier(namespace[0]["nspname"], name) for name in
                 ("st_distance", "st_setsrid", "st_makepoint", "st_geomfromewkb", "st_dwithin")}

    # Join the directory and summaries once, before road matches multiply rows.
    # Keep the British National Grid coordinates in metres throughout.
    points = conn.execute(sql.SQL("""
        CREATE TEMP TABLE v4_qa_points ON COMMIT DROP AS
        SELECT d.postcode_norm, d.evidence_ids directory_evidence, e.evidence_ids summary_evidence,
               {st_setsrid}({st_makepoint}(d.easting, d.northing), 27700) geom
        FROM {} d JOIN {} e USING (postcode_norm)
        WHERE d.status = 'active' AND d.territory IN ('ENG', 'WLS', 'SCT')
          AND e.named_property_total = 0 AND e.evidence_complete
          AND e.non_geographic IS NOT TRUE
          AND d.easting IS NOT NULL AND d.northing IS NOT NULL
          AND d.grid_quality IN ('1', '2', '3', '4')
    """).format(table(parents["D"]["directory_base"]), table(parents["E"]["postcode_evidence"]), **functions))
    if points.rowcount == 0:
        conn.execute("DROP TABLE pg_temp.v4_qa_points")
        return

    # Decode each road once. GiST finds nearby bounding boxes, but only the
    # exact, unrounded distance test below can admit a point/segment pair.
    conn.execute(sql.SQL("""
        CREATE TEMP TABLE v4_qa_roads ON COMMIT DROP AS
        SELECT input_id, segment_id, quality, evidence_ids road_evidence,
               {st_geomfromewkb}(decode(geometry_ewkb, 'hex')) geom
        FROM {}
    """).format(table(parents["N"]["road_segment"]), **functions))
    conn.execute("CREATE INDEX ON pg_temp.v4_qa_roads USING gist (geom)")
    conn.execute("ANALYZE pg_temp.v4_qa_points")
    conn.execute("ANALYZE pg_temp.v4_qa_roads")
    yield from stream(conn, sql.SQL("""
        SELECT p.postcode_norm, r.input_id, r.segment_id, r.quality, r.road_evidence,
               p.directory_evidence, p.summary_evidence, {st_distance}(p.geom, r.geom) distance
        FROM pg_temp.v4_qa_points p JOIN pg_temp.v4_qa_roads r
          ON {st_dwithin}(r.geom, p.geom, %s::numeric)
        ORDER BY p.postcode_norm COLLATE "C", r.input_id, r.segment_id COLLATE "C"
    """).format(**functions), [radius_m])
    conn.execute("DROP TABLE pg_temp.v4_qa_roads, pg_temp.v4_qa_points")


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    radius_m = lock["config"]["S"]["parameters"]["radius_m"]
    parent_fields = (("directory_point", "directory_evidence"),
                     ("residual_summary", "summary_evidence"),
                     ("road_segment", "road_evidence"))
    for group in batched(nearby_roads(conn, parents, radius_m), 500):
        evidence.load_grants(parent for row in group for _, field in parent_fields for parent in row[field])
        output = []
        for row in group:
            included = row["quality"]["eligible_name"]
            match = {"postcode_norm": row["postcode_norm"], "input_id": row["input_id"],
                     "segment_id": row["segment_id"], "distance_m": fixed_decimal(str(row["distance"]), 3),
                     "included": included, "reason_codes": [] if included else ["no_eligible_name"]}
            identifier = evidence.derived(
                "residual_spatial_qa/1",
                [(role, parent) for role, field in parent_fields for parent in row[field]],
                {**match, "private_qa_only": True})
            output.append({**match, "evidence_ids": [identifier]})
        insert(conn, tables, "spatial", output)
        evidence.flush(conn, tables)
