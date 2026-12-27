"""Whole-road identifier joins, Unicode17 keys, and private road geometry."""
from itertools import batched, groupby
from operator import itemgetter
import re
import unicodedata
from psycopg import sql, Error
from psycopg.types.json import Jsonb
from ..manifest import is_native_geopackage, is_native_names
from ..errors import require, V4Error
from .common import Evidence, append_output, flush_outputs, grouped_batches, insert, query, sources, stream


def name_key(value, aliases=()):
    value = unicodedata.normalize("NFKC", value).replace("’", "'").replace("‘", "'").replace("ʼ", "'")
    value = " ".join(value.upper().split())
    # Aliases are explicitly configured suffix pairs, never global token rewrites.
    for alias in aliases:
        if "=" in alias:
            source, target = alias.split("=", 1)
            source, target = source.upper(), target.upper()
            if value.endswith(" " + source):
                value = value[:-len(source)] + target
    return value


def plausible(value):
    key = name_key(value)
    return bool(key) and re.fullmatch(r"(?:[ABM]\s*[0-9]+(?:\s*\(M\))?|[0-9]+|UNNAMED(?: ROAD)?)", key, re.ASCII) is None


def select_native_name(typed, languages):
    """Select only explicitly paired source slots; missing language stays unknown."""
    slots = [{"slot": "primary", "display_name": typed["display_name"], "language": typed["name_language"]}]
    if typed["alternative_name"] is not None:
        slots.append({"slot": "alternative", "display_name": typed["alternative_name"],
                      "language": typed["alternative_language"]})
    usable = [slot for slot in slots if plausible(slot["display_name"])] or slots
    selected = next((slot for language in languages for slot in usable if slot["language"] == language), usable[0])
    return {"slots": slots, "selected_slot": selected["slot"], "language_preferences": languages}, selected


def materialize(conn, *, node, lock, root, tables, parents):
    evidence = Evidence(conn, lock, parents)
    products = {item["input_id"]: item["envelope"]["product"] for item in lock["inputs"]}
    native_spatial_inputs = {item["input_id"] for item in lock["inputs"] if is_native_geopackage(item)}
    native_name_inputs = {item["input_id"] for item in lock["inputs"] if is_native_names(item)}
    languages = lock["config"]["N"]["parameters"]["languages"]
    aliases = lock["config"]["N"]["parameters"]["aliases"]
    conn.execute("""CREATE TEMP TABLE v4_name_inputs (
        product text, usrn bigint, whole_road_toid text, display_name text,
        language text, name_selection jsonb, evidence_id text) ON COMMIT DROP""")
    namespace = query(conn, "SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'")
    require(len(namespace) == 1, "extension_missing", "The required PostGIS extension is unavailable.", "Restore the designated PostGIS lab database.")
    functions = {name:sql.Identifier(namespace[0]["nspname"],name) for name in
                 ("st_geomfromtext","st_isvalid","st_isempty","geometrytype","st_ndims","st_asewkb")}
    for batch in batched(sources(conn, parents), 500):
        values, roads = [], []
        for row in batch:
            typed = row["fields"]["typed"]
            parent = evidence.source(row)
            input_id = row["input_id"]
            product = products[input_id]
            if product == "os_open_roads":
                roads.append((input_id, typed, parent))
                continue
            if product == "os_open_names" and typed["local_type"] != "Named Road":
                continue
            display = typed.get("display_name")
            language = typed.get("language")
            selection = None
            if input_id in native_name_inputs:
                slots, selected = select_native_name(typed, languages)
                selection = Jsonb(slots)
                display, language = selected["display_name"], selected["language"]
            values.append((product, typed.get("usrn"), typed.get("whole_road_toid"),
                           display, language, selection, parent))
        if values:
            with conn.cursor() as cursor:
                cursor.executemany("INSERT INTO pg_temp.v4_name_inputs VALUES (%s,%s,%s,%s,%s,%s,%s)", values)
        if roads:
            write_roads(conn, tables, evidence, roads, native_spatial_inputs, functions)
        evidence.flush(conn, tables)

    # Deduplicate before joining so repeated observations do not form a product
    # of every duplicate USRN, road link and name.
    joined = stream(conn, """
        WITH usrns AS (
          SELECT usrn, array_agg(evidence_id) usrn_parents FROM pg_temp.v4_name_inputs
          WHERE product='os_open_usrn' GROUP BY usrn
        ), links AS (
          SELECT usrn, whole_road_toid, array_agg(evidence_id) link_parents FROM pg_temp.v4_name_inputs
          WHERE product='lids_10' GROUP BY usrn, whole_road_toid
        ), names AS (
          SELECT whole_road_toid, display_name, language, name_selection,
                 name_selection IS NOT NULL native_name, array_agg(evidence_id) name_parents
          FROM pg_temp.v4_name_inputs WHERE product='os_open_names'
          GROUP BY whole_road_toid, display_name, language, name_selection
        )
        SELECT * FROM usrns JOIN links USING(usrn) JOIN names USING(whole_road_toid)
        ORDER BY usrn, whole_road_toid COLLATE "C", display_name COLLATE "C", name_selection
    """)
    evidence.parents = [tables["evidence"]]
    groups = ((key, list(group)) for key, group in groupby(joined, itemgetter("usrn")))
    batches = {}
    for chunk in grouped_batches(groups):
        evidence.load_grants(parent for _, group in chunk for row in group
                             for field in ("usrn_parents","link_parents","name_parents") for parent in row[field])
        for _, group in chunk:
            write_names(conn, tables, evidence, batches, group, aliases)
        evidence.flush(conn, tables)
    flush_outputs(conn, tables, batches)
    conn.execute("DROP TABLE pg_temp.v4_name_inputs")


def write_roads(conn, tables, evidence, roads, native_spatial_inputs, functions):
    # Only synthetic WKT needs decoding. Native EWKB is verified at intake.
    wkts = [typed["wkt"] for input_id, typed, _ in roads if input_id not in native_spatial_inputs]
    geometries = iter(())
    if wkts:
        try:
            geometries = iter(query(conn, sql.SQL("""WITH g AS (
                SELECT ord,{st_geomfromtext}(wkt,27700) geom FROM unnest(%s::text[]) WITH ORDINALITY t(wkt,ord))
                SELECT {st_isvalid}(geom) valid,{st_isempty}(geom) empty,{geometrytype}(geom) kind,
                  {st_ndims}(geom) dimensions,encode({st_asewkb}(geom),'hex') ewkb FROM g ORDER BY ord
                """).format(**functions), [wkts]))
        except Error:
            raise V4Error("geometry_invalid", "A fixture road geometry cannot be decoded.", "Restore a valid declared EPSG:27700 line.") from None
    output = []
    for input_id, typed, parent in roads:
        if input_id in native_spatial_inputs:
            geometry_ewkb = typed["geometry_ewkb"]
        else:
            geometry = next(geometries)
            require(geometry["valid"] and not geometry["empty"] and geometry["kind"] in ("LINESTRING", "MULTILINESTRING") and geometry["dimensions"] == 2,
                    "geometry_invalid", "A fixture road geometry is invalid.", "Restore valid two dimensional lines in EPSG:27700.")
            geometry_ewkb = geometry["ewkb"]
        identifier = evidence.derived("road_segment/1", [("road_segment", parent)],
                     {"segment_id": typed["segment_id"], "geometry_ewkb": geometry_ewkb})
        output.append({"input_id": input_id, "segment_id": typed["segment_id"],
              "whole_road_toid": typed["whole_road_toid"], "name_key": name_key(typed["display_name"]) if typed["display_name"] else None,
              "display_name": typed["display_name"], "geometry_ewkb": geometry_ewkb, "crs": "EPSG:27700",
              "quality": {"eligible_name": plausible(typed["display_name"] or "")}, "evidence_ids": [identifier]})
    insert(conn, tables, "road_segment", output)


def write_names(conn, tables, evidence, batches, joined, aliases):
    # Check all pair claims for the USRN before reducing to a match key.
    # A shared label never establishes transitive translation equivalence.
    pairs = set()
    supplied = []
    single_labels = {}
    for index, row in enumerate(joined):
        if not row["native_name"]:
            continue
        keys = frozenset(name_key(slot["display_name"], aliases)
                         for slot in row["name_selection"]["slots"]
                         if plausible(slot["display_name"]))
        if len(keys) == 2:
            pairs.add(keys)
            supplied.append(row)
        elif len(keys) == 1:
            single_labels[index] = next(iter(keys))

    pair = next(iter(pairs)) if len(pairs) == 1 else ()
    if pair:
        # Keep mirrored source slots as separate selection claims. Assign
        # single-label witnesses once, to the same orientation in either language.
        targets = {}
        def orientation(row):
            return [(slot["display_name"], slot["language"])
                    for slot in row["name_selection"]["slots"]]
        for row in supplied:
            road = row["whole_road_toid"]
            if road not in targets or orientation(row) < orientation(targets[road]):
                targets[road] = row
        parents = {road: set(row["name_parents"]) for road, row in targets.items()}
        retained = []
        for index, row in enumerate(joined):
            road = row["whole_road_toid"]
            if road in targets and single_labels.get(index) in pair:
                parents[road].update(row["name_parents"])
            else:
                retained.append(row)
        for road, target in targets.items():
            target["name_parents"] = sorted(parents[road])
    elif pairs:
        # Conflicting pairs must remain conflicting even when the preferred
        # language happens to show the same label for both.
        retained = []
        for row in joined:
            if not row["native_name"]:
                retained.append(row)
                continue
            for slot in row["name_selection"]["slots"]:
                if plausible(slot["display_name"]) or not plausible(row["display_name"]):
                    retained.append({**row, "display_name": slot["display_name"], "language": slot["language"],
                                     "name_selection": {**row["name_selection"], "selected_slot": slot["slot"]}})
    else:
        retained = joined
    pair_keys = sorted(pair)
    for row in retained:
        quality = {"eligible_name": plausible(row["display_name"])}
        if not row["native_name"]:
            quality["contemporary_fixture"] = True
        key = name_key(row["display_name"], aliases)
        if row["native_name"] and key in pair:
            # Keep the other key for comparing *different* USRNs later.
            # The minimum alone cannot distinguish two pairs sharing a label.
            key, quality["paired_name_key"] = pair_keys
        facts = {"usrn": row["usrn"], "name_key": key, "whole_road_toid": row["whole_road_toid"]}
        if row["native_name"]:
            facts["name_selection"] = row["name_selection"]
        identifier = evidence.derived("whole_road_name/1", [(role, parent) for role, field in
             (("street_identifier", "usrn_parents"), ("whole_road_link", "link_parents"), ("whole_road_name", "name_parents")) for parent in row[field]],
             facts)
        append_output(conn, tables, batches, "street_name", {"usrn": row["usrn"], "name_key": key, "language": row["language"] if row["native_name"] else "en", "evidence_id": identifier,
              "display_name": row["display_name"], "name_type": "Named Road", "status": None if row["native_name"] else "current", "path": "whole_road_lids10",
              "valid_from": None, "valid_until": None, "quality": quality})
