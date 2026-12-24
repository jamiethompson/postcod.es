"""Whole-road identifier joins, Unicode17 keys, and private road geometry."""
import re
import unicodedata
from psycopg import sql, Error
from ..manifest import is_native_geopackage, is_native_names
from ..errors import require, V4Error
from .common import Evidence, insert, query, sources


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
    collected = sources(conn, parents)
    # Typed adapter rows remain SQL VALUES records, so relation joins and ambiguity
    # checks run in PostgreSQL rather than depending on Python file order.
    by_product = {}
    products = {item["input_id"]: item["envelope"]["product"] for item in lock["inputs"]}
    native_spatial_inputs = {item["input_id"] for item in lock["inputs"] if is_native_geopackage(item)}
    native_name_inputs = {item["input_id"] for item in lock["inputs"] if is_native_names(item)}
    languages = lock["config"]["N"]["parameters"]["languages"]
    for row in collected:
        by_product.setdefault(products[row["input_id"]], []).append((row["fields"]["typed"], evidence.source(row)))
    def records(product):
        from psycopg.types.json import Jsonb
        values = []
        for typed, identifier in by_product.get(product, []):
            value = {**typed, "evidence_id": identifier, "native_name": False, "name_selection": None}
            if product == "os_open_names" and evidence.known[identifier]["input_id"] in native_name_inputs:
                selection, selected = select_native_name(typed, languages)
                value.update(display_name=selected["display_name"], language=selected["language"],
                             native_name=True, name_selection=selection)
            values.append(value)
        return Jsonb(values)
    joined = query(conn, """
      WITH usrns AS (SELECT * FROM jsonb_to_recordset(%s) AS x(usrn bigint,evidence_id text)),
      links AS (SELECT * FROM jsonb_to_recordset(%s) AS x(usrn bigint,whole_road_toid text,evidence_id text)),
      names AS (SELECT * FROM jsonb_to_recordset(%s) AS x(whole_road_toid text,local_type text,display_name text,evidence_id text,language text,native_name boolean,name_selection jsonb))
      SELECT u.usrn,n.display_name,n.language,n.native_name,n.name_selection,l.whole_road_toid,array_agg(DISTINCT u.evidence_id) usrn_parents,
        array_agg(DISTINCT l.evidence_id) link_parents,array_agg(DISTINCT n.evidence_id) name_parents
      FROM usrns u JOIN links l USING(usrn) JOIN names n USING(whole_road_toid)
      WHERE n.local_type='Named Road'
      GROUP BY u.usrn,n.display_name,n.language,n.native_name,n.name_selection,l.whole_road_toid ORDER BY u.usrn,n.display_name COLLATE "C",l.whole_road_toid COLLATE "C"
    """, [records("os_open_usrn"), records("lids_10"), records("os_open_names")])
    aliases = lock["config"]["N"]["parameters"]["aliases"]
    # Only one explicit pair signature on a road may reconcile a single-slot
    # witness. Never infer translations from proximity or unrelated road names.
    pairs = {}
    for row in joined:
        if row["native_name"]:
            keys = frozenset(name_key(slot["display_name"], aliases)
                             for slot in row["name_selection"]["slots"]
                             if plausible(slot["display_name"]))
            if len(keys) == 2:
                pairs.setdefault((row["usrn"], row["whole_road_toid"]), set()).add(keys)
    expanded = []
    for row in joined:
        if row["native_name"] and len(pairs.get((row["usrn"], row["whole_road_toid"]), set())) > 1:
            for slot in row["name_selection"]["slots"]:
                if plausible(slot["display_name"]) or not plausible(row["display_name"]):
                    expanded.append({**row, "display_name": slot["display_name"], "language": slot["language"],
                                     "name_selection": {**row["name_selection"], "selected_slot": slot["slot"]}})
        else:
            expanded.append(row)
    # Coalesce a supplied pair and its single-label witnesses, retaining every
    # source parent and the pair's preferred display rather than alphabetic luck.
    paired_rows = {}
    for row in expanded:
        group = (row["usrn"], row["whole_road_toid"])
        if row["native_name"] and len(pairs.get(group, set())) == 1 and len(row["name_selection"]["slots"]) == 2:
            paired_rows[group] = row
    reconciled = []
    for row in expanded:
        pair_row = paired_rows.get((row["usrn"], row["whole_road_toid"]))
        pair = next(iter(pairs.get((row["usrn"], row["whole_road_toid"]), [])), ())
        if pair_row is not None and row is not pair_row and name_key(row["display_name"], aliases) in pair:
            for field in ("usrn_parents", "link_parents", "name_parents"):
                pair_row[field] = sorted(set(pair_row[field]) | set(row[field]))
        else:
            reconciled.append(row)
    for row in reconciled:
        key = name_key(row["display_name"], aliases)
        signatures = pairs.get((row["usrn"], row["whole_road_toid"]), set())
        if row["native_name"] and len(signatures) == 1:
            pair = next(iter(signatures))
            if key in pair:
                key = min(pair, key=lambda value: value.encode("utf-8"))
        facts = {"usrn": row["usrn"], "name_key": key, "whole_road_toid": row["whole_road_toid"]}
        if row["native_name"]:
            facts["name_selection"] = row["name_selection"]
        identifier = evidence.derived("whole_road_name/1", [(role, parent) for role, field in
             (("street_identifier", "usrn_parents"), ("whole_road_link", "link_parents"), ("whole_road_name", "name_parents")) for parent in row[field]],
             facts)
        insert(conn, tables, "street_name", [{"usrn": row["usrn"], "name_key": key, "language": row["language"] if row["native_name"] else "en", "evidence_id": identifier,
              "display_name": row["display_name"], "name_type": "Named Road", "status": None if row["native_name"] else "current", "path": "whole_road_lids10",
              "valid_from": None, "valid_until": None, "quality": {**({} if row["native_name"] else {"contemporary_fixture": True}),
              "eligible_name": plausible(row["display_name"])}}])
    namespace=query(conn,"SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'")
    require(len(namespace)==1,"extension_missing","The required PostGIS extension is unavailable.","Restore the designated PostGIS lab database.")
    functions={name:sql.Identifier(namespace[0]["nspname"],name) for name in
               ("st_geomfromtext","st_isvalid","st_isempty","geometrytype","st_ndims","st_asewkb")}
    for typed, parent in by_product.get("os_open_roads", []):
        if evidence.known[parent]["input_id"] in native_spatial_inputs:
            # Native intake already validates geometry/CRS and seals its exact
            # canonical EWKB in the source receipt. Do not decode it a second time.
            geometry_ewkb = typed["geometry_ewkb"]
        else:
            try:
                geometry = query(conn, sql.SQL("""WITH g AS(SELECT {st_geomfromtext}(%s,27700) geom)
                    SELECT {st_isvalid}(geom) valid,{st_isempty}(geom) empty,{geometrytype}(geom) kind,
                      {st_ndims}(geom) dimensions,encode({st_asewkb}(geom),'hex') ewkb FROM g""").format(**functions), [typed["wkt"]])[0]
            except Error:
                raise V4Error("geometry_invalid", "A fixture road geometry cannot be decoded.", "Restore a valid declared EPSG:27700 line.") from None
            require(geometry["valid"] and not geometry["empty"] and geometry["kind"] in ("LINESTRING", "MULTILINESTRING") and geometry["dimensions"] == 2,
                    "geometry_invalid", "A fixture road geometry is invalid.", "Restore valid two dimensional lines in EPSG:27700.")
            geometry_ewkb = geometry["ewkb"]
        identifier = evidence.derived("road_segment/1", [("road_segment", parent)],
                     {"segment_id": typed["segment_id"], "geometry_ewkb": geometry_ewkb})
        insert(conn, tables, "road_segment", [{"input_id": evidence.known[parent]["input_id"], "segment_id": typed["segment_id"],
              "whole_road_toid": typed["whole_road_toid"], "name_key": name_key(typed["display_name"]) if typed["display_name"] else None,
              "display_name": typed["display_name"], "geometry_ewkb": geometry_ewkb, "crs": "EPSG:27700",
              "quality": {"eligible_name": plausible(typed["display_name"] or "")}, "evidence_ids": [identifier]}])
    evidence.flush(conn, tables)
