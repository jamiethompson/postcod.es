"""Bounded native Open USRN/Open Roads readers using SQLite and PostGIS.

The source file must already be authorized, immutable and bound to an input lock.
This decoder neither acquires data nor establishes coverage or current membership.
"""
from contextlib import closing
import math
from pathlib import Path
import re
import sqlite3
import struct

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from ..errors import V4Error, require


MAX_ROW_BYTES = 1024 * 1024
BATCH_ROWS = 32
STREET_TYPES = ("Designated Street Name", "Officially Described Street", "Numbered Street",
                "Unofficial Street Name", "Street for addressing purposes only")
COLUMNS = {
    "openUSRN": (("id", "INTEGER"), ("geometry", "GEOMETRY"), ("usrn", "INTEGER"), ("street_type", "TEXT(35)")),
    "motorway_junction": (("fid", "INTEGER"), ("geometry", "POINT"), ("id", "TEXT"), ("junction_number", "TEXT")),
    "road_node": (("fid", "INTEGER"), ("geometry", "POINT"), ("id", "TEXT"), ("form_of_road_node", "TEXT")),
    "road_link": (
        ("fid", "INTEGER"), ("geometry", "LINESTRING"), ("id", "TEXT"), ("fictitious", "BOOLEAN"),
        ("road_classification", "TEXT"), ("road_function", "TEXT"), ("form_of_way", "TEXT"),
        ("road_classification_number", "TEXT"), ("name_1", "TEXT"), ("name_1_lang", "TEXT"),
        ("name_2", "TEXT"), ("name_2_lang", "TEXT"), ("road_structure", "TEXT"), ("length", "REAL"),
        ("length_uom", "TEXT"), ("loop", "BOOLEAN"), ("primary_route", "BOOLEAN"), ("trunk_road", "BOOLEAN"),
        ("start_node", "TEXT"), ("end_node", "TEXT"), ("road_number_toid", "TEXT"), ("road_name_toid", "TEXT"),
    ),
}
BNG_DEFINITION = (
    'PROJCS["OSGB36 / British National Grid",GEOGCS["OSGB36",DATUM["Ordnance_Survey_of_Great_Britain_1936",'
    'SPHEROID["Airy 1830",6377563.396,299.3249646,AUTHORITY["EPSG","7001"]],AUTHORITY["EPSG","6277"]],'
    'PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],'
    'AUTHORITY["EPSG","4277"]],PROJECTION["Transverse_Mercator"],PARAMETER["latitude_of_origin",49],'
    'PARAMETER["central_meridian",-2],PARAMETER["scale_factor",0.9996012717],PARAMETER["false_easting",400000],'
    'PARAMETER["false_northing",-100000],UNIT["metre",1,AUTHORITY["EPSG","9001"]],AXIS["Easting",EAST],'
    'AXIS["Northing",NORTH],AUTHORITY["EPSG","27700"]]'
)


def expected_release(product):
    require(product in ("os_open_usrn", "os_open_roads"), "unsupported_adapter",
            "The GeoPackage reader supports the audited Open USRN and Open Roads products.",
            "Select a reviewed source product.")
    if product == "os_open_usrn":
        return {"publication_month": "2026-12", "source_product": "OS MasterMap Highways Network",
                "source_publication_month": "2026-12"}
    return {"publication_month": "2026-10"}


def expected_member(product):
    expected_release(product)
    return (("osopenusrn_202612.gpkg", "openUSRN") if product == "os_open_usrn"
            else ("Data/oproad_gb.gpkg", "road_link"))


def _metadata(connection, product):
    """Compare consumed metadata with the captured package, without feature scans."""
    require(connection.execute("PRAGMA application_id").fetchone()[0] == 0x47504B47
            and connection.execute("PRAGMA user_version").fetchone()[0] in (10200, 10300, 10400),
            detail="The SQLite container is not a supported GeoPackage 1.2/1.3/1.4 file.")
    layers = ("openUSRN",) if product == "os_open_usrn" else ("motorway_junction", "road_link", "road_node")
    for name in ("gpkg_contents", "gpkg_geometry_columns", "gpkg_spatial_ref_sys", *layers):
        found = connection.execute("SELECT type,sql FROM sqlite_schema WHERE name=?", (name,)).fetchmany(2)
        require(len(found) == 1 and found[0][0] == "table" and isinstance(found[0][1], str)
                and not found[0][1].lstrip().upper().startswith("CREATE VIRTUAL"),
                detail="A required GeoPackage table is absent or unsupported.")
    contents = connection.execute("SELECT table_name,data_type,identifier,srs_id FROM gpkg_contents ORDER BY table_name").fetchmany(len(layers) + 1)
    require(contents == [(layer, "features", layer, 27700) for layer in layers],
            detail="The GeoPackage feature-layer roster or CRS disagrees with the audited package.")
    geometry = connection.execute("SELECT table_name,column_name,geometry_type_name,srs_id,z,m FROM gpkg_geometry_columns ORDER BY table_name").fetchmany(len(layers) + 1)
    expected = [(layer, "geometry", COLUMNS[layer][1][1], 27700,
                 2 if layer == "openUSRN" else 0, 2 if layer == "openUSRN" else 0) for layer in layers]
    require(geometry == expected, detail="The GeoPackage geometry metadata disagrees with the audited package.")
    crs = connection.execute("SELECT organization,organization_coordsys_id,definition FROM gpkg_spatial_ref_sys WHERE srs_id=27700").fetchmany(2)
    require(crs == [("EPSG", 27700, BNG_DEFINITION)], "crs_mismatch",
            "The GeoPackage CRS definition disagrees with its audited EPSG:27700 declaration.",
            "Restore the reviewed source CRS; this reader does not reproject.")
    for layer in layers:
        # Identifiers are closed module constants, never caller-controlled SQL.
        columns = connection.execute(f'PRAGMA table_xinfo("{layer}")').fetchmany(len(COLUMNS[layer]) + 1)
        expected = [(index, name, kind, int(index == 0), None, int(index == 0), 0)
                    for index, (name, kind) in enumerate(COLUMNS[layer])]
        require(columns == expected, detail="A GeoPackage feature table has an unsupported column or primary-key contract.")


def geometry_payload(blob):
    """Decode only the OGC standard GeoPackage wrapper; PostGIS decodes the WKB."""
    require(isinstance(blob, bytes) and 13 <= len(blob) <= MAX_ROW_BYTES,
            "geometry_invalid", "A GeoPackage geometry is missing or exceeds the supported bounded shape.",
            "Restore a supported original geometry blob.")
    require(blob[:3] == b"GP\x00", "geometry_invalid", "The GeoPackage geometry header is unsupported.",
            "Use the standard version-zero GeoPackage geometry encoding.")
    flags = blob[3]
    require(flags & 0xF0 == 0, "geometry_invalid", "The GeoPackage geometry is empty, extended or uses reserved flags.",
            "Use a nonempty standard geometry with supported flags.")
    indicator = (flags >> 1) & 7
    require(indicator in (0, 1), "geometry_invalid", "The GeoPackage envelope is unsupported by this two-dimensional reader.",
            "Review dimensional support before admitting another envelope type.")
    endian = "<" if flags & 1 else ">"
    require(struct.unpack_from(endian + "i", blob, 4)[0] == 27700, "crs_mismatch",
            "A GeoPackage geometry header has a different CRS.", "Restore consistent EPSG:27700 metadata and geometry.")
    offset = 8 + (32 if indicator else 0)
    require(len(blob) >= offset + 5, "geometry_invalid", "A GeoPackage envelope or WKB header is truncated.",
            "Restore complete original geometry bytes.")
    envelope = struct.unpack_from(endian + "4d", blob, 8) if indicator else None
    require(envelope is None or (all(math.isfinite(value) for value in envelope)
            and envelope[0] <= envelope[1] and envelope[2] <= envelope[3]),
            "geometry_invalid", "A GeoPackage envelope has invalid bounds.", "Restore finite ordered envelope bounds.")
    wkb = blob[offset:]
    require(wkb[0] in (0, 1), "geometry_invalid", "A geometry WKB byte order is invalid.", "Restore valid source WKB.")
    kind = struct.unpack_from(("<" if wkb[0] else ">") + "I", wkb, 1)[0]
    require(kind in (2, 5), "geometry_invalid", "The geometry is outside the supported two-dimensional line family.",
            "Review unsupported dimensions or feature families explicitly.")
    return wkb, envelope


def _native_row(row, layer):
    for name, kind in COLUMNS[layer]:
        value = row[name]
        if name == "geometry":
            continue
        if name == COLUMNS[layer][0][0]:
            require(type(value) is int and -(2**63) <= value <= 2**63 - 1,
                    detail="A GeoPackage feature key is not a signed 64-bit integer.")
        elif kind.startswith("TEXT"):
            require(value is None or (isinstance(value, str) and len(value.encode("utf-8")) <= 4096
                    and "\x00" not in value), detail="A GeoPackage text cell is unsupported or oversized.")
        elif kind == "BOOLEAN":
            require(value is None or (type(value) is int and value in (0, 1)),
                    detail="A GeoPackage Boolean cell is not an integer zero or one.")
        elif kind == "INTEGER":
            require(value is None or type(value) is int, detail="A GeoPackage integer cell has the wrong native type.")
        elif kind == "REAL":
            require(value is None or (type(value) in (int, float) and math.isfinite(value)),
                    detail="A GeoPackage real cell is not finite numeric data.")
    typed = {"feature_id": str(row[COLUMNS[layer][0][0]]), "layer": layer, "crs": "EPSG:27700"}
    if layer == "openUSRN":
        require(type(row["usrn"]) is int and 0 < row["usrn"] <= 2**63 - 1,
                detail="An Open USRN identifier is not a positive supported integer.")
        require(row["street_type"] in STREET_TYPES, detail="The Open USRN street type is absent or unsupported.")
        typed.update(usrn=row["usrn"], street_type=row["street_type"])
    else:
        guid = r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"
        require(isinstance(row["id"], str) and re.fullmatch(r"(?:" + guid + r"|\{" + guid + r"\})", row["id"], re.ASCII),
                detail="An Open Roads segment identifier is not a supported GUID spelling.")
        for name in ("road_name_toid", "road_number_toid"):
            require(row[name] in (None, "") or re.fullmatch(r"osgb[0-9]{16}", row[name], re.ASCII),
                    detail="An Open Roads whole-road identifier is not a TOID.")
        for name in ("name_1_lang", "name_2_lang"):
            require(row[name] in (None, "", "eng", "cym", "gla"), detail="An Open Roads language token is unsupported.")
        typed.update(segment_id=row["id"], whole_road_toid=row["road_name_toid"] or None,
                     numbered_road_toid=row["road_number_toid"] or None,
                     display_name=row["name_1"] or None, language=row["name_1_lang"] or None,
                     alternative_display_name=row["name_2"] or None, alternative_language=row["name_2_lang"] or None)
    return typed


def _postgis_functions(connection):
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute("SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid=e.extnamespace WHERE e.extname='postgis'")
        rows = cursor.fetchmany(2)
    require(len(rows) == 1, "extension_missing", "PostGIS is required to validate native geometries.",
            "Use the designated PostgreSQL/PostGIS build environment.")
    return {name: sql.Identifier(rows[0]["nspname"], name) for name in
            ("st_geomfromwkb", "st_isvalid", "st_isempty", "st_ndims", "geometrytype", "st_asewkb",
             "st_asbinary", "st_dumppoints", "st_x", "st_y", "st_xmin", "st_xmax", "st_ymin", "st_ymax", "box3d")}


def _validate_batch(connection, batch, functions, layer):
    query = sql.SQL("""WITH decoded AS MATERIALIZED (
      SELECT ordinal,{st_geomfromwkb}(wkb,27700) geom FROM unnest(%s::bytea[]) WITH ORDINALITY AS source(wkb,ordinal))
      SELECT ordinal,{st_isvalid}(geom,0) valid,{st_isempty}(geom) empty,{st_ndims}(geom) dimensions,
        {geometrytype}(geom) kind,octet_length({st_asbinary}(geom,'NDR')) wkb_size,
        encode({st_asewkb}(geom,'NDR'),'hex') ewkb,
        {st_xmin}({box3d}(geom)) min_x,{st_xmax}({box3d}(geom)) max_x,
        {st_ymin}({box3d}(geom)) min_y,{st_ymax}({box3d}(geom)) max_y,
        (SELECT bool_and({st_x}(point.geom) NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8)
          AND {st_y}(point.geom) NOT IN ('NaN'::float8,'Infinity'::float8,'-Infinity'::float8))
          FROM {st_dumppoints}(geom) AS point) finite
      FROM decoded ORDER BY ordinal""").format(**functions)
    try:
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, ([item[2] for item in batch],))
            validated = cursor.fetchmany(BATCH_ROWS + 1)
    except psycopg.Error:
        raise V4Error("geometry_invalid", "A native geometry cannot be decoded by PostGIS.",
                      "Restore a valid original supported line geometry.") from None
    require(len(validated) == len(batch), detail="The geometry validation batch did not reconcile.")
    kinds = ("LINESTRING", "MULTILINESTRING") if layer == "openUSRN" else ("LINESTRING",)
    for index, (native, typed, wkb, envelope) in enumerate(batch):
        result = validated[index]
        require(result["ordinal"] == index + 1 and result["valid"] and not result["empty"]
                and result["dimensions"] == 2 and result["kind"] in kinds and result["finite"]
                and result["wkb_size"] == len(wkb), "geometry_invalid",
                "A native geometry is invalid, unsupported, non-finite or has trailing bytes.",
                "Restore a complete valid two-dimensional source line.")
        require(envelope is None or (envelope[0] <= result["min_x"] <= result["max_x"] <= envelope[1]
                and envelope[2] <= result["min_y"] <= result["max_y"] <= envelope[3]), "geometry_invalid",
                "A GeoPackage envelope does not contain its geometry.", "Restore consistent envelope and geometry bytes.")
        require(0 <= result["min_x"] <= result["max_x"] <= 700000
                and 0 <= result["min_y"] <= result["max_y"] <= 1300000,
                "coordinate_invalid", "A native geometry exceeds the supported GB delivery extent.",
                "Restore coordinates within the published national-grid extent.")
        typed["geometry_ewkb"] = result["ewkb"]
    return batch


def read_rows(path, *, product, member, layer, release, connection):
    """Yield (logical row, original SQLite values, typed fields) in feature-key order.

    SQLite values retain bytes and real numbers; registry JSON encoding remains a
    separate explicit integration contract. The caller owns the PostGIS connection.
    """
    require(release == expected_release(product), "unsupported_source_release",
            "The GeoPackage release does not match the audited source.", "Select the reviewed product vintage.")
    require((member, layer) == expected_member(product), "source_roster_mismatch",
            "The GeoPackage member or selected feature layer is unsupported.", "Select the audited street or road-link layer.")
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and not any(Path(str(path) + suffix).exists()
            for suffix in ("-wal", "-shm", "-journal")), "source_not_immutable",
            "The GeoPackage input is not a standalone immutable file.", "Use the reviewed original immutable member.")
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as source:
            source.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_ROW_BYTES)
            source.execute("PRAGMA trusted_schema=OFF")
            source.execute("PRAGMA query_only=ON")
            source.execute("PRAGMA cache_size=-2048")
            source.execute("PRAGMA mmap_size=0")
            _metadata(source, product)
            functions = _postgis_functions(connection)
            source.row_factory = sqlite3.Row
            key = COLUMNS[layer][0][0]
            cursor = source.execute(f'SELECT * FROM "{layer}" ORDER BY "{key}"')
            number = 0
            while rows := cursor.fetchmany(BATCH_ROWS):
                batch = []
                for row in rows:
                    native = dict(row)
                    typed = _native_row(native, layer)
                    wkb, envelope = geometry_payload(native["geometry"])
                    batch.append((native, typed, wkb, envelope))
                for native, typed, _, _ in _validate_batch(connection, batch, functions, layer):
                    number += 1
                    yield number, native, typed
    except (sqlite3.Error, UnicodeError, OSError):
        raise V4Error("schema_mismatch", "The native GeoPackage cannot be read under its bounded source contract.",
                      "Restore the reviewed immutable database and schema.") from None
