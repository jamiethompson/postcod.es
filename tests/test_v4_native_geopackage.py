"""Invented native GeoPackages; schema comes from the retained metadata audit."""
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import struct
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
sys.path.insert(0, str(ROOT / "scripts/v4_registry"))
from pipeline.v4.adapters import native_geopackage as gpkg
from pipeline.v4.errors import V4Error


RELEASES = {"os_open_usrn": {"publication_month": "2026-12", "source_product": "OS MasterMap Highways Network",
                            "source_publication_month": "2026-12"},
            "os_open_roads": {"publication_month": "2026-10"}}


def package_metadata(product):
    name = "OpenUSRN" if product == "os_open_usrn" else "OpenRoads"
    report = json.loads((ROOT / f"docs/spec/pipeline_v4/m3/source-audit-evidence/{name}-current-gpkg-schema.json").read_text())
    return next(item["schema"] for item in report["members"] if item["name"].endswith(".gpkg"))


def line(points=((1., 2.), (3., 4.)), *, endian="<", kind=2):
    return struct.pack(endian + "BII", int(endian == "<"), kind, len(points)) + b"".join(
        struct.pack(endian + "dd", *point) for point in points)


def multiline(*parts, endian="<"):
    return struct.pack(endian + "BII", int(endian == "<"), 5, len(parts)) + b"".join(parts)


def wrapped(wkb=None, *, envelope=(1., 3., 2., 4.), endian="<", flags=None, srid=27700):
    indicator = 1 if envelope is not None else 0
    if flags is None:
        flags = indicator * 2 + int(endian == "<")
    return b"GP\x00" + bytes([flags]) + struct.pack(endian + "i", srid) + (
        struct.pack(endian + "4d", *envelope) if envelope is not None else b"") + (line() if wkb is None else wkb)


def record(product="os_open_usrn", *, key=7, geometry=None):
    if product == "os_open_usrn":
        return {"id": key, "geometry": wrapped() if geometry is None else geometry,
                "usrn": 123456, "street_type": "Designated Street Name"}
    return {"fid": key, "geometry": wrapped() if geometry is None else geometry,
            "id": "{12345678-1234-1234-1234-123456789abc}", "fictitious": 0,
            "road_classification": "Unclassified", "road_function": "Minor Road", "form_of_way": "Single Carriageway",
            "road_classification_number": None, "name_1": "Ffordd Ddychmygol", "name_1_lang": "cym",
            "name_2": "Invented Road", "name_2_lang": "eng", "road_structure": None, "length": 2.828,
            "length_uom": "m", "loop": 0, "primary_route": 0, "trunk_road": 0,
            "start_node": "{22345678-1234-1234-1234-123456789abc}",
            "end_node": "{32345678-1234-1234-1234-123456789abc}", "road_number_toid": None,
            "road_name_toid": "osgb1234567890123456"}


def build_package(path, product="os_open_usrn", rows=None):
    metadata = package_metadata(product)
    selected = "openUSRN" if product == "os_open_usrn" else "road_link"
    with sqlite3.connect(path) as connection:
        connection.executescript('''PRAGMA application_id=1196444487; PRAGMA user_version=10300;
          CREATE TABLE gpkg_contents(table_name TEXT,data_type TEXT,identifier TEXT,description TEXT,last_change TEXT,
            min_x REAL,min_y REAL,max_x REAL,max_y REAL,srs_id INTEGER);
          CREATE TABLE gpkg_geometry_columns(table_name TEXT,column_name TEXT,geometry_type_name TEXT,srs_id INTEGER,z INTEGER,m INTEGER);
          CREATE TABLE gpkg_spatial_ref_sys(srs_name TEXT,srs_id INTEGER,organization TEXT,organization_coordsys_id INTEGER,definition TEXT,description TEXT);
        ''')
        for table in ("gpkg_contents", "gpkg_geometry_columns", "gpkg_spatial_ref_sys"):
            for row in metadata[table]:
                keys = ",".join('"' + key + '"' for key in row)
                connection.execute(f'INSERT INTO "{table}" ({keys}) VALUES ({",".join("?" for _ in row)})', list(row.values()))
        for table, fields in metadata["table_columns"].items():
            columns = [f'"{field["name"]}" {field["type"]}' + (" NOT NULL" if field["notnull"] else "")
                       + (" PRIMARY KEY" if field["pk"] else "") for field in fields]
            connection.execute(f'CREATE TABLE "{table}" ({",".join(columns)})')
        for row in [record(product)] if rows is None else rows:
            keys = ",".join('"' + key + '"' for key in row)
            connection.execute(f'INSERT INTO "{selected}" ({keys}) VALUES ({",".join("?" for _ in row)})', list(row.values()))
    return path


class GeometryWrapperTests(unittest.TestCase):
    def test_big_and_little_endian_headers_do_not_assume_wkb_byte_order(self):
        for header_endian in ("<", ">"):
            for body_endian in ("<", ">"):
                for envelope in (None, (1., 3., 2., 4.)):
                    with self.subTest(header=header_endian, body=body_endian, envelope=envelope):
                        wkb = line(endian=body_endian)
                        self.assertEqual(gpkg.geometry_payload(wrapped(wkb, envelope=envelope, endian=header_endian)), (wkb, envelope))

    def test_unsupported_headers_flags_crs_and_envelopes_are_redacted(self):
        valid = wrapped()
        cases = [None, "secret", b"GP", b"AB" + valid[2:], valid[:2] + b"\x01" + valid[3:],
                 wrapped(srid=4326), wrapped(envelope=(3., 1., 2., 4.)), wrapped(envelope=(1., math.inf, 2., 4.)),
                 valid[:20], valid[:40] + b"\x02" + valid[41:], valid + b"x" * gpkg.MAX_ROW_BYTES]
        cases.extend(wrapped(flags=flag) for flag in (0x10, 0x20, 0x40, 0x80, 5, 7, 9, 11, 13, 15))
        cases.extend(wrapped(line(kind=kind)) for kind in (1, 3, 4, 6, 7, 1002, 2002, 3002, 0x20000002))
        for index, value in enumerate(cases):
            with self.subTest(index=index), self.assertRaises(V4Error) as caught:
                gpkg.geometry_payload(value)
            self.assertNotIn("secret", str(caught.exception))

    def test_schema_matches_captured_columns_and_current_crs(self):
        for product in RELEASES:
            metadata = package_metadata(product)
            with tempfile.TemporaryDirectory() as temporary:
                path = build_package(Path(temporary) / "invented.gpkg", product)
                with sqlite3.connect(path) as connection:
                    gpkg._metadata(connection, product)
                for layer, fields in metadata["table_columns"].items():
                    self.assertEqual(tuple((item["name"], item["type"]) for item in fields), gpkg.COLUMNS[layer])
                crs = next(item for item in metadata["gpkg_spatial_ref_sys"] if item["srs_id"] == 27700)
                self.assertEqual(crs["definition"], gpkg.BNG_DEFINITION)

    def test_metadata_release_and_layer_fail_before_geometry_connection(self):
        mutations = ["DELETE FROM gpkg_geometry_columns", "UPDATE gpkg_geometry_columns SET z=0",
                     "UPDATE gpkg_geometry_columns SET geometry_type_name='MULTILINESTRING'",
                     "UPDATE gpkg_contents SET srs_id=4326", "UPDATE gpkg_spatial_ref_sys SET definition='wrong' WHERE srs_id=27700",
                     "INSERT INTO gpkg_geometry_columns SELECT * FROM gpkg_geometry_columns",
                     "INSERT INTO gpkg_spatial_ref_sys SELECT * FROM gpkg_spatial_ref_sys WHERE srs_id=27700",
                     "ALTER TABLE openUSRN ADD COLUMN street_name TEXT", "PRAGMA application_id=0",
                     "PRAGMA user_version=10500", "ALTER TABLE openUSRN RENAME TO missing"]
        for mutation in mutations:
            with tempfile.TemporaryDirectory() as temporary:
                path = build_package(Path(temporary) / "invented.gpkg")
                with sqlite3.connect(path) as connection:
                    connection.execute(mutation)
                with self.subTest(mutation=mutation), self.assertRaises(V4Error):
                    list(gpkg.read_rows(path, product="os_open_usrn", member="osopenusrn_202612.gpkg", layer="openUSRN",
                                        release=RELEASES["os_open_usrn"], connection=None))
        with tempfile.TemporaryDirectory() as temporary:
            path = build_package(Path(temporary) / "invented.gpkg")
            args = dict(product="os_open_usrn", member="osopenusrn_202612.gpkg", layer="openUSRN",
                        release=RELEASES["os_open_usrn"], connection=None)
            for field, value in (("release", {"publication_month": "2026-02"}), ("layer", "road_node"), ("member", "wrong.gpkg")):
                with self.subTest(field=field), self.assertRaises(V4Error):
                    list(gpkg.read_rows(path, **{**args, field: value}))
            Path(str(path) + "-wal").write_bytes(b"uncommitted")
            with self.assertRaises(V4Error):
                list(gpkg.read_rows(path, **args))


@unittest.skipUnless(os.environ.get("V4_TEST_POSTGRES_BIN"), "requires isolated PostgreSQL/PostGIS")
class NativeGeoPackagePostgisTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import harness
        import psycopg
        cls.stack = ExitStack()
        cls.addClassCleanup(cls.stack.close)
        cls.lab = cls.stack.enter_context(harness.postgres(Path(os.environ["V4_TEST_POSTGRES_BIN"])))
        cls.connection = cls.stack.enter_context(psycopg.connect(cls.lab["dsn"], autocommit=True))
        cls.connection.execute("CREATE EXTENSION postgis")
        cls.connection.execute("SET search_path=pg_catalog")

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def reader(self, path, product="os_open_usrn", connection=None):
        return gpkg.read_rows(path, product=product, member="osopenusrn_202612.gpkg" if product == "os_open_usrn" else "Data/oproad_gb.gpkg",
                              layer="openUSRN" if product == "os_open_usrn" else "road_link",
                              release=RELEASES[product], connection=connection or self.connection)

    def test_original_keys_native_types_and_duplicate_evidence_are_preserved_in_order(self):
        for product in RELEASES:
            rows = [record(product, key=key) for key in (20, 2, 10)]
            path = build_package(self.root / f"{product}.gpkg", product, rows)
            before = hashlib.sha256(path.read_bytes()).hexdigest()
            result = list(self.reader(path, product))
            with self.subTest(product=product):
                self.assertEqual([item[0] for item in result], [1, 2, 3])
                self.assertEqual([item[2]["feature_id"] for item in result], ["2", "10", "20"])
                self.assertEqual(result[0][1], rows[1])
                self.assertIsInstance(result[0][1]["geometry"], bytes)
                self.assertEqual(result, list(self.reader(path, product)))
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)
                self.assertFalse(Path(str(path) + "-wal").exists())
                self.assertEqual(result[0][2]["crs"], "EPSG:27700")
                if product == "os_open_usrn":
                    self.assertEqual(result[0][2]["usrn"], 123456)
                    self.assertNotIn("display_name", result[0][2])
                    self.assertNotIn("street_status", result[0][2])
                else:
                    self.assertIsInstance(result[0][1]["length"], float)
                    self.assertNotIn("postcode_norm", result[0][2])
                    self.assertNotIn("usrn", result[0][2])
                    self.assertEqual(result[0][2]["whole_road_toid"], "osgb1234567890123456")
                    self.assertNotEqual(result[0][2]["segment_id"], result[0][2]["whole_road_toid"])

    def test_line_families_endianness_and_optional_envelopes_use_postgis(self):
        for index, blob in enumerate((wrapped(line(endian=">"), endian="<"), wrapped(line(), endian=">"),
                                      wrapped(multiline(line(), line(endian=">"))), wrapped(envelope=None))):
            path = build_package(self.root / f"valid-{index}.gpkg", rows=[record(geometry=blob)])
            with self.subTest(index=index):
                typed = list(self.reader(path))[0][2]
                self.assertTrue(typed["geometry_ewkb"].startswith("01"))
        path = build_package(self.root / "road-multi.gpkg", "os_open_roads", [record("os_open_roads", geometry=wrapped(multiline(line())))])
        with self.assertRaises(V4Error):
            list(self.reader(path, "os_open_roads"))

    def test_invalid_impossible_nonfinite_empty_and_trailing_geometries_fail(self):
        cases = [wrapped(line(points=())), wrapped(line(points=((1., 2.),))), wrapped(line())[:-3], wrapped(line() + b"trailing"),
                 wrapped(line(points=((1., 2.), (math.nan, 4.))), envelope=None),
                 wrapped(line(points=((1., 2.), (math.inf, 4.))), envelope=None),
                 wrapped(envelope=(1., 2., 2., 4.)), wrapped(multiline(), envelope=None),
                 wrapped(line(kind=1002), envelope=None)]
        for index, geometry in enumerate(cases):
            path = build_package(self.root / f"bad-{index}.gpkg", rows=[record(geometry=geometry)])
            with self.subTest(index=index), self.assertRaises(V4Error) as caught:
                list(self.reader(path))
            self.assertEqual(caught.exception.code, "geometry_invalid")

    def test_unnamed_roads_keep_names_languages_and_route_identifiers_separate(self):
        named = record("os_open_roads")
        unnamed = record("os_open_roads", key=8)
        unnamed.update(name_1=None, name_1_lang=None, name_2="", name_2_lang=None,
                       road_name_toid=None, road_classification_number="A999", road_number_toid="osgb2234567890123456")
        path = build_package(self.root / "names.gpkg", "os_open_roads", [named, unnamed])
        result = list(self.reader(path, "os_open_roads"))
        self.assertEqual(result[0][2]["display_name"], "Ffordd Ddychmygol")
        self.assertEqual(result[0][2]["language"], "cym")
        self.assertEqual(result[0][2]["alternative_display_name"], "Invented Road")
        self.assertEqual(result[0][2]["alternative_language"], "eng")
        self.assertIsNone(result[1][2]["display_name"])
        self.assertIsNone(result[1][2]["whole_road_toid"])
        self.assertEqual(result[1][2]["numbered_road_toid"], "osgb2234567890123456")
        self.assertNotIn("A999", result[1][2].values())

    def test_invalid_native_values_and_oversized_rows_are_refused(self):
        cases = [("os_open_usrn", "usrn", 0), ("os_open_usrn", "usrn", None), ("os_open_usrn", "usrn", 1.5),
                 ("os_open_usrn", "geometry", None), ("os_open_usrn", "street_type", "1"), ("os_open_usrn", "street_type", None),
                 ("os_open_roads", "id", "osgb1234567890123456"), ("os_open_roads", "road_name_toid", "guid-not-toid"),
                 ("os_open_roads", "name_1_lang", "unknown"), ("os_open_roads", "loop", 2),
                 ("os_open_roads", "length", math.inf), ("os_open_roads", "name_1", "secret\x00name"),
                 ("os_open_roads", "name_1", "x" * 4097), ("os_open_roads", "geometry", b"x" * (1024 * 1024 + 1))]
        for index, (product, field, value) in enumerate(cases):
            row = record(product); row[field] = value
            path = build_package(self.root / f"value-{index}.gpkg", product, [row])
            with self.subTest(product=product, field=field), self.assertRaises(V4Error) as caught:
                list(self.reader(path, product))
            self.assertNotIn("secret", str(caught.exception))

    def test_empty_sources_and_explicit_reader_close_preserve_read_only_ownership(self):
        empty = build_package(self.root / "empty.gpkg", rows=[])
        self.assertEqual(list(self.reader(empty)), [])
        path = build_package(self.root / "paused.gpkg", rows=[record(key=key) for key in range(1, 34)])
        reader = self.reader(path)
        next(reader)
        source = reader.gi_frame.f_locals["source"]
        with self.assertRaises(sqlite3.OperationalError):
            source.execute("CREATE TABLE forbidden(value INTEGER)")
        reader.close()
        with self.assertRaises(sqlite3.ProgrammingError):
            source.execute("SELECT 1")
        self.assertEqual(self.connection.execute("SELECT 1").fetchone(), (1,))

    def test_geometry_validation_uses_bounded_batches_and_stops_before_later_rows(self):
        rows = [record(key=index) for index in range(1, 66)]
        rows[-1]["geometry"] = b"bad later row"
        path = build_package(self.root / "batch.gpkg", rows=rows)
        actual = self.connection
        calls = []
        class CountedConnection:
            def cursor(self, *args, **kwargs):
                cursor = actual.cursor(*args, **kwargs)
                class CountedCursor:
                    def __enter__(self):
                        cursor.__enter__()
                        return self
                    def __exit__(self, *exc):
                        return cursor.__exit__(*exc)
                    def execute(self, query, parameters=None):
                        if parameters is not None:
                            calls.append(len(parameters[0]))
                        return cursor.execute(query, parameters)
                    def fetchmany(self, size):
                        if size > gpkg.BATCH_ROWS + 1:
                            raise AssertionError("An unbounded database fetch was attempted")
                        return cursor.fetchmany(size)
                return CountedCursor()
        reader = self.reader(path, connection=CountedConnection())
        self.assertEqual(next(reader)[0], 1)
        self.assertEqual(calls, [32])
        for index in range(2, 33):
            self.assertEqual(next(reader)[0], index)
        self.assertEqual(calls, [32])
        self.assertEqual(next(reader)[0], 33)
        self.assertEqual(calls, [32, 32])
        for index in range(34, 65):
            self.assertEqual(next(reader)[0], index)
        with self.assertRaises(V4Error):
            next(reader)
        self.assertEqual(calls, [32, 32])


if __name__ == "__main__":
    unittest.main()
