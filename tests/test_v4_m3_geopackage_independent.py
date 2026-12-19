"""Independent invented GeoPackages built from the retained publisher metadata.

The fixture encoder deliberately does not import the reader's declarations or
the implementation author's fixture helpers. No publisher features are read.
"""
from contextlib import ExitStack, closing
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
from pipeline.v4.adapters import native_geopackage
from pipeline.v4.errors import V4Error


PRODUCTS = {
    "os_open_usrn": ("OpenUSRN", "osopenusrn_202612.gpkg", "openUSRN", {
        "publication_month": "2026-12", "source_product": "OS MasterMap Highways Network",
        "source_publication_month": "2026-12"}),
    "os_open_roads": ("OpenRoads", "Data/oproad_gb.gpkg", "road_link", {
        "publication_month": "2026-10"}),
}
POINTS = ((300000., 400000.), (300003., 400004.))


def wkb_line(points=POINTS, *, endian="<", kind=2):
    return (struct.pack(endian + "BII", int(endian == "<"), kind, len(points))
            + b"".join(struct.pack(endian + "d" * len(point), *point) for point in points))


def wkb_multi(*children, endian="<"):
    return struct.pack(endian + "BII", int(endian == "<"), 5, len(children)) + b"".join(children)


def geopackage_geometry(wkb=None, *, endian="<", envelope=None, srid=27700, flags=None):
    if flags is None:
        flags = int(endian == "<") | (2 if envelope is not None else 0)
    return (b"GP\x00" + bytes([flags]) + struct.pack(endian + "i", srid)
            + (struct.pack(endian + "4d", *envelope) if envelope is not None else b"")
            + (wkb_line() if wkb is None else wkb))


def invented_feature(product, key=17, geometry=None):
    geometry = geopackage_geometry() if geometry is None else geometry
    if product == "os_open_usrn":
        return {"id": key, "geometry": geometry, "usrn": 987654,
                "street_type": "Officially Described Street"}
    return {
        "fid": key, "geometry": geometry, "id": "{11111111-2222-3333-4444-555555555555}",
        "fictitious": 0, "road_classification": "Unclassified", "road_function": "Minor Road",
        "form_of_way": "Single Carriageway", "road_classification_number": "A987",
        "name_1": "Ffordd Brawf", "name_1_lang": "cym", "name_2": "Test Lane", "name_2_lang": "eng",
        "road_structure": None, "length": 5.0, "length_uom": "m", "loop": 0,
        "primary_route": 0, "trunk_road": 0,
        "start_node": "{21111111-2222-3333-4444-555555555555}",
        "end_node": "{31111111-2222-3333-4444-555555555555}",
        "road_number_toid": "osgb1111111111111111", "road_name_toid": "osgb2222222222222222",
    }


def write_invented_package(path, product="os_open_usrn", features=None):
    source, _, layer, _ = PRODUCTS[product]
    report = json.loads((ROOT / "docs/spec/pipeline_v4/m3/source-audit-evidence"
                         / (source + "-current-gpkg-schema.json")).read_text())
    metadata = next(member["schema"] for member in report["members"] if member["name"].endswith(".gpkg"))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.executescript("""
            PRAGMA application_id=1196444487;
            PRAGMA user_version=10300;
            CREATE TABLE gpkg_contents(table_name TEXT,data_type TEXT,identifier TEXT,description TEXT,
                last_change TEXT,min_x REAL,min_y REAL,max_x REAL,max_y REAL,srs_id INTEGER);
            CREATE TABLE gpkg_geometry_columns(table_name TEXT,column_name TEXT,geometry_type_name TEXT,
                srs_id INTEGER,z INTEGER,m INTEGER);
            CREATE TABLE gpkg_spatial_ref_sys(srs_name TEXT,srs_id INTEGER,organization TEXT,
                organization_coordsys_id INTEGER,definition TEXT,description TEXT);
        """)
        for table in ("gpkg_contents", "gpkg_geometry_columns", "gpkg_spatial_ref_sys"):
            for row in metadata[table]:
                names = ",".join('"' + name + '"' for name in row)
                placeholders = ",".join("?" for _ in row)
                connection.execute(f'INSERT INTO "{table}" ({names}) VALUES ({placeholders})', list(row.values()))
        for table, columns in metadata["table_columns"].items():
            declarations = [f'"{column["name"]}" {column["type"]}'
                            + (" NOT NULL" if column["notnull"] else "")
                            + (" PRIMARY KEY" if column["pk"] else "") for column in columns]
            connection.execute(f'CREATE TABLE "{table}" ({",".join(declarations)})')
        for row in [invented_feature(product)] if features is None else features:
            names = ",".join('"' + name + '"' for name in row)
            placeholders = ",".join("?" for _ in row)
            connection.execute(f'INSERT INTO "{layer}" ({names}) VALUES ({placeholders})', list(row.values()))
    return path


@unittest.skipUnless(os.environ.get("V4_TEST_POSTGRES_BIN"), "requires an owned PostgreSQL/PostGIS test cluster")
class IndependentGeoPackageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import harness
        import psycopg
        cls.resources = ExitStack()
        cls.addClassCleanup(cls.resources.close)
        database = cls.resources.enter_context(harness.postgres(Path(os.environ["V4_TEST_POSTGRES_BIN"])))
        cls.connection = cls.resources.enter_context(psycopg.connect(database["dsn"], autocommit=True))
        cls.connection.execute("CREATE EXTENSION postgis")
        cls.connection.execute("SET search_path=pg_catalog")

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.sequence = 0

    def package(self, product="os_open_usrn", features=None):
        self.sequence += 1
        return write_invented_package(self.root / f"invented-{self.sequence}.gpkg", product, features)

    def read(self, path, product="os_open_usrn"):
        _, member, layer, release = PRODUCTS[product]
        return native_geopackage.read_rows(path, product=product, member=member, layer=layer,
                                          release=release, connection=self.connection)

    def assert_rejected(self, path, product="os_open_usrn", codes=("geometry_invalid",)):
        before = hashlib.sha256(path.read_bytes()).digest()
        with self.assertRaises(V4Error) as caught:
            list(self.read(path, product))
        self.assertIn(caught.exception.code, codes)
        self.assertNotIn("private-marker", str(caught.exception))
        self.assertEqual(hashlib.sha256(path.read_bytes()).digest(), before)

    def test_snapshot_feature_keys_and_original_native_values_survive_repeated_reads(self):
        for product in PRODUCTS:
            features = [invented_feature(product, key) for key in (50, -5, 0, 9)]
            path = self.package(product, features)
            before = hashlib.sha256(path.read_bytes()).digest()
            with self.subTest(product=product):
                result = list(self.read(path, product))
                self.assertEqual([row[0] for row in result], [1, 2, 3, 4])
                self.assertEqual([row[2]["feature_id"] for row in result], ["-5", "0", "9", "50"])
                self.assertEqual([row[1] for row in result], sorted(features, key=lambda row: row.get("fid", row.get("id"))))
                self.assertEqual(result, list(self.read(path, product)))
                self.assertEqual(hashlib.sha256(path.read_bytes()).digest(), before)
                self.assertIsInstance(result[0][1]["geometry"], bytes)
                if product == "os_open_roads":
                    self.assertIsInstance(result[0][1]["length"], float)
                    self.assertNotEqual(result[0][2]["segment_id"], result[0][2]["whole_road_toid"])
                self.assertEqual(list(self.root.glob("*-journal")), [])
                self.assertEqual(list(self.root.glob("*-wal")), [])

    def test_header_and_body_byte_orders_preserve_geometry_with_or_without_envelope(self):
        expected = "0102000020346c000002000000" + struct.pack("<4d", 300000., 400000., 300003., 400004.).hex()
        for header in ("<", ">"):
            for body in ("<", ">"):
                for envelope in (None, (300000., 300003., 400000., 400004.)):
                    with self.subTest(header=header, body=body, envelope=envelope):
                        blob = geopackage_geometry(wkb_line(endian=body), endian=header, envelope=envelope)
                        path = self.package(features=[invented_feature("os_open_usrn", geometry=blob)])
                        typed = list(self.read(path))[0][2]
                        self.assertEqual(typed["geometry_ewkb"], expected)

    def test_supported_delivery_grid_boundaries_are_admitted(self):
        for product in PRODUCTS:
            for points in (((0., 0.), (1., 1.)), ((699999., 1299999.), (700000., 1300000.))):
                with self.subTest(product=product, points=points):
                    blob = geopackage_geometry(wkb_line(points))
                    path = self.package(product, [invented_feature(product, geometry=blob)])
                    self.assertEqual(len(list(self.read(path, product))), 1)

    def test_finite_geometry_outside_supported_delivery_grid_is_rejected(self):
        # Delivery bounds, not a mathematical projection domain or territory proof.
        for product in PRODUCTS:
            for outside in ((-0.01, 400000.), (700000.01, 400000.), (300000., -0.01),
                            (300000., 1300000.01), (1e9, 1e9)):
                with self.subTest(product=product, outside=outside):
                    blob = geopackage_geometry(wkb_line((POINTS[0], outside)))
                    path = self.package(product, [invented_feature(product, geometry=blob)])
                    self.assert_rejected(path, product, ("coordinate_invalid",))

    def test_wrapper_flags_srid_dimensions_and_envelope_are_not_silently_repaired(self):
        valid = geopackage_geometry()
        bodies = [b"", valid[:7], b"XX" + valid[2:], valid[:2] + b"\x01" + valid[3:],
                  geopackage_geometry(srid=4326), geopackage_geometry(srid=-1),
                  geopackage_geometry(envelope=(300004., 300000., 400000., 400004.)),
                  geopackage_geometry(envelope=(300000., math.inf, 400000., 400004.)),
                  geopackage_geometry(envelope=(300000., 300002., 400000., 400004.))]
        bodies += [geopackage_geometry(flags=flag) for flag in (0x11, 0x21, 0x41, 0x81, 5, 7, 9, 11, 13, 15)]
        bodies += [geopackage_geometry(wkb_line(((1., 2., 3.), (4., 5., 6.)), kind=kind))
                   for kind in (1002, 2002, 3002)]
        for index, blob in enumerate(bodies):
            with self.subTest(index=index):
                path = self.package(features=[invented_feature("os_open_usrn", geometry=blob)])
                self.assert_rejected(path, codes=("geometry_invalid", "crs_mismatch"))

    def test_malformed_nested_wkb_nonfinite_points_and_trailing_bytes_fail(self):
        ordinary = wkb_line()
        point = struct.pack("<BIdd", 1, 1, *POINTS[0])
        nested_srid = struct.pack("<BII", 1, 0x20000002, 4326) + ordinary[5:]
        bodies = [ordinary[:-1], ordinary + b"private-marker", wkb_line(()), wkb_line((POINTS[0],)),
                  struct.pack("<BII", 1, 2, 0xFFFFFFFF), struct.pack("<BII", 1, 5, 0xFFFFFFFF),
                  wkb_multi(), wkb_multi(point), wkb_multi(wkb_multi(ordinary)),
                  wkb_multi(bytes([2]) + ordinary[1:]), wkb_multi(nested_srid),
                  wkb_multi(wkb_line(((1., 2., 3.), (4., 5., 6.)), kind=1002)),
                  wkb_multi(ordinary + b"private-marker")]
        bodies += [wkb_line((POINTS[0], (value, 400004.))) for value in (math.nan, math.inf, -math.inf)]
        for index, body in enumerate(bodies):
            with self.subTest(index=index):
                path = self.package(features=[invented_feature("os_open_usrn", geometry=geopackage_geometry(body))])
                self.assert_rejected(path)

    def test_multiline_family_is_preserved_only_for_open_usrn(self):
        blob = geopackage_geometry(wkb_multi(wkb_line(), wkb_line(endian=">")))
        path = self.package(features=[invented_feature("os_open_usrn", geometry=blob)])
        self.assertTrue(list(self.read(path))[0][2]["geometry_ewkb"].startswith("0105000020346c0000"))
        path = self.package("os_open_roads", [invented_feature("os_open_roads", geometry=blob)])
        self.assert_rejected(path, "os_open_roads")

    def test_duplicate_or_contradictory_consumed_metadata_and_schema_are_rejected(self):
        mutations = [
            "INSERT INTO gpkg_contents SELECT * FROM gpkg_contents",
            "INSERT INTO gpkg_spatial_ref_sys SELECT * FROM gpkg_spatial_ref_sys WHERE srs_id=27700",
            "UPDATE gpkg_spatial_ref_sys SET organization_coordsys_id=4326 WHERE srs_id=27700",
            "UPDATE gpkg_spatial_ref_sys SET definition='private-marker' WHERE srs_id=27700",
            "UPDATE gpkg_geometry_columns SET geometry_type_name='MULTILINESTRING'",
            "UPDATE gpkg_geometry_columns SET m=0",
            "ALTER TABLE openUSRN ADD COLUMN generated_name TEXT GENERATED ALWAYS AS ('unused') VIRTUAL",
            "ALTER TABLE openUSRN RENAME COLUMN usrn TO street_identifier",
            "ALTER TABLE openUSRN RENAME TO original; CREATE VIEW openUSRN AS SELECT * FROM original",
        ]
        for index, mutation in enumerate(mutations):
            with self.subTest(index=index):
                path = self.package()
                with closing(sqlite3.connect(path)) as source, source:
                    source.executescript(mutation)
                self.assert_rejected(path, codes=("schema_mismatch", "crs_mismatch"))

    def test_street_types_and_road_aliases_remain_distinct_and_unknown_tokens_fail(self):
        for street_type in ("Designated Street Name", "Officially Described Street", "Numbered Street",
                            "Unofficial Street Name", "Street for addressing purposes only"):
            row = invented_feature("os_open_usrn")
            row["street_type"] = street_type
            typed = list(self.read(self.package(features=[row])))[0][2]
            self.assertEqual(typed["street_type"], street_type)
            self.assertNotIn("display_name", typed)
            self.assertNotIn("street_status", typed)
        for unknown in (None, "1", "Designated street name", "private-marker"):
            row = invented_feature("os_open_usrn")
            row["street_type"] = unknown
            self.assert_rejected(self.package(features=[row]), codes=("schema_mismatch",))
        row = invented_feature("os_open_roads")
        typed = list(self.read(self.package("os_open_roads", [row]), "os_open_roads"))[0][2]
        self.assertEqual((typed["display_name"], typed["language"]), ("Ffordd Brawf", "cym"))
        self.assertEqual((typed["alternative_display_name"], typed["alternative_language"]), ("Test Lane", "eng"))
        row.update(name_1=None, name_1_lang=None, name_2=None, name_2_lang=None, road_name_toid=None)
        typed = list(self.read(self.package("os_open_roads", [row]), "os_open_roads"))[0][2]
        self.assertIsNone(typed["display_name"])
        self.assertIsNone(typed["whole_road_toid"])
        self.assertEqual(typed["numbered_road_toid"], "osgb1111111111111111")
        self.assertNotIn("A987", typed.values())
        row["name_1_lang"] = "private-marker"
        self.assert_rejected(self.package("os_open_roads", [row]), "os_open_roads", ("schema_mismatch",))

    def test_late_bad_row_stops_before_its_batch_without_modifying_the_source(self):
        features = [invented_feature("os_open_usrn", key) for key in range(1, 35)]
        features[-1]["geometry"] = b"private-marker"
        path = self.package(features=features)
        before = hashlib.sha256(path.read_bytes()).digest()
        reader = self.read(path)
        self.assertEqual([next(reader)[0] for _ in range(32)], list(range(1, 33)))
        with self.assertRaises(V4Error) as caught:
            next(reader)
        self.assertNotIn("private-marker", str(caught.exception))
        self.assertIsNone(reader.gi_frame)
        self.assertEqual(hashlib.sha256(path.read_bytes()).digest(), before)
        self.assertEqual(self.connection.execute("SELECT 1").fetchone(), (1,))

    def test_oversized_source_row_and_active_sidecars_are_refused_without_mutation(self):
        row = invented_feature("os_open_usrn", geometry=b"private-marker" + b"x" * (1024 * 1024))
        self.assert_rejected(self.package(features=[row]), codes=("schema_mismatch", "geometry_invalid"))
        for suffix in ("-wal", "-shm", "-journal"):
            path = self.package()
            sidecar = Path(str(path) + suffix)
            sidecar.write_bytes(b"private-marker")
            self.assert_rejected(path, codes=("source_not_immutable",))
            self.assertEqual(sidecar.read_bytes(), b"private-marker")


if __name__ == "__main__":
    unittest.main()
