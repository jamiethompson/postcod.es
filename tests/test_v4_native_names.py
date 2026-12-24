"""Invented Open Names tiles under the captured native schema."""
import csv
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
from pipeline.v4.adapters import native_names
from pipeline.v4.errors import V4Error


def header_bytes():
    return b"\xef\xbb\xbf" + (",".join(native_names.HEADER) + "\r\n").encode()


def record(**changes):
    row = dict.fromkeys(native_names.HEADER, "")
    row.update(ID="osgb1000000000000001", NAMES_URI="http://example.invalid/names/1",
               NAME1="O’Brien Road", TYPE="transportNetwork", LOCAL_TYPE="Named Road",
               GEOMETRY_X="400000", GEOMETRY_Y="300000", MOST_DETAIL_VIEW_RES="1000",
               LEAST_DETAIL_VIEW_RES="25000", POSTCODE_DISTRICT="AB1", COUNTRY="England",
               COUNTRY_URI="http://example.invalid/country/england")
    row.update(changes)
    return row


def tile_bytes(rows, bom=True):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerows([row[key] for key in native_names.HEADER] for row in rows)
    return (b"\xef\xbb\xbf" if bom else b"") + stream.getvalue().encode()


class BoundedStream(io.BytesIO):
    def read(self, *args):
        raise AssertionError("Unbounded source read")

    def readline(self, limit=-1):
        if not 0 < limit <= 65537:
            raise AssertionError("Unbounded physical-line read")
        return super().readline(limit)


class NativeNamesTests(unittest.TestCase):
    def reader(self, body, **kwargs):
        args = dict(member="Data/HP40.csv", release={"publication_month": "2026-10"}, header=header_bytes())
        args.update(kwargs)
        return native_names.read_rows(BoundedStream(body), **args)

    def test_separate_header_and_complete_tile_roster_match_captured_evidence(self):
        evidence = json.loads((ROOT / "docs/spec/pipeline_v4/m3/source-audit-evidence/OpenNames-opname_csv_gb-schema.json").read_text())
        capture = next(value for value in evidence["inspected_members"] if value["name"] == "Doc/OS_Open_Names_Header.csv")
        self.assertEqual(list(csv.reader([capture["text"]]))[0], list(native_names.HEADER))
        expected = [value["name"] for value in evidence["members"]
                    if value["name"].startswith("Data/") and value["name"].endswith(".csv")]
        self.assertEqual(list(native_names.MEMBERS), expected)
        self.assertEqual(native_names.MEMBER_SET, frozenset(expected))
        native_names.validate_members(expected[::-1])
        for bad in (expected[:-1], expected + [expected[0]], expected[:-1] + ["Data/ZZ00.csv"]):
            with self.subTest(size=len(bad)), self.assertRaises(V4Error):
                native_names.validate_members(bad)

    def test_non_text_tile_identities_are_rejected_as_unknown_members(self):
        for member in (None, [], {'member': 'Data/HP40.csv'}):
            with self.subTest(member=member), self.assertRaises(V4Error) as caught:
                list(self.reader(tile_bytes([record()]), member=member))
            self.assertEqual(caught.exception.code, 'source_roster_mismatch')

    def test_headerless_tiles_preserve_first_record_unicode_and_logical_multiline_positions(self):
        first = record(NAME1='Heol “Dŵr”,\nO’Brien', NAME1_LANG="cym", NAME2="Water Road", NAME2_LANG="eng")
        second = record(ID="osgb1000000000000002")
        for bom in (False, True):
            with self.subTest(bom=bom):
                rows = list(self.reader(tile_bytes([first, second], bom)))
                self.assertEqual([item[0] for item in rows], [1, 2])
                self.assertEqual(rows[0][1], first)
                self.assertEqual(rows[0][2]["display_name"], first["NAME1"])
                self.assertEqual(rows[0][2]["alternative_language"], "en")
                self.assertEqual(rows, list(self.reader(tile_bytes([first, second], bom))))

    def test_postcode_second_name_must_agree_before_territory_routing(self):
        row = record(ID="AB12AA", NAME1="AB1 2AA", TYPE="other", LOCAL_TYPE="Postcode", POSTCODE_DISTRICT="")
        for alternative in ("ab12aa", "AB1  2AA", "   "):
            typed = list(self.reader(tile_bytes([row | {"NAME2": alternative}])))[0][2]
            self.assertEqual(typed["postcode_norm"], "AB12AA")
        for alternative in ("AB1 2AB", "BT1 2AA", "JE1 1AA"):
            with self.subTest(alternative=alternative), self.assertRaises(V4Error) as caught:
                list(self.reader(tile_bytes([row | {"NAME2": alternative}])))
            self.assertNotIn(alternative, str(caught.exception))

    def test_bt_primary_without_a_second_spelling_stays_redacted(self):
        row = record(ID="AB12AA", NAME1="BT1 2AA", TYPE="other",
                     LOCAL_TYPE="Postcode", POSTCODE_DISTRICT="")
        for blank in ("", "   "):
            self.assertEqual(list(self.reader(tile_bytes([row | {"NAME2": blank}]))),
                             [(1, None, {"excluded": True})])
        for second in ("AB1 2AA", "BT1 2AA", "JE1 1AA"):
            with self.subTest(second=second), self.assertRaises(V4Error) as caught:
                list(self.reader(tile_bytes([row | {"NAME2": second}])))
            for text in (row["ID"], row["NAME1"], second):
                self.assertNotIn(text, str(caught.exception))

    def test_blank_names_and_orphan_language_tags(self):
        for changes in ({"NAME1": "  "}, {"NAME2": "  ", "NAME2_LANG": "eng"}):
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([record(**changes)])))
        raw = record(NAME2="  ")
        parsed = list(self.reader(tile_bytes([raw])))[0]
        self.assertEqual(parsed[1], raw)
        self.assertIsNone(parsed[2]["alternative_name"])
        self.assertIsNone(parsed[2]["alternative_language"])

    def test_postcodes_remain_distinct_from_outward_districts(self):
        row = record(ID="AB12AA", NAME1="AB1 2AA", TYPE="other", LOCAL_TYPE="Postcode", POSTCODE_DISTRICT="")
        typed = list(self.reader(tile_bytes([row])))[0][2]
        self.assertEqual((typed["postcode_norm"], typed["postcode"]), ("AB12AA", "AB1 2AA"))
        self.assertIsNone(typed["postcode_district"])
        self.assertIsNone(typed["whole_road_toid"])
        for changes in ({"ID": "AB12AB"}, {"POSTCODE_DISTRICT": "AB1"}, {"TYPE": "transportNetwork"}):
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([row | changes])))

    def test_unknown_postcode_classifications_cannot_bypass_postcode_validation(self):
        for local_type in ("postcode", "PostCode", "POST_CODE", "Unknown"):
            row = record(ID="BT12AA", NAME1="BT1 2AA", TYPE="other", LOCAL_TYPE=local_type, POSTCODE_DISTRICT="")
            with self.subTest(local_type=local_type), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([row])))

    def test_road_sections_preserve_their_identity_and_explicit_whole_road_link(self):
        section = record(ID="ID_12345678-1234-1234-1234-123456789abc", LOCAL_TYPE="Section Of Named Road",
                         RELATED_SPATIAL_OBJECT="osgb1000000000000002")
        typed = list(self.reader(tile_bytes([section])))[0][2]
        self.assertEqual(typed["source_id"], section["ID"])
        self.assertEqual(typed["whole_road_toid"], section["RELATED_SPATIAL_OBJECT"])
        for changes in ({"ID": "osgb1000000000000001"}, {"RELATED_SPATIAL_OBJECT": ""},
                        {"RELATED_SPATIAL_OBJECT": "12345678"}):
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([section | changes])))

    def test_bt_payload_is_discarded_before_yield_and_following_rows_still_decode(self):
        excluded = [record(POSTCODE_DISTRICT="BT1", NAME1="restricted-sentinel"),
                    record(ID="BT12AA", NAME1="BT1 2AA", TYPE="other", LOCAL_TYPE="Postcode", POSTCODE_DISTRICT="")]
        for row in excluded:
            reader = self.reader(tile_bytes([record(), row, record()]))
            next(reader)
            self.assertEqual(next(reader), (2, None, {"excluded": True}))
            retained = repr(reader.gi_frame.f_locals)
            self.assertNotIn("restricted-sentinel", retained)
            self.assertNotIn("BT1 2AA", retained)
            self.assertEqual(next(reader)[0], 3)

    def test_country_context_is_explicit_and_never_inferred_from_district(self):
        for country, expected in (("England", "ENG"), ("Wales", "WLS"), ("Scotland", "SCT")):
            self.assertEqual(list(self.reader(tile_bytes([record(COUNTRY=country)])))[0][2]["country_context"], expected)
        for country in ("", "Northern Ireland", "Jersey", "Unknown"):
            with self.subTest(country=country), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([record(COUNTRY=country)])))

    def test_invalid_points_rectangles_languages_and_embedded_markers_fail(self):
        for changes in ({"GEOMETRY_X": "700001"}, {"GEOMETRY_Y": "1300001"}, {"GEOMETRY_X": "-1"},
                        {"GEOMETRY_X": "NaN"}, {"GEOMETRY_Y": "3e5"}, {"GEOMETRY_X": "400000.5"},
                        {"MBR_XMIN": "1"}, {"NAME1_LANG": "fra"}, {"NAME2_LANG": "eng"},
                        {"NAME1": "secret\x00payload"}, {"NAME1": "embedded\ufeffbom"}, {"NAME1": ""},
                        {"LOCAL_TYPE": ""}, {"TYPE": "unknown"}, {"POSTCODE_DISTRICT": "AB1 2AA"}):
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(tile_bytes([record(**changes)])))
        for x, y in (("0", "0"), ("700000", "1300000")):
            self.assertEqual(list(self.reader(tile_bytes([record(GEOMETRY_X=x, GEOMETRY_Y=y)])))[0][2]["easting"], int(x))

    def test_release_member_and_header_fail_before_any_tile_read(self):
        class NoReads(io.BytesIO):
            def readline(self, *args):
                raise AssertionError("Source was read before contract validation")
        for changes in ({"release": {"publication_month": "2026-01"}}, {"member": "combined.csv"},
                        {"header": header_bytes().replace(b"ID,", b"id,", 1)}, {"header": header_bytes()[3:]}):
            args = dict(member="Data/HP40.csv", release={"publication_month": "2026-10"}, header=header_bytes()) | changes
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(native_names.read_rows(NoReads(), **args))

    def test_malformed_late_rows_and_overlong_logical_records_fail_without_rewriting_prefix(self):
        for tail in (b'"unterminated\r\n', b"bad,row\r\n", b"\xff\r\n",
                     b'"' + b"x\n" * 32769):
            reader = self.reader(tile_bytes([record()]) + tail)
            self.assertEqual(next(reader)[0], 1)
            with self.subTest(size=len(tail)), self.assertRaises(V4Error):
                next(reader)
        with self.assertRaises(V4Error):
            list(self.reader(header_bytes() + tile_bytes([record()], False)))


if __name__ == "__main__":
    unittest.main()
