"""Invented native-format ONS records; no source downloads or real identifiers."""
import csv
import hashlib
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
from pipeline.v4.adapters import native_ons
from pipeline.v4.errors import V4Error


ONSPD_HEADER = ("pcd7 pcd8 pcds dointr doterm cty26cd ced26cd lad26cd wd26cd parncp26cd usrtypind "
                "east1m north1m gridind hlth19cd nhser24cd ctry26cd rgn26cd ssr95cd pcon24cd "
                "eer20cd educ23cd ttwa15cd pco19cd itl25cd wdstl05cd oa01cd wdcas03cd npark16cd "
                "lsoa01cd msoa01cd ruc01ind oac01ind oa11cd lsoa11cd msoa11cd wz11cd sicbl26cd "
                "bua26cd ruc11ind oac11ind lat long lep21cd1 lep21cd2 pfa23cd imd20ind cal26cd "
                "icb26cd oa21cd lsoa21cd msoa21cd ruc21ind oac21ind imd25ind").split()
NSUL_HEADER = ("UPRN GRIDGB1E GRIDGB1N PCDS OA21CD CTY26CD CED25CD LAD26CD WD26CD HLTH19CD "
               "CTRY26CD RGN26CD PCON24CD EER20CD TTWA15CD ITL25CD NPARK16CD LSOA21CD MSOA21CD "
               "WZ11CD SICBL26CD BUA24CD BUASD11CD RUC21IND OAC21IND LEP21CD1 LEP21CD2 "
               "PFA23CD IMD25IND").split()
ONSPD_RELEASE = {"publication_month": "2026-11"}
NSUL_RELEASE = {"publication_month": "2026-09", "addressbase_epoch": 128,
                "addressbase_release_date": "2026-06-25", "code_point_open_month": "2026-05"}


def record(product="onspd", postcode="AB1 2AA", country="E92000001"):
    header = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
    row = dict.fromkeys(header, "")
    if product == "onspd":
        compact = postcode.replace(" ", "")
        row.update(pcd7=compact[:-3].ljust(4) + compact[-3:],
                   pcd8=compact[:-3].ljust(4) + " " + compact[-3:], pcds=postcode,
                   ctry26cd=country, dointr="202001", doterm="", usrtypind="0", east1m="400000",
                   north1m="300000", gridind="1", lat="52.000000", long="0.000000")
    else:
        row.update(UPRN="123456789012", PCDS=postcode, CTRY26CD=country)
    return row


def csv_bytes(rows, product="onspd", *, header=None, bom=None):
    fields = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(fields if header is None else header)
    writer.writerows([row[key] for key in fields] for row in rows)
    prefix = product == "nsul" if bom is None else bom
    return (b"\xef\xbb\xbf" if prefix else b"") + stream.getvalue().encode()


class CountedStream(io.BytesIO):
    def __init__(self, raw):
        super().__init__(raw)
        self.calls = []

    def readline(self, limit=-1):
        self.calls.append(limit)
        if not 0 < limit <= 8193:
            raise AssertionError("An unbounded read was attempted")
        return super().readline(limit)

    def read(self, *args):
        raise AssertionError("Whole-stream reads are forbidden")


class NativeOnsTests(unittest.TestCase):
    def reader(self, raw, product="onspd", member=None, release=None):
        return native_ons.read_rows(io.BytesIO(raw), product=product,
                                   member=member or ("Data/multi_csv/ONSPD_NOV_2026_UK_AB.csv" if product == "onspd"
                                                     else "Data/NSUL_E128_SEP_2026_EE.csv"),
                                   release=release if release is not None else (ONSPD_RELEASE if product == "onspd" else NSUL_RELEASE))

    def test_headers_and_member_rosters_match_the_captured_native_evidence(self):
        evidence = ROOT / "docs/spec/pipeline_v4/m3/source-audit-evidence"
        for product, expected_digest in (("ONSPD", "c43089d8d029f3a630bb4fc694219dbb65919268f11727c36e07506da82e1b9d"),
                                         ("NSUL", "0599c37e9099d92522ae18fa400ef57071031d23c1f766a6b5f83a847b72697b")):
            with self.subTest(product=product):
                captured = json.loads((evidence / f"{product}-current-schema.json").read_text())
                header = captured["inspected_members"][0]["columns"]
                self.assertEqual(list(getattr(native_ons, f"{product}_HEADER")), header)
                self.assertEqual(hashlib.sha256(csv_bytes([], product.lower())).hexdigest(), expected_digest)
                roster = json.loads((evidence / f"{product}-current-roster.json").read_text())
                actual = [row["name"] for row in roster["members"] if row["name"].startswith("Data/")
                          and row["name"].endswith(".csv")]
                if product == "ONSPD":
                    actual = [name for name in actual if "/multi_csv/" in name and not name.endswith("_BT.csv")]
                self.assertEqual(tuple(actual), getattr(native_ons, f"{product}_MEMBERS"))

    def test_onspd_preserves_all_native_fields_and_translates_only_evidenced_semantics(self):
        row = record()
        row["oac21ind"] = 'invented, "opaque"'
        first = list(self.reader(csv_bytes([row, row])))
        self.assertEqual([item[0] for item in first], [1, 2])
        self.assertEqual(first[0][1], row)
        typed = first[0][2]
        self.assertEqual((typed["postcode_norm"], typed["postcode"]), ("AB12AA", "AB1 2AA"))
        self.assertEqual((typed["territory"], typed["subdivision_code"]), ("ENG", "GB-ENG"))
        self.assertEqual((typed["introduced_ym"], typed["terminated_ym"]), ("202001", None))
        self.assertEqual((typed["easting"], typed["northing"], typed["grid_quality"]), (400000, 300000, "1"))
        self.assertEqual(typed["lon"], "0.000000")
        self.assertEqual(typed["user_type"], "small_user")
        self.assertEqual(first, list(self.reader(csv_bytes([row, row]))))

    def test_dates_and_postcode_columns_refuse_malformed_or_conflicting_values(self):
        cases = [("dointr", ""), ("dointr", "202613"), ("dointr", "000001"), ("doterm", "20260229"),
                 ("doterm", "201912"), ("doterm", "NULL"), ("pcd8", "AB1 2AB"),
                 ("pcds", "AB1-2AA"), ("pcds", "ＡＢ1 2AA"), ("usrtypind", "2")]
        for field, value in cases:
            row = record(); row[field] = value
            with self.subTest(field=field, value=value), self.assertRaises(V4Error):
                list(self.reader(csv_bytes([row])))
        row = record(); row.update(dointr="202002", doterm="202002")
        self.assertEqual(list(self.reader(csv_bytes([row])))[0][2]["terminated_ym"], "202002")

    def test_bt_is_excluded_before_other_values_or_native_payload_are_retained(self):
        for product in ("onspd", "nsul"):
            row = record(product, "BT1 2AA", "N92000002")
            row["dointr" if product == "onspd" else "UPRN"] = "unsupported-secret-payload"
            reader = self.reader(csv_bytes([row], product), product)
            with self.subTest(product=product):
                self.assertEqual(next(reader), (1, None, {"excluded": True}))
                retained = repr(reader.gi_frame.f_locals)
                self.assertNotIn("BT1 2AA", retained)
                self.assertNotIn("unsupported-secret-payload", retained)
                self.assertEqual(list(reader), [])

    def test_country_conflicts_and_unknowns_block_before_payload_reuse(self):
        cases = [("BT1 2AA", "E92000001", "territory_prefix_country_conflict"),
                 ("AB1 2AA", "N92000002", "territory_prefix_country_conflict"),
                 ("JE1 2AA", "M83000003", "territory_prefix_country_conflict"),
                 ("IM1 2AA", "L93000001", "territory_prefix_country_conflict"),
                 ("AB1 2AA", "", "territory_country_unknown"),
                 ("AB1 2AA", "UNKNOWN", "territory_country_unknown")]
        for product in ("onspd", "nsul"):
            for postcode, country, code in cases:
                with self.subTest(product=product, postcode=postcode, country=country):
                    with self.assertRaises(V4Error) as caught:
                        list(self.reader(csv_bytes([record(product, postcode, country)], product), product))
                    self.assertEqual(caught.exception.code, code)
                    self.assertNotIn(postcode, str(caught.exception))
                    self.assertNotIn(country or "AB1 2AA", str(caught.exception))

    def test_islands_special_and_gb_territories_use_country_evidence(self):
        for postcode, country, territory in (("GY1 2AA", "L93000001", "GG"), ("JE1 2AA", "L93000001", "JE"),
                                             ("IM1 2AA", "M83000003", "IM"), ("GIR 0AA", "E92000001", "SPECIAL"),
                                             ("AB1 2AA", "S92000003", "SCT"), ("AB1 2AA", "W92000004", "WLS")):
            row = record(postcode=postcode, country=country)
            row.update(east1m="", north1m="", lat="99.999999", long="0.000000", gridind="9")
            with self.subTest(postcode=postcode, country=country):
                typed = list(self.reader(csv_bytes([row])))[0][2]
                self.assertEqual(typed["territory"], territory)
                self.assertIsNone(typed["lat"])
                self.assertIsNone(typed["lon"])
                self.assertEqual(typed["geographic_missing_reason"], "source_sentinel")
        with self.assertRaises(V4Error):
            list(self.reader(csv_bytes([record("nsul", "JE1 2AA", "L93000001")], "nsul"), "nsul"))
        for changes in ({"east1m": "400000", "north1m": "300000"}, {"lat": "52.000000", "long": "0.000000"}):
            row = record(postcode="JE1 2AA", country="L93000001")
            row.update(east1m="", north1m="", lat="99.999999", long="0.000000", gridind="9")
            row.update(changes)
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(csv_bytes([row])))

    def test_grid_quality_and_sentinels_preserve_missing_data_and_refuse_bad_pairs(self):
        for quality in ("1", "2", "3", "4", "5", "6", "8", "9"):
            row = record(); row["gridind"] = quality
            with self.subTest(quality=quality):
                typed = list(self.reader(csv_bytes([row])))[0][2]
                self.assertEqual(typed["grid_quality"], quality)
                self.assertEqual(typed["easting"], None if quality == "9" else 400000)
        for changes in ({"east1m": ""}, {"north1m": "-1"}, {"lat": ""}, {"lat": "91"},
                        {"long": "181"}, {"lat": "NaN"}, {"long": "1e1"}, {"lat": "99.999999", "long": "1"},
                        {"gridind": "7"}, {"gridind": ""}, {"gridind": "0"}):
            row = record(); row.update(changes)
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(csv_bytes([row])))
        row = record(); row.update(east1m="", north1m="", lat="", long="", usrtypind="1")
        typed = list(self.reader(csv_bytes([row])))[0][2]
        self.assertEqual(typed["grid_missing_reason"], "source_blank")
        self.assertEqual(typed["geographic_missing_reason"], "source_blank")
        self.assertEqual(typed["user_type"], "large_user")
        self.assertNotIn("is_po_box", typed)

    def test_nsul_blank_postcode_remains_an_unresolved_property_without_optional_grid(self):
        row = record("nsul", postcode="", country="W92000004")
        result = list(self.reader(csv_bytes([row], "nsul"), "nsul"))[0]
        self.assertEqual(result[1], row)
        self.assertEqual(result[2]["uprn"], 123456789012)
        self.assertEqual(result[2]["territory"], "WLS")
        self.assertIsNone(result[2]["postcode_norm"])
        self.assertIsNone(result[2]["postcode"])
        self.assertEqual(result[2]["postcode_missing_reason"], "absent_from_code_point_open")
        self.assertNotIn("easting", result[2])
        for value in ("0", "1000000000000", "-1", "", "1.5", "１２３", "+12"):
            row["UPRN"] = value
            with self.subTest(value=value), self.assertRaises(V4Error):
                list(self.reader(csv_bytes([row], "nsul"), "nsul"))

    def test_nsul_member_positions_duplicates_and_conflicts_are_preserved_for_later_resolution(self):
        member_names = [f"Data/NSUL_E128_SEP_2026_{region}.csv" for region in "EE EM LN NE NW SC SE SW WA WM YH".split()]
        native_ons.validate_nsul_members(member_names[::-1])
        for members in (member_names[:-1], member_names + [member_names[0]], member_names[:-1] + [member_names[0]],
                        member_names[:-1] + ["Data/NSUL_E128_SEP_2026_ZZ.csv"]):
            with self.subTest(members=members), self.assertRaises(V4Error):
                native_ons.validate_nsul_members(members)
        row = record("nsul")
        other = record("nsul", postcode="AB1 2AB")
        first = list(self.reader(csv_bytes([row, row], "nsul"), "nsul", member=member_names[0]))
        second = list(self.reader(csv_bytes([other], "nsul"), "nsul", member=member_names[1]))
        self.assertEqual([(member_names[0], item[0]) for item in first] + [(member_names[1], second[0][0])],
                         [(member_names[0], 1), (member_names[0], 2), (member_names[1], 1)])
        self.assertEqual(first[0][2]["uprn"], second[0][2]["uprn"])
        self.assertNotEqual(first[0][2]["postcode_norm"], second[0][2]["postcode_norm"])
        self.assertNotIn("property_count", first[0][2])

    def test_release_and_member_refusal_happens_before_any_source_read(self):
        for product in ("onspd", "nsul"):
            for change in ("release", "member"):
                stream = CountedStream(b"never read")
                arguments = {"product": product,
                             "release": ONSPD_RELEASE if product == "onspd" else NSUL_RELEASE,
                             "member": "Data/multi_csv/ONSPD_NOV_2026_UK_AB.csv" if product == "onspd" else "Data/NSUL_E128_SEP_2026_EE.csv"}
                arguments[change] = {"publication_month": "2026-12"} if change == "release" else "../unexpected.csv"
                with self.subTest(product=product, change=change), self.assertRaises(V4Error):
                    list(native_ons.read_rows(stream, **arguments))
                self.assertEqual(stream.calls, [])
        for name in ("Data/ONSPD_NOV_2026_UK.csv", "Data/multi_csv/ONSPD_NOV_2026_UK_BT.csv"):
            with self.subTest(name=name), self.assertRaises(V4Error):
                list(self.reader(b"", member=name))
        self.assertEqual(native_ons.expected_release("nsul"), NSUL_RELEASE)

    def test_schema_encoding_and_record_limits_fail_lazily_without_unbounded_reads(self):
        for product in ("onspd", "nsul"):
            fields = ONSPD_HEADER if product == "onspd" else NSUL_HEADER
            row = record(product)
            old_header = [field.replace("26", "25") for field in fields]
            cases = [b"", csv_bytes([row], product, header=old_header), csv_bytes([row], product, header=fields[::-1]),
                     csv_bytes([row], product, header=fields[:-1]), csv_bytes([row], product, bom=product != "nsul"),
                     csv_bytes([], product) + b"\xff\n", csv_bytes([], product) + b'"unterminated\n',
                     csv_bytes([], product) + b"wrong,width\n", csv_bytes([], product) + b"\n"]
            for raw in cases:
                with self.subTest(product=product, raw_size=len(raw)), self.assertRaises(V4Error):
                    list(self.reader(raw, product))
            stream = CountedStream(csv_bytes([row], product) + b"x" * 10000 + b"\n")
            reader = native_ons.read_rows(stream, product=product,
                                         member=native_ons.ONSPD_MEMBERS[0] if product == "onspd" else native_ons.NSUL_MEMBERS[0],
                                         release=ONSPD_RELEASE if product == "onspd" else NSUL_RELEASE)
            self.assertEqual(next(reader)[0], 1)
            self.assertEqual(stream.calls, [8193, 8193])
            with self.assertRaises(V4Error):
                next(reader)
            self.assertEqual(stream.calls, [8193, 8193, 8193])
            self.assertFalse(stream.closed)
            self.assertEqual(list(self.reader(csv_bytes([], product), product)), [])


if __name__ == "__main__":
    unittest.main()
