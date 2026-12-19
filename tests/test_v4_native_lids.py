"""Invented native-format LIDS records based on the independently audited contract."""
from copy import deepcopy
import csv
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline/src"))
from pipeline.v4.adapters.native_lids import read_rows, parse_row, validate_versions
from pipeline.v4.errors import V4Error


HEADER = "CORRELATION_ID IDENTIFIER_1 VERSION_NUMBER_1 VERSION_DATE_1 IDENTIFIER_2 VERSION_NUMBER_2 VERSION_DATE_2 CONFIDENCE".split()


def versions(product="lids_11"):
    road = product == "lids_10"
    source = {"productName": "OS MasterMap Highways Network - Roads" if road else "AddressBase Premium",
              "productPublicationDate": "2026/12"}
    if not road:
        source["productPublicationName"] = "Epoch 132"
    return {"filename": "Road_TOID_Street_USRN_10" if road else "BLPU_UPRN_Street_USRN_11",
            "productCreationDate": "2026/12", "productPublicationName": "Epoch 57",
            "identifier1Source": {**source, "featureType": "Road" if road else "BLPU",
                                  "identifierType": "TOID" if road else "UPRN"},
            "identifier2Source": {**source, "featureType": "Street", "identifierType": "USRN"}}


def record(product="lids_11"):
    first = "osgb1234567890123456" if product == "lids_10" else "123456789012"
    prefix = "Road" if product == "lids_10" else "BLPU"
    role = "10" if product == "lids_10" else "11"
    return dict(zip(HEADER, [f"{prefix}_{first}_Street_123456_{role}", first, "", "20261201090000",
                             "123456", "", "20261201090000", "Version information is correct"]))


def csv_bytes(rows, *, header=HEADER, bom=True):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(header)
    writer.writerows([row[name] for name in HEADER] for row in rows)
    return ("\ufeff" if bom else "").encode() + stream.getvalue().encode()


class NativeLidsTests(unittest.TestCase):
    def read(self, raw, product="lids_11", metadata=None):
        return list(read_rows(io.BytesIO(raw), product=product,
                             versions=json.dumps(metadata or versions(product)).encode()))

    def test_both_roles_preserve_native_metadata_and_record_positions(self):
        for product in ("lids_10", "lids_11"):
            row = record(product)
            with self.subTest(product=product):
                result = self.read(csv_bytes([row, row]), product)
                self.assertEqual([item[0] for item in result], [1, 2])
                self.assertEqual(result[0][1], row)
                typed = result[0][2]
                self.assertEqual(typed["usrn"], 123456)
                self.assertEqual(typed["correlation_id"], row["CORRELATION_ID"])
                self.assertEqual(typed["identifier_1_version_date"], "20261201090000")
                self.assertIsNone(typed["identifier_1_version_number"])
                self.assertEqual(typed["whole_road_toid"] if product == "lids_10" else typed["uprn"],
                                 "osgb1234567890123456" if product == "lids_10" else 123456789012)

    def test_optional_versions_have_explicit_integer_bounds_and_no_timezone(self):
        row = record()
        row.update(VERSION_NUMBER_1="-9223372036854775808", VERSION_NUMBER_2="+0002",
                   VERSION_DATE_1="", VERSION_DATE_2="20240229235959")
        typed = self.read(csv_bytes([row]))[0][2]
        self.assertEqual(typed["identifier_1_version_number"], -(2**63))
        self.assertEqual(typed["identifier_2_version_number"], 2)
        self.assertIsNone(typed["identifier_1_version_date"])
        self.assertEqual(typed["identifier_2_version_date"], "20240229235959")

    def test_direction_and_bad_scalars_fail_without_echoing_source_values(self):
        cases = [
            ("IDENTIFIER_1", "0"), ("IDENTIFIER_1", "0123456789012"),
            ("IDENTIFIER_2", "9223372036854775808"), ("IDENTIFIER_2", "１２３４５６"),
            ("IDENTIFIER_2", "+123456"), ("IDENTIFIER_2", "123456 "),
            ("CORRELATION_ID", "BLPU_123456_Street_123456789012_11"),
            ("VERSION_NUMBER_1", "NULL"), ("VERSION_NUMBER_1", "1.5"),
            ("VERSION_NUMBER_1", "9223372036854775808"),
            ("VERSION_DATE_1", "20260229090000"), ("VERSION_DATE_1", "20261201240000"),
            ("VERSION_DATE_1", "2026-12-01T09:00:00Z"),
            ("CONFIDENCE", "Version information has potentially changed"),
        ]
        for name, value in cases:
            row = record(); row[name] = value
            with self.subTest(name=name, value=value), self.assertRaises(V4Error) as caught:
                self.read(csv_bytes([row]))
            self.assertNotIn(row["CORRELATION_ID"], str(caught.exception))
        row = record(); row["IDENTIFIER_1"], row["IDENTIFIER_2"] = row["IDENTIFIER_2"], row["IDENTIFIER_1"]
        with self.assertRaises(V4Error): self.read(csv_bytes([row]))
        row = record("lids_10"); row["IDENTIFIER_1"] = "osgb123"
        with self.assertRaises(V4Error): parse_row("lids_10", row)

    def test_metadata_rejects_changed_epoch_direction_unknown_fields_and_duplicate_keys(self):
        for mutation in (lambda m: m.update(productPublicationName="Epoch 58"),
                         lambda m: m["identifier1Source"].update(identifierType="USRN"),
                         lambda m: m.update(extra="unsupported")):
            metadata = deepcopy(versions()); mutation(metadata)
            with self.subTest(metadata=metadata), self.assertRaises(V4Error):
                validate_versions(json.dumps(metadata).encode(), "lids_11")
        with self.assertRaises(V4Error):
            validate_versions(b'{"filename":"one","filename":"two"}', "lids_11")
        with self.assertRaises(V4Error):
            validate_versions(json.dumps(versions()).encode(), "lids_10")

    def test_exact_header_and_record_width_are_required(self):
        for raw in (b"", csv_bytes([], header=["RELATIONSHIP_ID"] + HEADER[1:]),
                    csv_bytes([], header=list(reversed(HEADER))),
                    csv_bytes([]) + b"one,two\r\n", csv_bytes([]) + b"\r\n",
                    csv_bytes([]) + b'"unterminated\r\n', csv_bytes([]) + b"\xff\r\n",
                    csv_bytes([]) + b"x" * 4097):
            with self.subTest(raw=raw[:30]), self.assertRaises(V4Error): self.read(raw)
        self.assertEqual(self.read(csv_bytes([])), [])
        self.assertEqual(len(self.read(csv_bytes([record()], bom=False).replace(b"\r\n", b"\n"))), 1)

    def test_reader_is_lazy_bounded_and_leaves_stream_open(self):
        class BoundedStream(io.BytesIO):
            def read(self, *_args):
                raise AssertionError("unbounded member read")
            def readline(self, size=-1):
                self.asserted = size
                if size != 4097: raise AssertionError("read must be bounded")
                return super().readline(size)
        stream = BoundedStream(csv_bytes([record()]) + b"malformed-later\r\n")
        result = read_rows(stream, product="lids_11", versions=json.dumps(versions()).encode())
        self.assertEqual(next(result)[0], 1)
        self.assertFalse(stream.closed)
        with self.assertRaises(V4Error): next(result)
        self.assertFalse(stream.closed)

    def test_unreviewed_metadata_fails_before_reading_csv(self):
        class Untouched:
            def readline(self, *_args): raise AssertionError("metadata must be checked first")
        with self.assertRaises(V4Error):
            next(read_rows(Untouched(), product="lids_11", versions=b"{}"))
