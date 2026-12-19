"""Independent invented records for the audited December LIDS delivery.

Headers, roles and version metadata are literal expectations from the source
review, not constructed with the adapter's descriptor helpers.
"""
from copy import deepcopy
import csv
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4.adapters import native_lids
from pipeline.v4.errors import V4Error

HEADER = ('CORRELATION_ID', 'IDENTIFIER_1', 'VERSION_NUMBER_1', 'VERSION_DATE_1',
          'IDENTIFIER_2', 'VERSION_NUMBER_2', 'VERSION_DATE_2', 'CONFIDENCE')
VERSIONS = {
    'lids_10': {
        'filename': 'Road_TOID_Street_USRN_10',
        'productCreationDate': '2026/12', 'productPublicationName': 'Epoch 57',
        'identifier1Source': {'productName': 'OS MasterMap Highways Network - Roads',
                              'productPublicationDate': '2026/12', 'featureType': 'Road',
                              'identifierType': 'TOID'},
        'identifier2Source': {'productName': 'OS MasterMap Highways Network - Roads',
                              'productPublicationDate': '2026/12', 'featureType': 'Street',
                              'identifierType': 'USRN'},
    },
    'lids_11': {
        'filename': 'BLPU_UPRN_Street_USRN_11',
        'productCreationDate': '2026/12', 'productPublicationName': 'Epoch 57',
        'identifier1Source': {'productName': 'AddressBase Premium',
                              'productPublicationDate': '2026/12',
                              'productPublicationName': 'Epoch 132', 'featureType': 'BLPU',
                              'identifierType': 'UPRN'},
        'identifier2Source': {'productName': 'AddressBase Premium',
                              'productPublicationDate': '2026/12',
                              'productPublicationName': 'Epoch 132', 'featureType': 'Street',
                              'identifierType': 'USRN'},
    },
}


def row(product='lids_11', *, first=None, second='123456'):
    first = first or ('osgb0000000000000101' if product == 'lids_10' else '100000000001')
    prefix, role = ('Road', '10') if product == 'lids_10' else ('BLPU', '11')
    return dict(zip(HEADER, [f'{prefix}_{first}_Street_{second}_{role}', first, '',
                            '20240229123456', second, '', '', 'Version information is correct']))


def payload(rows, *, header=HEADER, bom=True, terminator='\r\n'):
    text = io.StringIO(newline='')
    writer = csv.writer(text, lineterminator=terminator)
    writer.writerow(header)
    writer.writerows([[item[key] for key in HEADER] for item in rows])
    return (b'\xef\xbb\xbf' if bom else b'') + text.getvalue().encode('utf-8')


def metadata(product='lids_11'):
    return json.dumps(VERSIONS[product]).encode('utf-8')


class CountedStream(io.BytesIO):
    def __init__(self, value):
        super().__init__(value)
        self.requests = []

    def readline(self, size=-1):
        self.requests.append(size)
        if size < 0:
            raise AssertionError('The reader requested an unbounded line')
        return super().readline(size)

    def read(self, size=-1):
        raise AssertionError('The reader requested a bulk read')


class IndependentNativeLidsTests(unittest.TestCase):
    def test_each_role_preserves_original_cells_and_logical_record_identity(self):
        for product in ('lids_10', 'lids_11'):
            for bom, terminator in ((True, '\r\n'), (False, '\n')):
                with self.subTest(product=product, bom=bom):
                    original = row(product)
                    original['VERSION_NUMBER_1'] = '+0002'
                    original['VERSION_NUMBER_2'] = '-7'
                    stream = CountedStream(payload([original, original], bom=bom, terminator=terminator))
                    observed = list(native_lids.read_rows(stream, product=product, versions=metadata(product)))
                    self.assertEqual([number for number, _, _ in observed], [1, 2])
                    self.assertEqual([native for _, native, _ in observed], [original, original])
                    self.assertEqual(observed[0][2], observed[1][2])
                    typed = observed[0][2]
                    self.assertEqual(typed['usrn'], 123456)
                    self.assertEqual(typed['correlation_id'], original['CORRELATION_ID'])
                    self.assertEqual(typed['identifier_1_version_number'], 2)
                    self.assertEqual(typed['identifier_2_version_number'], -7)
                    self.assertEqual(typed['identifier_1_version_date'], '20240229123456')
                    self.assertIsNone(typed['identifier_2_version_date'])
                    if product == 'lids_10':
                        self.assertEqual(typed['whole_road_toid'], 'osgb0000000000000101')
                        self.assertNotIn('uprn', typed)
                    else:
                        self.assertEqual(typed['uprn'], 100000000001)
                        self.assertNotIn('whole_road_toid', typed)
                    self.assertFalse(stream.closed)

    def test_invalid_release_or_direction_is_refused_before_any_csv_read(self):
        changes = []
        for key, value in [('productCreationDate', '2026/11'), ('productPublicationName', 'Epoch 56'),
                           ('filename', 'Road_TOID_Street_USRN_10')]:
            changed = deepcopy(VERSIONS['lids_11'])
            changed[key] = value
            changes.append(json.dumps(changed).encode())
        changed = deepcopy(VERSIONS['lids_11'])
        changed['identifier1Source'], changed['identifier2Source'] = (
            changed['identifier2Source'], changed['identifier1Source'])
        changes.extend([json.dumps(changed).encode(), b'{}', b'null', b'\xff', b'[]', b' ' * 4097,
                        metadata('lids_11')[:-1] + b',"productCreationDate":"2026/12"}'])
        for version in changes:
            with self.subTest(metadata_size=len(version)):
                stream = CountedStream(payload([row()]))
                with self.assertRaises(V4Error):
                    next(native_lids.read_rows(stream, product='lids_11', versions=version))
                self.assertEqual(stream.requests, [])

    def test_first_record_is_lazy_and_later_oversize_record_has_bounded_reads(self):
        stream = CountedStream(payload([row()]) + b'x' * 100000)
        iterator = native_lids.read_rows(stream, product='lids_11', versions=metadata())
        self.assertEqual(stream.requests, [])
        self.assertEqual(next(iterator)[0], 1)
        self.assertEqual(stream.requests, [4097, 4097])
        position = stream.tell()
        with self.assertRaises(V4Error):
            next(iterator)
        self.assertEqual(stream.tell() - position, 4097)
        self.assertFalse(stream.closed)

    def test_bad_native_fields_fail_without_echoing_payload_values(self):
        sentinel = 'PRIVATE_SENTINEL_VALUE'
        cases = [('CORRELATION_ID', sentinel), ('CONFIDENCE', 'Version information has changed'),
                 ('CONFIDENCE', ''), ('IDENTIFIER_1', '0'), ('IDENTIFIER_1', '\u0661\u0662\u0663'),
                 ('IDENTIFIER_2', str(2**63)), ('IDENTIFIER_2', '+123456'),
                 ('VERSION_NUMBER_1', 'NULL'), ('VERSION_NUMBER_1', '1.0'),
                 ('VERSION_NUMBER_2', str(-(2**63)-1)), ('VERSION_DATE_1', '20260229123456'),
                 ('VERSION_DATE_1', '20260101240000'), ('VERSION_DATE_1', '20260101000060'),
                 ('VERSION_DATE_1', '2026-01-01'), ('VERSION_DATE_2', 'NULL')]
        for key, value in cases:
            with self.subTest(field=key, value=value):
                native = row()
                native[key] = value
                with self.assertRaises(V4Error) as raised:
                    list(native_lids.read_rows(io.BytesIO(payload([native])), product='lids_11', versions=metadata()))
                self.assertNotIn(sentinel, str(raised.exception))

    def test_reversed_numeric_columns_and_wrong_road_namespace_are_refused(self):
        reversed_row = row()
        reversed_row['IDENTIFIER_1'], reversed_row['IDENTIFIER_2'] = (
            reversed_row['IDENTIFIER_2'], reversed_row['IDENTIFIER_1'])
        with self.assertRaises(V4Error):
            native_lids.parse_row('lids_11', reversed_row)
        for first in ('100000000001', 'osgb123', 'OSGB0000000000000101'):
            with self.subTest(first=first), self.assertRaises(V4Error):
                native_lids.parse_row('lids_10', row('lids_10', first=first))

    def test_malformed_headers_csv_and_encoding_are_refused(self):
        valid = payload([row()], bom=False)
        cases = [b'', payload([row()], header=HEADER[::-1]),
                 payload([row()], header=('RELATIONSHIP_ID', *HEADER[1:])),
                 payload([row()], header=(HEADER[0], *HEADER[:-1])),
                 payload([], bom=False) + b'\xff\n',
                 payload([], bom=False) + b'"unterminated\n',
                 payload([], bom=False) + b'one,two\n',
                 payload([], bom=False) + b'\xef\xbb\xbf' + valid.split(b'\r\n', 1)[1]]
        for content in cases:
            with self.subTest(size=len(content)), self.assertRaises(V4Error):
                list(native_lids.read_rows(io.BytesIO(content), product='lids_11', versions=metadata()))
        self.assertEqual(list(native_lids.read_rows(io.BytesIO(payload([])),
                                                   product='lids_11', versions=metadata())), [])

    def test_integer_boundaries_and_short_usrns_are_supported_without_losing_native_text(self):
        for usrn in ('1', '123456', '1234567', str(2**63-1)):
            with self.subTest(usrn=usrn):
                native = row(second=usrn)
                native['VERSION_NUMBER_1'] = str(-(2**63))
                native['VERSION_NUMBER_2'] = str(2**63-1)
                typed = native_lids.parse_row('lids_11', native)
                self.assertEqual(typed['usrn'], int(usrn))
                self.assertEqual(typed['identifier_1_version_number'], -(2**63))
                self.assertEqual(typed['identifier_2_version_number'], 2**63-1)
                self.assertEqual(native['IDENTIFIER_2'], usrn)
