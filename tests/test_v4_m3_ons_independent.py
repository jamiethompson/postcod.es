"""Independent ONS reader boundaries, with invented rows and captured headers."""
import csv
import hashlib
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4.adapters import native_ons
from pipeline.v4.errors import V4Error

EVIDENCE = ROOT / 'docs/spec/pipeline_v4/m3/source-audit-evidence'
HEADERS = {product: json.loads((EVIDENCE / (product.upper() + '-current-schema.json')).read_text())['inspected_members'][0]['columns'] for product in ('onspd', 'nsul')}
RELEASES = {'onspd': {'publication_month': '2026-11'},
            'nsul': {'publication_month': '2026-09', 'addressbase_epoch': 128,
                     'addressbase_release_date': '2026-06-25', 'code_point_open_month': '2026-05'}}
MEMBERS = {'onspd': 'Data/multi_csv/ONSPD_NOV_2026_UK_CF.csv',
           'nsul': 'Data/NSUL_E128_SEP_2026_WA.csv'}


def invented(product, postcode='CF1 1AA', country='W92000004'):
    result = dict.fromkeys(HEADERS[product], '')
    if product == 'onspd':
        key = postcode.replace(' ', '')
        result.update(pcd7=key[:-3].ljust(4) + key[-3:], pcd8=key[:-3].ljust(4) + ' ' + key[-3:],
                      pcds=postcode, ctry26cd=country, dointr='202402', doterm='', usrtypind='1',
                      gridind='6', east1m='123456', north1m='654321', lat='51.5', long='-3.25')
    else:
        result.update(UPRN='100000000001', PCDS=postcode, CTRY26CD=country)
    return result


def encode(product, rows, *, header=None):
    fields = HEADERS[product]
    text = io.StringIO(newline=''); writer = csv.writer(text)
    writer.writerow(fields if header is None else header)
    writer.writerows([[row[field] for field in fields] for row in rows])
    return (b'\xef\xbb\xbf' if product == 'nsul' else b'') + text.getvalue().encode()


class Bounded(io.BytesIO):
    def __init__(self, value):
        super().__init__(value); self.calls = []

    def readline(self, size=-1):
        if size != 8193:
            raise AssertionError('Unexpected or unbounded read size')
        self.calls.append(size)
        return super().readline(size)

    def read(self, *args):
        raise AssertionError('Unexpected bulk read')


def reader(product, stream, **changes):
    arguments = {'product': product, 'member': MEMBERS[product], 'release': RELEASES[product]}
    arguments.update(changes)
    return native_ons.read_rows(stream, **arguments)


class IndependentOnsReaderTests(unittest.TestCase):
    def test_captured_header_bytes_and_historical_field_spellings_remain_distinct(self):
        digests = {'onspd': 'c43089d8d029f3a630bb4fc694219dbb65919268f11727c36e07506da82e1b9d',
                   'nsul': '0599c37e9099d92522ae18fa400ef57071031d23c1f766a6b5f83a847b72697b'}
        for product in RELEASES:
            with self.subTest(product=product):
                self.assertEqual(hashlib.sha256(encode(product, [])).hexdigest(), digests[product])
                field = 'ctry26cd' if product == 'onspd' else 'CTRY26CD'
                older = [name if name != field else 'ctry25cd' for name in HEADERS[product]]
                stream = Bounded(encode(product, [invented(product)], header=older))
                with self.assertRaises(V4Error): next(reader(product, stream))
                self.assertEqual(len(stream.calls), 1)

    def test_excluded_row_between_valid_records_retains_only_its_position_and_marker(self):
        for product in RELEASES:
            first = invented(product); excluded = invented(product, 'BT1 1AA', 'N92000002')
            excluded['dointr' if product == 'onspd' else 'UPRN'] = 'invented-sensitive-invalid'
            stream = Bounded(encode(product, [first, excluded, first])); records = reader(product, stream)
            with self.subTest(product=product):
                self.assertEqual(next(records)[0], 1)
                self.assertEqual(next(records), (2, None, {'excluded': True}))
                locals_snapshot = repr(records.gi_frame.f_locals)
                self.assertNotIn('invented-sensitive-invalid', locals_snapshot)
                self.assertNotIn('BT1 1AA', locals_snapshot)
                number, native, typed = next(records)
                self.assertEqual((number, native), (3, first))
                self.assertEqual(typed['postcode_norm'], 'CF11AA')
                self.assertEqual(list(records), [])
                self.assertFalse(stream.closed)

    def test_restricted_member_and_changed_underlying_vintage_fail_before_header_read(self):
        cases = [('onspd', {'member': 'Data/multi_csv/ONSPD_NOV_2026_UK_BT.csv'}),
                 ('onspd', {'member': 'Data/ONSPD_NOV_2026_UK.csv'}),
                 ('nsul', {'member': 'Data/NSUL_E128_SEP_2026_BT.csv'}),
                 ('nsul', {'release': {**RELEASES['nsul'], 'code_point_open_month': '2026-09'}}),
                 ('nsul', {'release': {**RELEASES['nsul'], 'addressbase_release_date': '2026-09-01'}})]
        for product, change in cases:
            stream = Bounded(b'must not be inspected')
            with self.subTest(product=product, change=change), self.assertRaises(V4Error):
                next(reader(product, stream, **change))
            self.assertEqual(stream.calls, [])

    def test_valid_prefix_is_lazy_but_malformed_or_oversized_tail_is_never_yielded(self):
        for product in RELEASES:
            for suffix in (b'\xff\n', b'"embedded\nnewline"\n', b'x' * 20000 + b'\n'):
                stream = Bounded(encode(product, [invented(product)]) + suffix)
                records = reader(product, stream)
                with self.subTest(product=product, suffix_size=len(suffix)):
                    self.assertEqual(next(records)[0], 1)
                    before = stream.tell()
                    with self.assertRaises(V4Error): next(records)
                    self.assertLessEqual(stream.tell() - before, 8193)
                    self.assertEqual(len(stream.calls), 3)

    def test_null_postcode_does_not_erase_property_or_make_an_opaque_grid_into_a_point(self):
        source = invented('nsul', postcode='')
        source.update(GRIDGB1E='opaque-not-consumed', GRIDGB1N='opaque-not-consumed')
        number, native, typed = next(reader('nsul', Bounded(encode('nsul', [source]))))
        self.assertEqual(number, 1); self.assertEqual(native, source)
        self.assertEqual(typed['uprn'], 100000000001)
        self.assertEqual(typed['territory'], 'WLS')
        self.assertIsNone(typed['postcode_norm'])
        self.assertEqual(typed['postcode_missing_reason'], 'absent_from_code_point_open')
        self.assertTrue({'easting', 'northing', 'property_count', 'property_total'}.isdisjoint(typed))
        for uprn in ('0', '1000000000000', '1.0', '\u0661'):
            source['UPRN'] = uprn
            with self.subTest(uprn=uprn), self.assertRaises(V4Error):
                next(reader('nsul', Bounded(encode('nsul', [source]))))

    def test_member_position_and_conflicting_assignment_are_evidence_not_an_implicit_winner(self):
        source = invented('nsul'); other = invented('nsul', postcode='CF1 1AB')
        first = list(reader('nsul', Bounded(encode('nsul', [source, source]))))
        second_member = 'Data/NSUL_E128_SEP_2026_EE.csv'
        second = list(reader('nsul', Bounded(encode('nsul', [other])), member=second_member))
        self.assertEqual([number for number, _, _ in first], [1, 2])
        self.assertEqual(second[0][0], 1)
        self.assertEqual(first[0][2]['uprn'], second[0][2]['uprn'])
        self.assertNotEqual(first[0][2]['postcode_norm'], second[0][2]['postcode_norm'])
        self.assertEqual(first[0][1], first[1][1])
        self.assertEqual(second[0][2]['territory'], 'WLS')
        self.assertNotIn('current', second[0][2])

    def test_directory_missing_points_and_lifetimes_preserve_uncertainty(self):
        source = invented('onspd'); source.update(doterm='202402', lat='99.999999', long='0.000000', gridind='9')
        _, native, typed = next(reader('onspd', Bounded(encode('onspd', [source]))))
        self.assertEqual(native, source)
        self.assertEqual((typed['introduced_ym'], typed['terminated_ym']), ('202402', '202402'))
        self.assertEqual([typed[name] for name in ('easting','northing','lat','lon')], [None] * 4)
        self.assertEqual((typed['grid_missing_reason'], typed['geographic_missing_reason']), ('grid_unavailable', 'source_sentinel'))
        self.assertTrue({'is_po_box','active','status','current'}.isdisjoint(typed))
        for changes in ({'doterm':'202401'}, {'doterm':'202413'}, {'long':'1'}, {'north1m':''}):
            changed = {**source, **changes}
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                next(reader('onspd', Bounded(encode('onspd', [changed]))))

    def test_consumed_directory_grid_coordinates_respect_supported_gb_extent(self):
        # OS BNG extent is a delivery bound, not proof of land/country membership.
        for east, north in ((0, 0), (700000, 1300000), (700000, 0), (0, 1300000)):
            source = invented('onspd'); source.update(east1m=str(east), north1m=str(north), gridind='1')
            with self.subTest(accepted=(east, north)):
                typed = next(reader('onspd', Bounded(encode('onspd', [source]))))[2]
                self.assertEqual((typed['easting'], typed['northing']), (east, north))
        for east, north in ((700001, 654321), (123456, 1300001),
                            (9223372036854775807, 654321), (123456, 9223372036854775807)):
            source = invented('onspd'); source.update(east1m=str(east), north1m=str(north), gridind='1')
            with self.subTest(refused=(east, north)):
                with self.assertRaises(V4Error) as caught:
                    next(reader('onspd', Bounded(encode('onspd', [source]))))
                self.assertEqual(caught.exception.code, 'coordinate_invalid')
