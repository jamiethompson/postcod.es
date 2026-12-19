"""Independent native Open Names contract and retention boundaries."""
import csv
import io
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4.adapters import native_names
from pipeline.v4.errors import V4Error

CAPTURE = json.loads((ROOT / 'docs/spec/pipeline_v4/m3/source-audit-evidence/OpenNames-opname_csv_gb-schema.json').read_text())
CAPTURED_HEADER = next(item['text'] for item in CAPTURE['inspected_members'] if item['name'] == 'Doc/OS_Open_Names_Header.csv')
FIELDS = tuple(next(csv.reader([CAPTURED_HEADER])))
HEADER_BYTES = b'\xef\xbb\xbf' + (','.join(FIELDS) + '\r\n').encode()


def feature(**changes):
    row = dict.fromkeys(FIELDS, '')
    row.update(ID='osgb1000000000000042', NAMES_URI='https://example.invalid/names/42',
               NAME1='Cafe\u0301 Crescent', NAME1_LANG='eng', NAME2='Heol Dŵr', NAME2_LANG='cym',
               TYPE='transportNetwork', LOCAL_TYPE='Named Road', GEOMETRY_X='390000',
               GEOMETRY_Y='420000', MOST_DETAIL_VIEW_RES='1000', LEAST_DETAIL_VIEW_RES='24000',
               POSTCODE_DISTRICT='AB1', COUNTRY='Wales', COUNTRY_URI='https://example.invalid/countries/wales')
    return row | changes


def encode(rows, bom=True):
    output = io.StringIO(newline='')
    csv.writer(output, lineterminator='\r\n').writerows([row[field] for field in FIELDS] for row in rows)
    return (b'\xef\xbb\xbf' if bom else b'') + output.getvalue().encode()


class CountedStream(io.BytesIO):
    def __init__(self, body):
        super().__init__(body)
        self.limits = []

    def read(self, *args):
        raise AssertionError('Reader must use bounded physical lines')

    def readline(self, limit=-1):
        assert 0 < limit <= 65537
        self.limits.append(limit)
        return super().readline(limit)


class IndependentNamesTests(unittest.TestCase):
    def reader(self, stream, **changes):
        if isinstance(stream, bytes):
            stream = CountedStream(stream)
        return native_names.read_rows(stream, **(dict(member='Data/HP40.csv',
            release={'publication_month':'2026-10'}, header=HEADER_BYTES) | changes))

    def test_captured_field_order_preserves_original_names_and_duplicate_positions(self):
        self.assertEqual(len(FIELDS), 34)
        self.assertEqual(FIELDS[0:4], ('ID','NAMES_URI','NAME1','NAME1_LANG'))
        row = feature(NAME1='Cafe\u0301,\r\nCrescent')
        result = list(self.reader(encode([row, row])))
        self.assertEqual([item[0] for item in result], [1,2])
        for _, native, typed in result:
            self.assertEqual(native, row)
            self.assertEqual(typed['display_name'], 'Cafe\u0301,\r\nCrescent')
            self.assertEqual(typed['alternative_name'], 'Heol Dŵr')
            self.assertEqual((typed['name_language'], typed['alternative_language']), ('eng','cym'))
            self.assertEqual(typed['country_context'], 'WLS')
            self.assertIsNone(typed['postcode_norm'])

    def test_numbered_whole_roads_and_sections_do_not_manufacture_a_street_identifier(self):
        whole = feature(LOCAL_TYPE='Numbered Road', NAME1='A999', NAME2='', NAME2_LANG='')
        section = whole | {'ID':'ID_aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
                           'LOCAL_TYPE':'Section Of Numbered Road', 'RELATED_SPATIAL_OBJECT':whole['ID']}
        result = list(self.reader(encode([whole, section])))
        self.assertEqual([row[2]['source_id'] for row in result], [whole['ID'],section['ID']])
        self.assertEqual([row[2]['whole_road_toid'] for row in result], [whole['ID'],whole['ID']])
        self.assertTrue(all('usrn' not in row[2] for row in result))
        for change in ({'RELATED_SPATIAL_OBJECT':section['ID']}, {'TYPE':'other'}, {'ID':whole['ID']}):
            with self.subTest(change=change), self.assertRaises(V4Error):
                list(self.reader(encode([section | change])))

    def test_postcode_identifiers_cannot_be_retained_under_other_classifications(self):
        for local_type in ('Town', 'postcode', 'PostCode'):
            for identifier in ('AB12AA','BT12AA'):
                row = feature(ID=identifier, NAME1='Invented Town', LOCAL_TYPE=local_type,
                              TYPE='populatedPlace', POSTCODE_DISTRICT='')
                with self.subTest(local_type=local_type, identifier=identifier), self.assertRaises(V4Error):
                    list(self.reader(encode([row])))
        # An arbitrary road's name is not a postcode field or territory evidence.
        row = feature(NAME1='BT1 2AA', POSTCODE_DISTRICT='AB1')
        self.assertFalse(list(self.reader(encode([row])))[0][2]['excluded'])

    def test_full_postcode_fields_agree_and_excluded_payload_does_not_survive_yield(self):
        postcode = feature(ID='AB12AA', NAME1='AB1 2AA', NAME1_LANG='', NAME2='', NAME2_LANG='',
                           TYPE='other', LOCAL_TYPE='Postcode', POSTCODE_DISTRICT='')
        typed = list(self.reader(encode([postcode])))[0][2]
        self.assertEqual((typed['postcode_norm'],typed['postcode']), ('AB12AA','AB1 2AA'))
        for changes in ({'ID':'BT12AA'}, {'ID':'AB12AB'}, {'POSTCODE_DISTRICT':'AB1'},
                        {'TYPE':'populatedPlace'}, {'MBR_XMIN':'1','MBR_YMIN':'1','MBR_XMAX':'2','MBR_YMAX':'2'}):
            with self.subTest(changes=changes), self.assertRaises(V4Error):
                list(self.reader(encode([postcode | changes])))
        excluded_rows = [postcode | {'ID':'BT12AA','NAME1':'BT1 2AA'},
                         postcode | {'ID':'AB12AA','NAME1':'BT1 2AA'},
                         feature(POSTCODE_DISTRICT='bt9', NAME1='invented-restricted-marker')]
        for excluded in excluded_rows:
            with self.subTest(local_type=excluded['LOCAL_TYPE']):
                reader = self.reader(encode([feature(), excluded, feature()]))
                self.assertEqual(next(reader)[0], 1)
                self.assertEqual(next(reader), (2, None, {'excluded':True}))
                retained = reader.gi_frame.f_locals
                self.assertNotIn('native', retained)
                self.assertNotIn('cells', retained)
                self.assertEqual(retained['typed'], {'excluded':True})
                self.assertNotIn('invented-restricted-marker', repr(retained))
                self.assertEqual(next(reader)[0], 3)

    def test_byte_budget_includes_bom_and_all_quoted_physical_lines(self):
        row = feature(SAME_AS_DBPEDIA='x\n' * 100)
        base = encode([row])
        row['SAME_AS_DBPEDIA'] += 'q' * (65536-len(base))
        exact = encode([row])
        self.assertEqual(len(exact), 65536)
        stream = CountedStream(exact + encode([feature()], bom=False))
        reader = self.reader(stream)
        self.assertEqual(next(reader)[1], row)
        self.assertEqual(stream.tell(), 65536)
        self.assertEqual(next(reader)[0], 2)
        self.assertGreater(len(stream.limits), 100)
        too_long = encode([row | {'SAME_AS_DBPEDIA':row['SAME_AS_DBPEDIA']+'q'}])
        stream = CountedStream(too_long)
        with self.assertRaises(V4Error):
            list(self.reader(stream))
        self.assertLessEqual(stream.tell(), 65537)

    def test_late_encoding_failure_preserves_prefix_and_redacts_native_cells(self):
        for bad_tail in (b'\xffsecret-cell\r\n', b'"unterminated-secret-cell\r\n',
                         encode([feature(NAME1='secret-cell\ufeff')], bom=False)):
            reader = self.reader(encode([feature()]) + bad_tail)
            self.assertEqual(next(reader)[0], 1)
            with self.subTest(kind=bad_tail[:1]), self.assertRaises(V4Error) as raised:
                next(reader)
            self.assertNotIn('secret-cell', str(raised.exception))

    def test_contract_metadata_is_checked_even_for_an_empty_tile(self):
        class NoRead:
            def readline(self, *args):
                raise AssertionError('Invalid contract reached tile bytes')
        for change in ({'member':'Data/BT00.csv'}, {'release':{'publication_month':'2026-07'}},
                       {'header':HEADER_BYTES[3:]}, {'header':HEADER_BYTES.replace(b'NAME2,',b'NAME2X,')}):
            with self.subTest(change=change), self.assertRaises(V4Error):
                list(self.reader(NoRead(), **change))
        self.assertEqual(list(self.reader(b'')), [])
        expected = [item['name'] for item in CAPTURE['members'] if item['name'].startswith('Data/') and item['name'].endswith('.csv')]
        native_names.validate_members(expected)
        with self.assertRaises(V4Error):
            native_names.validate_members(expected[:-1]+expected[:1])


if __name__ == '__main__':
    unittest.main()
