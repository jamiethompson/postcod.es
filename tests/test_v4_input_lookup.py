"""Ordered lock lookup stays bounded without caching permission or source checks."""
from math import ceil, log2
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4 import manifest, stage_validation
from pipeline.v4.engines import ingest
from pipeline.v4.errors import V4Error


class CountedList(list):
    def __init__(self, values):
        super().__init__(values)
        self.reads = 0

    def __iter__(self):
        raise AssertionError('Lookup must not scan the ordered lock arrays.')

    def __getitem__(self, key):
        self.reads += 1
        return super().__getitem__(key)


def make_lock(input_count, grant_count):
    grants = [{'id': f'grant.{number:04d}'} for number in range(grant_count)]
    inputs = [{'role': f'member.{number:04d}', 'grant_id': grants[-1]['id']}
              for number in range(input_count)]
    return {'inputs': CountedList(inputs), 'grants': CountedList(grants),
            'profile': 'fixture', 'scope': {}}


class InputLookupTests(unittest.TestCase):
    def test_last_member_and_grant_use_logarithmic_ordered_lookups(self):
        # Vary files and distinct grants separately; no data-row work is involved.
        for input_count, grant_count in ((10, 10), (100, 10), (10, 100), (100, 100)):
            with self.subTest(inputs=input_count, grants=grant_count):
                lock = make_lock(input_count, grant_count)
                wanted_item = list.__getitem__(lock['inputs'], -1)
                wanted_grant = list.__getitem__(lock['grants'], -1)
                item, grant = manifest.input_for_node(lock, 'I:' + wanted_item['role'])
                self.assertIs(item, wanted_item)
                self.assertIs(grant, wanted_grant)
                self.assertLessEqual(lock['inputs'].reads, ceil(log2(input_count)) + 2)
                self.assertLessEqual(lock['grants'].reads, ceil(log2(grant_count)) + 2)

    def test_selecting_every_member_stays_within_logarithmic_work_per_member(self):
        for count in (10, 100):
            with self.subTest(inputs=count):
                lock = make_lock(count, 1)
                for number in range(count):
                    item, grant = manifest.input_for_node(lock, f'I:member.{number:04d}')
                    self.assertEqual(item['role'], f'member.{number:04d}')
                    self.assertEqual(grant['id'], 'grant.0000')
                self.assertLessEqual(lock['inputs'].reads, count * (ceil(log2(count)) + 2))
                self.assertLessEqual(lock['grants'].reads, count * 3)

    def test_missing_or_incorrect_node_roles_never_select_a_nearby_member(self):
        lock = make_lock(10, 10)
        for role in ('member.0009', 'D:member.0009', 'I:member.0009.extra',
                     'I:member.9999', 'I:', ''):
            with self.subTest(role=role), self.assertRaises(V4Error):
                manifest.input_for_node(lock, role)

    def test_missing_grant_never_selects_a_nearby_grant(self):
        lock = make_lock(10, 10)
        lock['inputs'][-1]['grant_id'] = 'grant.9999'
        with self.assertRaises(V4Error):
            manifest.input_for_node(lock, 'I:member.0009')

    def test_native_intake_and_verification_share_one_lookup_each(self):
        lock = make_lock(10, 10)
        item = lock['inputs'][-1]
        grant = lock['grants'][-1]
        node = {'stage': 'I', 'role': 'I:' + item['role']}
        for module, entry, reader in (
            (ingest, ingest.materialize, 'pipeline.v4.native_names_intake.materialize'),
            (stage_validation, stage_validation.validate, 'pipeline.v4.native_names_intake.validate'),
        ):
            with self.subTest(module=module.__name__):
                lookup_target = ('pipeline.v4.engines.ingest.input_for_node'
                                 if module is ingest else 'pipeline.v4.manifest.input_for_node')
                predicates = ingest if module is ingest else manifest
                with patch(lookup_target, return_value=(item, grant)) as lookup, \
                        patch.object(predicates, 'is_native_geopackage', return_value=False), \
                        patch.object(predicates, 'is_native_names', return_value=True), \
                        patch(reader) as read:
                    if module is ingest:
                        entry(None, node=node, lock=lock, root=ROOT, tables={}, parents={})
                    else:
                        entry(None, node, lock, {}, {}, root=ROOT)
                    lookup.assert_called_once_with(lock, node['role'])
                    read.assert_called_once_with(None, ROOT, item, {}, scope=lock['scope'], grant=grant)
