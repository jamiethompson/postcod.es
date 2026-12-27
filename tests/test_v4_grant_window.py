"""Compiled grant deadlines preserve ordered refusals and fresh-clock checks."""
from datetime import datetime
from pathlib import Path
import sys
from types import MappingProxyType
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'pipeline/src'))
from pipeline.v4 import policy
from pipeline.v4.errors import V4Error


def instant(text):
    return datetime.fromisoformat(text.replace('Z', '+00:00'))


def grant(identifier='grant-a', *, start='2030-01-01T00:00:00Z',
          expiry='2030-01-03T00:00:00Z', review='2030-01-04T00:00:00Z'):
    value = dict(schema='v4.grant/1', id=identifier, revision='1', decision='allow',
                 fixture_only=True, products=['lids_10'], source_releases=['fixture'],
                 roles=['lids_10.fixture'], fields=['UPRN'], territories=['GB-ENG'],
                 environments=['lab'], purposes={name: True for name in policy.PURPOSES},
                 valid_from=start, valid_until=expiry, review_due=review,
                 reviewer='fixture', evidence_id='fixture', terms_uri='fixture://terms',
                 terms_sha256='a' * 64, attribution='Invented fixture')
    policy.validate_grant(value)
    # Deadline declarations cannot change after construction.
    return MappingProxyType(value)


def outcome(check):
    try:
        check()
    except V4Error as error:
        return error.code, error.exit_code
    return None


@pytest.mark.parametrize('now, expected', [
    ('2029-12-31T23:59:59.999999Z', 'grant_scope_mismatch'),
    ('2030-01-01T00:00:00Z', None),
    ('2030-01-02T23:59:59.999999Z', None),
    ('2030-01-03T00:00:00Z', 'grant_expired'),
    ('2030-01-05T00:00:00Z', 'grant_expired'),
])
def test_window_matches_existing_start_and_expiry_boundaries(now, expected):
    grants = (grant(),)
    window = policy.GrantWindow(grants)
    with patch.object(policy, 'operation_time', return_value=instant(now)) as clock:
        assert outcome(window.check) == outcome(lambda: policy.check_grant_times(grants))
        assert outcome(window.check) == ((expected, 3) if expected else None)
        assert clock.call_count == 3


@pytest.mark.parametrize('grants, now, expected', [
    ((grant(expiry=None),), '2030-01-04T00:00:00Z', 'grant_review_required'),
    ((grant(expiry=None),), '2030-01-03T00:00:00Z', None),
    ((grant(review='2030-01-03T00:00:00Z'),), '2030-01-03T00:00:00Z', 'grant_expired'),
    ((grant(review='2030-01-02T00:00:00Z'),), '2030-01-04T00:00:00Z', 'grant_expired'),
    ((grant('first', expiry=None, review='2030-01-02T00:00:00Z'), grant('second')),
     '2030-01-04T00:00:00Z', 'grant_review_required'),
    ((grant('first'), grant('second', expiry=None, review='2030-01-02T00:00:00Z')),
     '2030-01-04T00:00:00Z', 'grant_expired'),
    ((grant('first', start='2030-01-02T00:00:00Z'),
      grant('second', start='2029-01-01T00:00:00Z', expiry='2029-12-31T00:00:00Z')),
     '2030-01-01T00:00:00Z', 'grant_scope_mismatch'),
    ((grant(start='2030-01-01T00:00:00.123456Z', expiry=None,
            review='2030-01-01T00:00:00.123458Z'),),
     '2030-01-01T00:00:00.123457Z', None),
    ((grant(start='2030-01-01T00:00:00.123456Z', expiry=None,
            review='2030-01-01T00:00:00.123458Z'),),
     '2030-01-01T00:00:00.123458Z', 'grant_review_required'),
])
def test_window_preserves_grant_order_and_deadline_precedence(grants, now, expected):
    window = policy.GrantWindow(grants)
    with patch.object(policy, 'operation_time', return_value=instant(now)):
        assert outcome(window.check) == outcome(lambda: policy.check_grant_times(grants))
        assert outcome(window.check) == ((expected, 3) if expected else None)


@pytest.mark.parametrize('deadline, refusal', [
    ('review', 'grant_review_required'),
    ('expiry', 'grant_expired'),
])
@pytest.mark.parametrize('narrow', ['first', 'second', 'third'])
def test_any_grant_can_set_both_ends_of_the_shared_interval(deadline, refusal, narrow):
    limits = {'start': '2030-01-02T00:00:00Z', deadline: '2030-01-02T12:00:00Z'}
    grants = tuple(grant(name, **limits) if name == narrow else grant(name)
                   for name in ('first', 'second', 'third'))
    window = policy.GrantWindow(grants)
    times = ['2030-01-01T12:00:00Z', '2030-01-02T00:00:00Z', '2030-01-02T12:00:00Z']
    with patch.object(policy, 'operation_time', side_effect=map(instant, times)):
        assert [outcome(window.check) for _ in times] == [
            ('grant_scope_mismatch', 3), None, (refusal, 3)]


def test_window_reads_clock_again_even_after_refusal_or_backward_jump():
    grants = (grant(),)
    window = policy.GrantWindow(grants)
    times = ['2030-01-02T00:00:00Z', '2030-01-03T00:00:00Z',
             '2029-12-31T00:00:00Z', '2030-01-01T00:00:00Z']
    with patch.object(policy, 'operation_time', side_effect=map(instant, times)) as clock:
        assert [outcome(window.check) for _ in times] == [
            None, ('grant_expired', 3), ('grant_scope_mismatch', 3), None]
        assert clock.call_count == len(times)


@pytest.mark.parametrize('count', [10, 100])
def test_in_window_checks_do_not_rescan_grants_or_parse_dates(count):
    class CountedGrants(tuple):
        traversals = 0

        def __iter__(self):
            self.traversals += 1
            return super().__iter__()

    grants = CountedGrants(grant(f'grant-{index:03d}') for index in range(count))
    window = policy.GrantWindow(grants)
    traversals = grants.traversals
    parse = policy.c.instant
    parses = 0

    def counted_parse(value):
        nonlocal parses
        parses += 1
        return parse(value)

    with patch.object(policy.c, 'instant', counted_parse), \
         patch.object(policy, 'operation_time', return_value=instant('2030-01-02T00:00:00Z')) as clock:
        for _ in range(count):
            window.check()
        assert clock.call_count == count
    assert parses == 0
    assert grants.traversals == traversals
