"""Workers only reuse a folder observation after its inventory succeeds."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys
from threading import Event, local
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline/src'))
from pipeline.v4 import folder_changes, manifest, service
from pipeline.v4.errors import V4Error
from test_v4_roster_paths import roster


@pytest.fixture
def observers(monkeypatch):
    """Only replace the event source. Walks and path checks use real files."""
    observers = []

    class Events:
        def __init__(self, resources, device):
            self.reason = None
            self.closed = False
            resources.callback(self.close)
            observers.append(self)

        def add(self, directory):
            assert not self.closed

        def change_reason(self):
            assert not self.closed
            reason, self.reason = self.reason, None
            return reason

        def close(self):
            self.closed = True

    monkeypatch.setattr(folder_changes, 'sys', SimpleNamespace(platform='linux'))
    monkeypatch.setattr(folder_changes, '_LinuxEvents', Events)
    return observers


@pytest.mark.parametrize('count, unexpected_part', [(3, False), (30, False), (3, True)])
def test_two_workers_wait_for_the_same_folder_refresh(tmp_path, monkeypatch, observers, count, unexpected_part):
    root = tmp_path.resolve()
    value = {'input_directory': 'inputs', 'inputs': roster(root, count)}
    refresh_started = Event()
    second_worker_waiting = Event()
    finish_refresh = Event()
    walks = []
    walk = manifest.os.walk

    def pause_first_refresh(directory, **kwargs):
        walks.append(directory)
        if len(walks) == 2:
            refresh_started.set()
            assert finish_refresh.wait(5)
        return walk(directory, **kwargs)

    monkeypatch.setattr(manifest.os, 'walk', pause_first_refresh)
    with folder_changes.FolderChanges() as watch:
        service.check_input_folder(value, root, watch=watch)

        guard = watch._guard
        worker_state = local()

        class ObserveContention:
            def __enter__(self):
                if getattr(worker_state, 'second_worker', False):
                    second_worker_waiting.set()
                return guard.__enter__()

            def __exit__(self, *exc):
                return guard.__exit__(*exc)

        monkeypatch.setattr(watch, '_guard', ObserveContention())
        if unexpected_part:
            (root / 'inputs' / 'extra.csv').write_bytes(b'extra')
        observers[0].reason = 'test structural event'

        def recheck_as_second_worker():
            worker_state.second_worker = True
            watch.recheck(value, root)

        with ThreadPoolExecutor(max_workers=2) as workers:
            try:
                first = workers.submit(watch.recheck, value, root)
                assert refresh_started.wait(5)
                second = workers.submit(recheck_as_second_worker)
                assert second_worker_waiting.wait(5)
                assert observers[0].closed
                assert len(observers) == 2
            finally:
                finish_refresh.set()

            for worker in (first, second):
                if unexpected_part:
                    with pytest.raises(V4Error) as error:
                        worker.result(timeout=5)
                    assert error.value.code == 'unexpected_part'
                    assert error.value.stops_run
                else:
                    worker.result(timeout=5)

        if not unexpected_part:
            assert walks == [root / 'inputs'] * 2
            assert len(observers) == 2
            assert watch.active
        else:
            assert len(walks) == 3  # Initial, refused refresh and independent refusal.
            assert not watch.active
    assert all(observer.closed for observer in observers)


@pytest.mark.parametrize('mutation, code', [
    ('missing', 'required_part_missing'), ('extra', 'unexpected_part'), ('restored', None),
])
def test_change_behind_the_scanner_gets_one_independent_walk(tmp_path, observers, monkeypatch,
                                                              mutation, code):
    root = tmp_path.resolve()
    value = {'input_directory': 'inputs', 'inputs': roster(root, 3)}
    header = root / value['inputs'][0]['acquisition']['header_path']
    extra = header.with_name('surprise.csv')
    walk = manifest.os.walk
    walks = []

    def change_after_listing(directory, **kwargs):
        walks.append(directory)
        yield from walk(directory, **kwargs)
        if len(walks) == 2:
            # A folder already listed has changed before the inventory returns.
            if mutation == 'missing':
                header.unlink()
            else:
                extra.touch()
                if mutation == 'restored':
                    extra.unlink()
            observers[1].reason = 'second event'

    monkeypatch.setattr(manifest.os, 'walk', change_after_listing)
    with folder_changes.FolderChanges() as watch:
        service.check_input_folder(value, root, watch=watch)
        observers[0].reason = 'first event'
        if code:
            with pytest.raises(V4Error) as caught:
                watch.recheck(value, root)
            assert caught.value.code == code and caught.value.stops_run
        else:
            watch.recheck(value, root)
        assert len(walks) == 3
        assert watch.invalidation_reason == 'first event'
        assert not watch.active
        assert len(observers) == 2 and all(observer.closed for observer in observers)
        if not code:
            extra.touch()
            with pytest.raises(V4Error) as caught:
                watch.recheck(value, root)
            assert caught.value.code == 'unexpected_part' and caught.value.stops_run
            assert len(walks) == 4 and len(observers) == 2


def test_incomplete_enrolment_keeps_checking_every_member(tmp_path, observers, monkeypatch):
    root = tmp_path.resolve()
    value = {'input_directory': 'inputs', 'inputs': roster(root, 3)}
    with folder_changes.FolderChanges() as watch:
        service.check_input_folder(value, root, watch=watch)
        observers[0].reason = 'first event'

        def lose_nested_watch(self, directory):
            if directory.name == 'group_2':
                raise OSError('watch limit')

        monkeypatch.setattr(type(observers[0]), 'add', lose_nested_watch)
        watch.recheck(value, root)
        assert not watch.active and all(observer.closed for observer in observers)
        (root / value['inputs'][2]['acquisition']['path']).unlink()
        with pytest.raises(V4Error) as caught:
            watch.recheck(value, root)
        assert caught.value.code == 'required_part_missing' and caught.value.stops_run
        assert len(observers) == 2


@pytest.mark.parametrize('loss', ['registration', 'file_link'])
def test_losing_watch_mid_walk_revisits_an_already_listed_folder(tmp_path, observers, monkeypatch, loss):
    root = tmp_path.resolve()
    value = {'input_directory': 'inputs', 'inputs': roster(root, 3)}
    header = root / value['inputs'][0]['acquisition']['header_path']
    extra = header.with_name('surprise.csv')
    with folder_changes.FolderChanges() as watch:
        service.check_input_folder(value, root, watch=watch)
        observers[0].reason = 'first event'
        if loss == 'file_link':
            member = root / value['inputs'][2]['acquisition']['path']
            member.rename(root / 'saved.csv')
            member.symlink_to(root / 'saved.csv')

        def change_earlier_folder(self, directory):
            # The manual header directory sorts before the tiles directory.
            if directory.name == 'group_2':
                extra.touch()
                if loss == 'registration':
                    raise OSError('watch limit')

        monkeypatch.setattr(type(observers[0]), 'add', change_earlier_folder)
        with pytest.raises(V4Error) as caught:
            watch.recheck(value, root)
        assert caught.value.code == 'unexpected_part' and caught.value.stops_run
        assert not watch.active and all(observer.closed for observer in observers)
