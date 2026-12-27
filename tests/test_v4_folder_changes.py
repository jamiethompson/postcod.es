"""A folder observation is reusable only while its watched tree stays unchanged."""
from pathlib import Path
import errno
import os
import sys
import tempfile
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline/src'))
from pipeline.v4 import manifest
from pipeline.v4.errors import V4Error
from pipeline.v4.folder_changes import FolderChanges
from test_v4_roster_paths import roster


def test_known_supported_environment_activates_and_detects_immediate_nested_change():
    hosted_linux = sys.platform == 'linux' and os.environ.get('GITHUB_ACTIONS') == 'true'
    # Hosted Linux uses tmpfs rather than relying on the workspace filesystem.
    # macOS resolves the temporary path so /var aliases cannot disable coverage.
    with tempfile.TemporaryDirectory(dir='/dev/shm' if hosted_linux else None) as directory:
        root = Path(directory).resolve()
        inputs = roster(root, 3)
        with FolderChanges() as watch:
            manifest.check_roster(root, 'inputs', inputs, watch=watch)
            if hosted_linux or sys.platform == 'darwin':
                assert watch.unchanged() is True
            (root / inputs[0]['acquisition']['path']).with_name('undeclared.csv').write_bytes(b'extra')
            assert watch.unchanged() is False
            if hosted_linux or sys.platform == 'darwin':
                signal = 'inotify=' if hosted_linux else 'kqueue='
                assert signal in watch.invalidation_reason
                assert watch.unchanged() is False
                assert signal in watch.invalidation_reason


def test_mutation_after_enrollment_before_listing_cannot_leave_observation_clean(tmp_path):
    inputs = roster(tmp_path, 3)
    directory = (tmp_path / inputs[0]['acquisition']['path']).parent
    original = FolderChanges.watch
    injected = []

    def enroll_then_mutate(watch, path):
        original(watch, path)
        if path == directory:
            transient = directory / 'transient.csv'
            transient.write_bytes(b'extra')
            transient.unlink()
            injected.append(True)

    with FolderChanges() as watch, patch.object(FolderChanges, 'watch', enroll_then_mutate):
        manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
        assert injected == [True]
        assert watch.unchanged() is False


def test_watch_add_failure_disables_observer_and_closes_acquired_resources(tmp_path):
    from pipeline.v4 import folder_changes

    inputs = roster(tmp_path, 3)
    backend = folder_changes._MacEvents if sys.platform == 'darwin' else folder_changes._LinuxEvents
    original_add = backend.add
    original_open = folder_changes.os.open
    descriptors = []
    calls = []

    def open_directory(*args, **kwargs):
        descriptor = original_open(*args, **kwargs)
        descriptors.append(descriptor)
        return descriptor

    def fail_second_add(events, directory):
        calls.append(directory)
        if len(calls) == 1:
            descriptors.append(events._queue.fileno() if hasattr(events, '_queue') else events._fd)
        if len(calls) == 2:
            raise OSError('injected watch limit')
        original_add(events, directory)

    with patch.object(backend, 'add', fail_second_add), patch.object(folder_changes.os, 'open', open_directory):
        with FolderChanges() as watch:
            manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
            assert watch.unchanged() is False
            # Cleanup must occur at the failed enrollment, before context exit.
            for descriptor in descriptors:
                with pytest.raises(OSError):
                    os.fstat(descriptor)


@pytest.mark.parametrize('ready, expected', [
    ([], None),
    ([(18, 1)], 'inotify=0x1'),
    ([(19, 10)], 'mount_table=0xa'),
    ([(19, 10), (18, 1)], 'inotify=0x1 mount_table=0xa'),
    ([(18, 32)], 'inotify=0x20'),
])
def test_linux_keeps_the_original_poll_signals_without_polling_again(ready, expected):
    from pipeline.v4.folder_changes import _LinuxEvents

    class Poll:
        calls = 0

        def poll(self, timeout):
            assert timeout == 0
            self.calls += 1
            return ready

    # Exercise both descriptor types even when running on macOS.
    events = object.__new__(_LinuxEvents)
    events._fd = 18
    events._poll = Poll()
    assert events.change_reason() == expected
    assert events._poll.calls == 1


def test_first_observer_error_survives_fallback_without_disclosing_the_path(tmp_path):
    with FolderChanges() as watch:
        watch._directory = tmp_path
        watch._identity = tmp_path.stat()
        with patch.object(Path, 'resolve', side_effect=OSError(errno.EIO, 'private path')) as resolve:
            assert not watch.unchanged()
            assert not watch.unchanged()
            resolve.assert_called_once()
        assert not watch.active
    assert watch.invalidation_reason == f'OSError errno={errno.EIO}'


def test_empty_watch_cannot_claim_a_verified_folder():
    with FolderChanges() as watch:
        assert watch.unchanged() is False


def test_unsupported_platform_uses_full_walk_fallback(tmp_path):
    inputs = roster(tmp_path, 3)
    with patch('pipeline.v4.folder_changes.sys.platform', 'unsupported'):
        with FolderChanges() as watch:
            manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
            assert watch.unchanged() is False


def test_context_closes_observer_and_all_directory_descriptors(tmp_path):
    inputs = roster(tmp_path, 10)
    from pipeline.v4 import folder_changes
    original = folder_changes.os.open
    opened = []

    def open_directory(*args, **kwargs):
        descriptor = original(*args, **kwargs)
        opened.append(descriptor)
        return descriptor

    with patch.object(folder_changes.os, 'open', open_directory):
        with FolderChanges() as watch:
            manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
            if watch.unchanged():
                events = watch._events
                if hasattr(events, '_queue'):
                    opened.append(events._queue.fileno())
                elif hasattr(events, '_fd'):
                    opened.append(events._fd)
    for descriptor in opened:
        with pytest.raises(OSError):
            folder_changes.os.fstat(descriptor)
    assert watch.unchanged() is False


@pytest.mark.parametrize('count', [10, 100])
def test_link_free_local_roster_records_native_support(tmp_path, record_testsuite_property, count):
    inputs = roster(tmp_path, count)
    with FolderChanges() as watch:
        manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
        supported = watch.unchanged()
        record_testsuite_property(f'folder_changes_enabled_{count}_members', supported)
        assert type(supported) is bool
        # Unsupported hosts must retain the full-walk fallback. An enabled
        # observer must also remain clean on a second immediate query.
        assert watch.unchanged() is supported


@pytest.mark.parametrize('mutation', [
    'new_nested_file', 'removed_shared_header', 'renamed_hardlink_alias',
    'move_out_and_back', 'replace_nested_folder', 'replace_root',
    'replace_parent', 'directory_chmod',
])
def test_structural_change_immediately_invalidates_folder_observation(tmp_path, record_testsuite_property, mutation):
    parent = tmp_path / 'parent'
    root = parent / 'data'
    inputs = roster(root, 3)
    member = root / inputs[0]['acquisition']['path']
    header = root / inputs[0]['acquisition']['header_path']
    with FolderChanges() as watch:
        manifest.check_roster(root, 'inputs', inputs, watch=watch)
        monitored = watch.unchanged()
        record_testsuite_property(f'folder_changes_enabled_before_{mutation}', monitored)
        if mutation == 'new_nested_file':
            (member.parent / 'undeclared.csv').write_bytes(b'extra')
        elif mutation == 'removed_shared_header':
            header.unlink()
        elif mutation == 'renamed_hardlink_alias':
            alias = member.with_name('alias.csv')
            alias.hardlink_to(header)
            member.unlink()
            alias.rename(member)
        elif mutation == 'move_out_and_back':
            parked = tmp_path / 'parked.csv'
            member.rename(parked)
            parked.rename(member)
        elif mutation == 'replace_nested_folder':
            directory = member.parent
            parked = tmp_path / 'parked-folder'
            directory.rename(parked)
            directory.mkdir()
            # Restore identical bytes under the original names: content alone
            # cannot prove that the directory observation stayed continuous.
            for source in parked.iterdir():
                (directory / source.name).write_bytes(source.read_bytes())
        elif mutation == 'replace_root':
            root.rename(parent / 'parked-data')
            roster(root, 3)
        elif mutation == 'replace_parent':
            parent.rename(tmp_path / 'parked-parent')
            roster(root, 3)
        else:
            directory = member.parent
            original_mode = directory.stat().st_mode & 0o777
            directory.chmod(original_mode ^ 0o020)
        assert watch.unchanged() is False
        if monitored and mutation in ('replace_root', 'replace_parent'):
            assert watch.invalidation_reason == 'directory identity changed'


def test_local_file_symlink_uses_full_walk_fallback(tmp_path):
    inputs = roster(tmp_path, 1)
    member = tmp_path / inputs[0]['acquisition']['path']
    destination = tmp_path / 'original.csv'
    member.rename(destination)
    member.symlink_to(destination)
    with FolderChanges() as watch:
        # Existing roster semantics allow a contained file link; the native
        # observer must decline to treat this as an unchanged link-free tree.
        manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
        assert watch.unchanged() is False


@pytest.mark.parametrize('count', [10, 100])
@pytest.mark.parametrize('retry_result', ['complete', 'extra_file', 'descriptor_limit'])
def test_descriptor_exhaustion_discards_partial_inventory_and_retries_once(tmp_path, count, retry_result):
    """The optional observer may cost descriptors; an unmonitored walk is authoritative.

    Ten times the roster still permits only one interrupted walk and one full
    retry. No source rows are read here; national filesystem throughput is unknown.
    """
    inputs = roster(tmp_path, count)
    namespace = tmp_path / 'inputs'
    transient = namespace / 'transient.csv'
    transient.write_bytes(b'only present during the incomplete walk')
    original = os.walk
    starts = []
    listed_before_failure = []

    class AcquiredObserver:
        active = True

        def watch(self, _directory):
            pass

        def disable(self):
            self.active = False

        def unchanged(self):
            return self.active

    watch = AcquiredObserver()

    def walk(directory, *, onerror):
        starts.append(Path(directory))
        if len(starts) == 1:
            assert watch.active
            # Include both a disappearing file and a declared file before
            # failure. Reusing either partial set breaks the successful retry.
            for item in original(directory, onerror=onerror):
                yield item
                listed_before_failure.extend(item[2])
                if 'header.csv' in item[2]:
                    transient.unlink()
                    onerror(OSError(errno.EMFILE, 'private descriptor failure'))
                    raise AssertionError('The walk error must stop the partial inventory')
        else:
            assert len(starts) == 2
            assert not watch.active
            if retry_result == 'descriptor_limit':
                onerror(OSError(errno.EMFILE, 'private retry failure'))
            if retry_result == 'extra_file':
                (namespace / 'undeclared.csv').write_bytes(b'extra')
            yield from original(directory, onerror=onerror)

    with patch.object(manifest.os, 'walk', walk):
        if retry_result == 'complete':
            manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
        else:
            with pytest.raises(V4Error) as caught:
                manifest.check_roster(tmp_path, 'inputs', inputs, watch=watch)
            assert caught.value.code == ('unexpected_part' if retry_result == 'extra_file' else 'required_part_missing')
            assert 'private' not in str(caught.value) and str(tmp_path) not in str(caught.value)
    assert starts == [namespace, namespace]
    assert 'transient.csv' in listed_before_failure and 'header.csv' in listed_before_failure
    assert watch.unchanged() is False


@pytest.mark.parametrize('target, expected', [
    ('outside', 'unsafe_path'), ('missing', 'required_part_missing'), ('inside', None),
])
def test_retry_rechecks_starting_folder_before_listing_a_replacement(tmp_path, target, expected):
    from pipeline.v4 import service

    root = (tmp_path / 'data').resolve()
    inputs = root / 'inputs'
    inputs.mkdir(parents=True)
    (inputs / 'tile.csv').write_bytes(b'invented')
    request = {'input_directory': 'inputs', 'inputs': [{'acquisition': {'path': 'inputs/tile.csv'}}]}
    store = root / 'store'
    outside = tmp_path / 'outside'
    outside.mkdir()
    # The file itself is safe. Only the directory check can reject this layout.
    (outside / 'tile.csv').symlink_to(store / 'tile.csv')
    walks = []
    original = os.walk

    class MovingObserver:
        active = True

        def watch(self, directory):
            assert directory == inputs

        def disable(self):
            self.active = False
            inputs.rename(store)
            if target != 'missing':
                inputs.symlink_to(outside if target == 'outside' else store, target_is_directory=True)

    def interrupted(directory, *, onerror):
        walks.append(Path(directory).resolve())
        if len(walks) == 1:
            onerror(OSError(errno.EMFILE, 'interrupted listing'))
        yield from original(directory, onerror=onerror)

    def check(watch=None):
        try:
            service.check_input_folder(request, root, watch=watch)
        except V4Error as error:
            assert error.stops_run
            return error.code
        return None

    with patch.object(manifest.os, 'walk', interrupted):
        retried = check(MovingObserver())
        fresh = check()
    assert retried == fresh == expected
    assert walks == ([inputs, store, store] if target == 'inside' else [inputs])


@pytest.mark.parametrize('failure, observer', [
    (errno.EACCES, 'active'), (errno.EACCES, 'absent'),
    (errno.EMFILE, 'disabled'), (errno.EMFILE, 'absent'),
])
def test_other_listing_failures_are_fatal_without_retry(tmp_path, failure, observer):
    inputs = roster(tmp_path, 1)
    calls = []

    def fail(directory, *, onerror):
        calls.append(directory)
        onerror(OSError(failure, 'private listing failure'))
        yield  # Preserve the os.walk iterator contract.

    with FolderChanges() as watch, patch.object(manifest.os, 'walk', fail):
        if observer == 'disabled':
            watch.disable()
        with pytest.raises(V4Error) as caught:
            manifest.check_roster(tmp_path, 'inputs', inputs, watch=None if observer == 'absent' else watch)
    assert caught.value.code == 'required_part_missing'
    assert len(calls) == 1
    assert 'private' not in str(caught.value) and str(tmp_path) not in str(caught.value)


def test_native_descriptor_headroom_uses_full_roster_fallback_in_isolated_children():
    """Exercise real descriptor pressure without changing the pytest process limit."""
    if sys.platform not in ('linux', 'darwin'):
        return
    import json
    import subprocess
    import textwrap

    source = Path(__file__).resolve().parents[1] / 'pipeline/src'
    script = textwrap.dedent('''\
        import ctypes
        import json
        import os
        from pathlib import Path
        import resource
        import sys
        import tempfile
        sys.path.insert(0, sys.argv[1])
        from pipeline.v4 import manifest
        from pipeline.v4.folder_changes import FolderChanges

        ctypes.CDLL(None)  # Load native support before constraining descriptors.
        headroom = int(sys.argv[2])
        linux = sys.platform == 'linux'

        def open_descriptors():
            descriptors = set()
            for name in os.listdir('/proc/self/fd' if linux else '/dev/fd'):
                try:
                    os.fstat(int(name))
                except OSError:
                    continue  # Listing's own descriptor has already closed.
                descriptors.add(int(name))
            return descriptors
        with tempfile.TemporaryDirectory(dir='/dev/shm' if linux else None) as directory:
            root = Path(directory).resolve()
            member = root / 'inputs/nested/tile.csv'
            member.parent.mkdir(parents=True)
            member.write_bytes(b'invented fixture')
            inputs = [{'acquisition': {'path': 'inputs/nested/tile.csv'}}]
            with FolderChanges() as supported:
                manifest.check_roster(root, 'inputs', inputs, watch=supported)
                assert supported.unchanged(), 'The reproduction requires a supported local volume'
            baseline = open_descriptors()
            original_walk = os.walk
            walks = []
            def counted_walk(*args, **kwargs):
                walks.append(True)
                return original_walk(*args, **kwargs)
            manifest.os.walk = counted_walk
            previous = resource.getrlimit(resource.RLIMIT_NOFILE)
            try:
                resource.setrlimit(resource.RLIMIT_NOFILE, (max(baseline) + 1 + headroom, previous[1]))
                manifest.check_roster(root, 'inputs', inputs)  # Unmonitored control.
                assert len(walks) == 1
                walks.clear()
                with FolderChanges() as watch:
                    manifest.check_roster(root, 'inputs', inputs, watch=watch)
                    monitored = watch.unchanged()
            finally:
                resource.setrlimit(resource.RLIMIT_NOFILE, previous)
                manifest.os.walk = original_walk
            assert open_descriptors() == baseline, 'Observer descriptors leaked'
            print(json.dumps({'headroom': headroom, 'monitored': monitored, 'walks': len(walks)}))
        ''')
    supported_headroom = 3 if sys.platform == 'linux' else 4
    for headroom in range(1, supported_headroom + 1):
        result = subprocess.run([sys.executable, '-c', script, str(source), str(headroom)],
                                capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {
            'headroom': headroom, 'monitored': headroom == supported_headroom,
            'walks': 2 if 1 < headroom < supported_headroom else 1}
