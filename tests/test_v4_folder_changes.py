"""A folder observation is reusable only while its watched tree stays unchanged."""
from pathlib import Path
import os
import sys
import tempfile
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline/src'))
from pipeline.v4 import manifest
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
        record_testsuite_property(f'folder_changes_enabled_before_{mutation}', watch.unchanged())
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
