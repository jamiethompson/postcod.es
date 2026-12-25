"""Every walk must verify every member, even after a previous walk succeeded."""
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'pipeline/src'))
from pipeline.v4 import cli, manifest
from pipeline.v4.errors import V4Error
from v4_policy_fixture import make_request


def roster(root, count):
    header = 'inputs/manual/header.csv'
    paths = [f'inputs/tiles/group_{index % 3}/tile_{index}.csv' for index in range(count)]
    for relative in [*paths, header]:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'fixture\n')
    return [dict(parser={'schema': 'v4.native-open-names-parser/1'},
                 acquisition={'path': path, 'header_path': header}) for path in paths]


@pytest.mark.parametrize('count', [10, 100])
def test_roster_resolves_root_once_and_every_member_strictly(tmp_path, count):
    inputs = roster(tmp_path, count)
    original = Path.resolve
    calls = []

    def resolve(path, *args, **kwargs):
        calls.append((path, kwargs.get('strict', args[0] if args else False)))
        return original(path, *args, **kwargs)

    with patch.object(Path, 'resolve', resolve):
        manifest.check_roster(tmp_path, 'inputs', inputs)
    assert sum(path == tmp_path and not strict for path, strict in calls) == 1
    assert {path for path, strict in calls if strict} == {
        tmp_path / item['acquisition']['path'] for item in inputs
    } | {tmp_path / inputs[0]['acquisition']['header_path']}
    assert sum(strict for _, strict in calls) == count + 1


@pytest.mark.parametrize('mutation,code', [
    ('missing', 'required_part_missing'), ('extra', 'unexpected_part'),
    ('directory_symlink', 'unsafe_path'), ('escaping_symlink', 'unsafe_path'),
    ('hardlink', 'duplicate_file_identity'),
])
def test_nested_roster_keeps_path_failures(tmp_path, mutation, code):
    root = tmp_path / 'data'
    inputs = roster(root, 2)
    member = root / inputs[0]['acquisition']['path']
    if mutation == 'missing':
        member.unlink()
    elif mutation == 'extra':
        member.with_name('extra.csv').write_bytes(b'extra')
    elif mutation == 'directory_symlink':
        (member.parent / 'alias').symlink_to(root / 'inputs/manual', target_is_directory=True)
    elif mutation == 'escaping_symlink':
        outside = tmp_path / 'outside.csv'
        outside.write_bytes(b'outside')
        member.unlink()
        member.symlink_to(outside)
    else:
        member.unlink()
        member.hardlink_to(root / inputs[0]['acquisition']['header_path'])
    with pytest.raises(V4Error) as caught:
        manifest.check_roster(root, 'inputs', inputs)
    assert caught.value.code == code


def test_standalone_safe_path_resolves_a_symlink_root(tmp_path):
    root = tmp_path / 'data'
    inputs = roster(root, 1)
    alias = tmp_path / 'alias'
    alias.symlink_to(root, target_is_directory=True)
    relative = inputs[0]['acquisition']['path']
    assert manifest.safe_path(alias, relative) == (root / relative).resolve(strict=True)


def test_declared_input_folder_link_is_walked_only_inside_the_data_root(tmp_path):
    root = tmp_path / 'data'
    inputs = roster(root, 2)
    declared = root / 'inputs'
    store = root / 'store'
    declared.rename(store)
    declared.symlink_to(store, target_is_directory=True)
    manifest.check_roster(root, 'inputs', inputs)

    # The linked folder must still be listed in full.
    extra = store / 'extra.csv'
    extra.write_bytes(b'extra')
    with pytest.raises(V4Error) as caught:
        manifest.check_roster(root, 'inputs', inputs)
    assert caught.value.code == 'unexpected_part'
    extra.unlink()

    # Identical contents outside the data root cannot satisfy the declaration.
    outside = tmp_path / 'outside'
    store.rename(outside)
    declared.unlink()
    declared.symlink_to(outside, target_is_directory=True)
    with pytest.raises(V4Error) as caught:
        manifest.check_roster(root, 'inputs', inputs)
    assert caught.value.code == 'unsafe_path'


def test_walking_the_same_root_again_detects_a_missing_header(tmp_path):
    inputs = roster(tmp_path, 10)
    manifest.check_roster(tmp_path, 'inputs', inputs)
    (tmp_path / inputs[0]['acquisition']['header_path']).unlink()
    with pytest.raises(V4Error) as caught:
        manifest.check_roster(tmp_path, 'inputs', inputs)
    assert caught.value.code == 'required_part_missing'


def test_unreadable_subdirectory_cannot_hide_an_extra_file_from_lock(tmp_path, capsys):
    spec = tmp_path / 'request.json'
    spec.write_text(json.dumps(make_request(tmp_path)))
    output = tmp_path / 'lock.json'
    args = ['lock', '--environment', 'lab', '--root', str(tmp_path.resolve()),
            '--spec', str(spec), '--out', str(output)]
    hidden = tmp_path / 'inputs' / 'unreadable'
    hidden.mkdir()
    (hidden / 'undeclared.csv').write_bytes(b'extra')
    denied = hidden.resolve()
    scan = os.scandir

    def deny_subdirectory(path):
        if Path(path) == denied:
            raise PermissionError('fixture path must stay private')
        return scan(path)

    with patch.object(os, 'scandir', deny_subdirectory):
        assert cli.main(args) == 2
    response = capsys.readouterr().out
    assert json.loads(response)['error']['code'] == 'required_part_missing'
    assert 'fixture path' not in response and str(tmp_path) not in response
    assert not output.exists()

    # With access restored the hidden file must now be reported as extra.
    assert cli.main(args) == 2
    assert json.loads(capsys.readouterr().out)['error']['code'] == 'unexpected_part'
    assert not output.exists()


def test_nonregular_entry_is_refused_without_opening_it(tmp_path):
    inputs = roster(tmp_path, 1)
    os.mkfifo(tmp_path / 'inputs' / 'unexpected.pipe')
    with pytest.raises(V4Error) as caught:
        manifest.check_roster(tmp_path, 'inputs', inputs)
    assert caught.value.code == 'required_part_missing'
