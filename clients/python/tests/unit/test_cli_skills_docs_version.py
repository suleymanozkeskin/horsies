"""The commands `perennial --version`, `perennial skills install` and `perennial get-docs`, run through `cli.main`."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

import perennial
from perennial.core import cli, docs_fetcher, skills_installer
from perennial.core.docs_fetcher import DocsFetchError, DocsRef, MainBranch, ReleaseTag
from perennial.core.skills_installer import (
    ChangedCopyExists,
    MAX_SKILL_FILE_BYTES,
    PackagedSkillMissing,
    SKILL_FOLDER_NAME,
    TargetNotDirectory,
    TreeBoundExceeded,
    _read_installed_files,  # pyright: ignore[reportPrivateUsage]  # SAFETY: the test checks TreeBoundExceeded from the bounded tree reader directly
    install_skill,
    read_packaged_skill,
)

SKILL_FILE_NAMES = {'SKILL.md', 'tasks.md', 'workflows.md', 'configs.md', 'monitoring.md'}


def test_version_prints_the_package_version(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(['--version']) == cli.EXIT_OK
    assert capsys.readouterr().out.strip() == f'perennial {perennial.__version__}'


def test_skills_install_writes_the_five_files_then_reports_current(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(['skills', 'install', '--target', str(tmp_path)]) == cli.EXIT_OK
    destination = tmp_path / SKILL_FOLDER_NAME
    assert {path.name for path in destination.iterdir()} == SKILL_FILE_NAMES
    assert f'installed 5 files to {destination}' in capsys.readouterr().out
    assert cli.main(['skills', 'install', '--target', str(tmp_path)]) == cli.EXIT_OK
    assert f'{destination} is already current' in capsys.readouterr().out


def test_skills_install_copies_the_packaged_bytes(tmp_path: Path) -> None:
    assert cli.main(['skills', 'install', '--target', str(tmp_path)]) == cli.EXIT_OK
    packaged = read_packaged_skill()
    assert isinstance(packaged, perennial.Ok)
    for name, content in packaged.value.items():
        assert (tmp_path / SKILL_FOLDER_NAME / name).read_bytes() == content


def test_skills_install_refuses_a_changed_copy_until_force(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(['skills', 'install', '--target', str(tmp_path)]) == cli.EXIT_OK
    edited = tmp_path / SKILL_FOLDER_NAME / 'tasks.md'
    edited.write_text('edited by hand', encoding='utf-8')
    capsys.readouterr()
    assert cli.main(['skills', 'install', '--target', str(tmp_path)]) == cli.EXIT_TOOL_FAILED
    assert 'tasks.md' in capsys.readouterr().err and edited.read_text(encoding='utf-8') == 'edited by hand'
    assert cli.main(['skills', 'install', '--target', str(tmp_path), '--force']) == cli.EXIT_OK
    assert edited.read_text(encoding='utf-8') != 'edited by hand'


def test_skills_install_refuses_a_target_that_is_a_file(tmp_path: Path) -> None:
    target = tmp_path / 'file'
    target.write_text('x', encoding='utf-8')
    assert cli.main(['skills', 'install', '--target', str(target)]) == cli.EXIT_TOOL_FAILED


def test_skills_install_refuses_a_symlink_at_destination(tmp_path: Path) -> None:
    real_dir = tmp_path / 'real'
    real_dir.mkdir()
    sentinel = real_dir / 'keep.txt'
    sentinel.write_text('untouched', encoding='utf-8')
    target = tmp_path / 'target'
    target.mkdir()
    destination = target / SKILL_FOLDER_NAME
    destination.symlink_to(real_dir, target_is_directory=True)

    refused = install_skill(target=target, overwrite_changed=False)
    assert isinstance(refused, perennial.Err)
    assert refused.error == TargetNotDirectory(path=destination)

    forced = install_skill(target=target, overwrite_changed=True)
    assert isinstance(forced, perennial.Err)
    assert forced.error == TargetNotDirectory(path=destination)

    assert destination.is_symlink()
    assert sentinel.read_text(encoding='utf-8') == 'untouched'
    assert [path.name for path in target.iterdir()] == [SKILL_FOLDER_NAME]


def test_skills_install_refuses_a_symlink_at_target(tmp_path: Path) -> None:
    real_dir = tmp_path / 'real'
    real_dir.mkdir()
    target = tmp_path / 'target'
    target.symlink_to(real_dir, target_is_directory=True)

    refused = install_skill(target=target, overwrite_changed=False)
    assert isinstance(refused, perennial.Err)
    assert refused.error == TargetNotDirectory(path=target)
    assert list(real_dir.iterdir()) == []


def test_skills_install_refuses_a_symlink_inside_installed_folder(tmp_path: Path) -> None:
    installed = install_skill(target=tmp_path, overwrite_changed=False)
    assert isinstance(installed, perennial.Ok)
    destination = tmp_path / SKILL_FOLDER_NAME
    outside = tmp_path / 'outside.md'
    skill_md = destination / 'SKILL.md'
    outside.write_bytes(skill_md.read_bytes())
    skill_md.unlink()
    skill_md.symlink_to(outside)

    read_result = _read_installed_files(destination)
    assert isinstance(read_result, perennial.Err)
    assert read_result.error == TreeBoundExceeded(path='SKILL.md', reason='symbolic link is not allowed')

    refused = install_skill(target=tmp_path, overwrite_changed=False)
    assert isinstance(refused, perennial.Err)
    assert refused.error == ChangedCopyExists(destination=destination, differing_paths=('SKILL.md',))


def test_read_packaged_skill_refuses_symlinks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    outside = tmp_path / 'secret.md'
    outside.write_text('secret', encoding='utf-8')
    pkg_dir = tmp_path / 'pkg'
    pkg_dir.mkdir()
    (pkg_dir / 'SKILL.md').write_text('skill', encoding='utf-8')
    (pkg_dir / 'linked.md').symlink_to(outside)

    monkeypatch.setattr(skills_installer, '_packaged_skill_root', lambda: pkg_dir)
    inside = read_packaged_skill()
    assert isinstance(inside, perennial.Err)
    assert inside.error == PackagedSkillMissing(
        location='.agents/skills/perennial',
        reason='symbolic link is not allowed',
    )

    real_pkg = tmp_path / 'real_pkg'
    real_pkg.mkdir()
    (real_pkg / 'SKILL.md').write_text('skill', encoding='utf-8')
    link_pkg = tmp_path / 'link_pkg'
    link_pkg.symlink_to(real_pkg, target_is_directory=True)

    monkeypatch.setattr(skills_installer, '_packaged_skill_root', lambda: link_pkg)
    at_root = read_packaged_skill()
    assert isinstance(at_root, perennial.Err)
    assert at_root.error == PackagedSkillMissing(
        location='.agents/skills/perennial',
        reason='symbolic link is not allowed',
    )


def test_skills_read_refuses_a_file_larger_than_the_byte_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / 'skill'
    folder.mkdir()
    skill_md = folder / 'SKILL.md'
    skill_md.write_bytes(b'x' * (MAX_SKILL_FILE_BYTES + 1))

    result = _read_installed_files(folder)
    assert isinstance(result, perennial.Err)
    assert result.error == TreeBoundExceeded(
        path='SKILL.md',
        reason=f'file is larger than {MAX_SKILL_FILE_BYTES} bytes',
    )

    monkeypatch.setattr(skills_installer, '_packaged_skill_root', lambda: folder)
    packaged = read_packaged_skill()
    assert isinstance(packaged, perennial.Err)
    assert packaged.error == PackagedSkillMissing(
        location='.agents/skills/perennial',
        reason=f'file is larger than {MAX_SKILL_FILE_BYTES} bytes',
    )

    skill_md.write_bytes(b'x' * MAX_SKILL_FILE_BYTES)
    at_bound = _read_installed_files(folder)
    assert isinstance(at_bound, perennial.Ok)
    assert len(at_bound.value['SKILL.md']) == MAX_SKILL_FILE_BYTES


@pytest.mark.skipif(sys.platform == 'win32', reason='FIFOs require POSIX')
def test_skills_read_refuses_a_fifo_without_opening_it(tmp_path: Path) -> None:
    if sys.platform == 'win32':
        return
    folder = tmp_path / 'skill'
    folder.mkdir()
    (folder / 'SKILL.md').write_text('skill', encoding='utf-8')
    os.mkfifo(folder / 'pipe.md')

    result = _read_installed_files(folder)
    assert isinstance(result, perennial.Err)
    assert result.error == TreeBoundExceeded(
        path='pipe.md',
        reason='entry is not a regular file',
    )


def test_get_docs_fetches_the_ref_of_the_installed_version(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    seen: list[tuple[DocsRef, str]] = []

    def fake_fetch(*, ref: DocsRef, output_dir: str = docs_fetcher.DEFAULT_OUTPUT_DIR) -> int:
        seen.append((ref, output_dir))
        return 1

    monkeypatch.setattr(cli, 'fetch_docs', fake_fetch)
    monkeypatch.setattr(cli, '_core_version', lambda: '0.9.0')
    assert cli.main(['get-docs', '--output', str(tmp_path / 'docs')]) == cli.EXIT_OK
    assert cli.main(['get-docs', '--output', str(tmp_path / 'docs'), '--ref', 'main']) == cli.EXIT_OK
    assert seen == [(ReleaseTag(name='v0.9.0'), str(tmp_path / 'docs')), (MainBranch(), str(tmp_path / 'docs'))]


def test_get_docs_refuses_a_development_version_and_reports_a_failed_download(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, '_core_version', lambda: '0.9.0.dev1')
    assert cli.main(['get-docs']) == cli.EXIT_TOOL_FAILED
    assert '--ref main' in capsys.readouterr().err

    def failing_fetch(*, ref: DocsRef, output_dir: str = docs_fetcher.DEFAULT_OUTPUT_DIR) -> int:
        raise DocsFetchError('no network')

    monkeypatch.setattr(cli, 'fetch_docs', failing_fetch)
    monkeypatch.setattr(cli, '_core_version', lambda: '0.9.0')
    assert cli.main(['get-docs']) == cli.EXIT_TOOL_FAILED
    assert 'no network' in capsys.readouterr().err
