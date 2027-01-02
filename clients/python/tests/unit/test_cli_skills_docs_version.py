"""The commands `perennial --version`, `perennial skills install` and `perennial get-docs`, run through `cli.main`."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

import perennial
from perennial.core import cli, docs_fetcher, skills_installer
from perennial.core.docs_fetcher import DocsFetchError, DocsRef, MainBranch, ReleaseTag
from perennial.core.skills_installer import (
    MAX_SKILL_FILE_BYTES,
    SKILL_FOLDER_NAME,
    ChangedCopyExists,
    DestinationIsLink,
    PackagedSkillMissing,
    SkillAlreadyCurrent,
    SkillInstalled,
    install_skill,
    read_packaged_skill,
)

# texts/test_skill_files.py says which files these are.
SKILL_FILE_NAMES = {path.name for path in (Path(perennial.__file__).parent / '.agents/skills/perennial').iterdir()}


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


def _installed_in(target: Path) -> Path:
    """Installs the packaged skill in `target` and gives its folder."""
    assert isinstance(install_skill(target=target, overwrite_changed=False), perennial.Ok)
    return target / SKILL_FOLDER_NAME


@pytest.mark.parametrize('overwrite_changed', [False, True])
@pytest.mark.parametrize('named', ['a folder with another copy', 'nothing'])
def test_skills_install_replaces_no_link_at_its_destination(tmp_path: Path, named: str, overwrite_changed: bool) -> None:
    linked = tmp_path / 'linked'
    if named == 'a folder with another copy':
        linked.mkdir()
        (linked / 'SKILL.md').write_text('mine', encoding='utf-8')
    target = tmp_path / 'target'
    target.mkdir()
    destination = target / SKILL_FOLDER_NAME
    destination.symlink_to(linked, target_is_directory=True)

    refused = install_skill(target=target, overwrite_changed=overwrite_changed)

    assert refused == perennial.Err(DestinationIsLink(destination=destination))
    assert destination.readlink() == linked
    assert [path.name for path in target.iterdir()] == [SKILL_FOLDER_NAME]
    assert [path.read_text(encoding='utf-8') for path in linked.glob('*')] == (['mine'] if linked.exists() else [])


def test_skills_install_takes_a_link_to_a_current_copy_and_a_linked_target(tmp_path: Path) -> None:
    current = _installed_in(tmp_path / 'first')
    target = tmp_path / 'target'
    target.mkdir()
    destination = target / SKILL_FOLDER_NAME
    destination.symlink_to(current, target_is_directory=True)
    of_the_link = install_skill(target=target, overwrite_changed=False)
    assert isinstance(of_the_link, perennial.Ok) and isinstance(of_the_link.value, SkillAlreadyCurrent)

    real = tmp_path / 'real'
    real.mkdir()
    linked_target = tmp_path / 'linked-target'
    linked_target.symlink_to(real, target_is_directory=True)
    in_the_link = install_skill(target=linked_target, overwrite_changed=False)
    assert isinstance(in_the_link, perennial.Ok) and isinstance(in_the_link.value, SkillInstalled)
    assert (real / SKILL_FOLDER_NAME / 'SKILL.md').is_file()


@pytest.mark.parametrize('kind', ['link', 'fifo', 'large file'])
def test_an_entry_that_the_read_does_not_take_makes_a_changed_copy(tmp_path: Path, kind: str) -> None:
    destination = _installed_in(tmp_path)
    entry = destination / 'SKILL.md'
    if kind == 'link':
        same = tmp_path / 'same.md'
        entry.rename(same)
        entry.symlink_to(same)
    elif kind == 'fifo':
        entry.unlink()
        os.mkfifo(entry)
    else:
        entry.write_bytes(b'x' * (MAX_SKILL_FILE_BYTES + 1))

    refused = install_skill(target=tmp_path, overwrite_changed=False)
    assert refused == perennial.Err(ChangedCopyExists(destination=destination, differing_paths=('SKILL.md',)))

    assert isinstance(install_skill(target=tmp_path, overwrite_changed=True), perennial.Ok)
    assert entry.is_file() and not entry.is_symlink()


def test_the_packaged_skill_can_be_links_to_a_cache_and_holds_no_fifo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cached = tmp_path / 'cached.md'
    cached.write_bytes(b'x' * MAX_SKILL_FILE_BYTES)
    packaged = tmp_path / 'packaged'
    packaged.mkdir()
    (packaged / 'SKILL.md').symlink_to(cached)
    monkeypatch.setattr(skills_installer, '_packaged_skill_root', lambda: packaged)
    assert read_packaged_skill() == perennial.Ok({'SKILL.md': cached.read_bytes()})

    os.mkfifo(tmp_path / 'fifo')
    (packaged / 'tasks.md').symlink_to(tmp_path / 'fifo')
    refused = read_packaged_skill()
    assert refused == perennial.Err(
        PackagedSkillMissing(location='.agents/skills/perennial', reason='tasks.md: not a regular file')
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
