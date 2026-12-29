"""The commands `perennial --version`, `perennial skills install` and `perennial get-docs`, run through `cli.main`."""

from __future__ import annotations

from pathlib import Path

import pytest

import perennial
from perennial.core import cli, docs_fetcher
from perennial.core.docs_fetcher import DocsFetchError, DocsRef, MainBranch, ReleaseTag
from perennial.core.skills_installer import SKILL_FOLDER_NAME, read_packaged_skill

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
