"""Every revert check names an existing file and a `find` text that occurs exactly once in it."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
CHECK_FILES = ('ci/revert-checks.toml', 'ci/revert-checks-merged.toml')


def _checks() -> list[tuple[str, dict[str, object]]]:
    found: list[tuple[str, dict[str, object]]] = []
    for check_file in CHECK_FILES:
        document = tomllib.loads((REPOSITORY / check_file).read_text(encoding='utf-8'))
        found.extend((check_file, check) for check in document.get('check', []))
    return found


def test_the_check_files_hold_checks() -> None:
    assert len(_checks()) > 0


@pytest.mark.parametrize(('check_file', 'check'), _checks(), ids=lambda value: value['id'] if isinstance(value, dict) else value)
def test_a_check_names_an_existing_file_and_a_find_text_that_occurs_once(check_file: str, check: dict[str, object]) -> None:
    target = REPOSITORY / str(check['file'])
    assert target.is_file(), f'{check_file}: {check["id"]} names {check["file"]}, which does not exist'
    count = target.read_text(encoding='utf-8').count(str(check['find']))
    assert count == 1, f'{check_file}: {check["id"]} find text occurs {count} times in {check["file"]}'
