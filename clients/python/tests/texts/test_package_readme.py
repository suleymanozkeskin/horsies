"""The README of the repository is the page of the Python package on PyPI, which shows it outside of the repository."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

PYTHON_ROOT = Path(__file__).resolve().parents[2]
README = PYTHON_ROOT / 'README.md'
# The target of a Markdown link or picture, and of `src`, `srcset` and `href` in HTML.
TARGET = re.compile(r'\]\(<?([^)\s>]+)|\b(?:src|srcset|href)="([^"]+)"')


def targets(text: str) -> list[str]:
    return [markdown or html for markdown, html in TARGET.findall(text)]


def test_the_package_takes_the_readme_and_the_licence_of_the_repository() -> None:
    project = tomllib.loads((PYTHON_ROOT / 'pyproject.toml').read_text(encoding='utf-8'))['project']
    assert project['readme'] == 'README.md' and 'LICENSE' in project['license-files']
    for name in ('README.md', 'LICENSE'):
        assert (PYTHON_ROOT / name).resolve() == PYTHON_ROOT.parents[1] / name
        assert len((PYTHON_ROOT / name).read_text(encoding='utf-8')) > 500


def test_each_link_and_picture_works_outside_of_the_repository() -> None:
    found = targets(README.read_text(encoding='utf-8'))
    assert len(found) > 10
    assert [target for target in found if not target.startswith(('https://', '#', 'mailto:'))] == []


def test_a_link_to_a_file_of_the_repository_is_found() -> None:
    assert targets('![a](docs/a.png) <img src="b.png"> [c](https://c)') == ['docs/a.png', 'b.png', 'https://c']
