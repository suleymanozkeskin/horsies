"""The two changelogs of the repository: the root file and the page of the website."""

from __future__ import annotations

import re
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[4]
ROOT_CHANGELOG = REPOSITORY_ROOT / 'CHANGELOG.md'
WEBSITE_CHANGELOG = REPOSITORY_ROOT / 'website' / 'src' / 'content' / 'docs' / 'changelog.md'
_HEADING = re.compile(r'^## \[?(Unreleased|\d+\.\d+\.\d+)\]?', re.MULTILINE)


def _sections(text: str) -> dict[str, str]:
    """The body of each `## [version]` or `## version` section, with every white space run cut to one space."""
    matches = list(_HEADING.finditer(text))
    found: dict[str, str] = {}
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        found[match.group(1)] = ' '.join(text[match.end() : end].split())
    return found


def test_both_changelogs_exist() -> None:
    assert ROOT_CHANGELOG.is_file() and WEBSITE_CHANGELOG.is_file()


def test_the_same_versions_are_released_in_both_changelogs() -> None:
    root = set(_sections(ROOT_CHANGELOG.read_text()))
    website = set(_sections(WEBSITE_CHANGELOG.read_text()))
    assert root == website, (sorted(root - website), sorted(website - root))


def test_the_unreleased_section_has_the_same_words_in_both_changelogs() -> None:
    root = _sections(ROOT_CHANGELOG.read_text())
    website = _sections(WEBSITE_CHANGELOG.read_text())
    assert 'Unreleased' in root and 'Unreleased' in website
    assert root['Unreleased'] == website['Unreleased']


def test_each_client_documents_the_limits_of_the_body_scan() -> None:
    pages = {
        'python': 'website/src/content/docs/concepts/workflows/durable-functions.md',
        'typescript': 'website/src/content/docs/typescript/concepts/workflows/durable-functions.md',
        'rust': 'website/src/content/docs/rust/concepts/workflows/workflow-api.md',
    }
    for client, relative in pages.items():
        path = REPOSITORY_ROOT / relative
        # guarantee: C04p
        assert path.is_file(), (client, path)
        text = path.read_text(encoding='utf-8')
        for phrase in ('helpers', 'type aliases', 'renamed imports'):
            # guarantee: C04p
            assert phrase in text, (client, phrase)
