"""Searches through the texts of the repository: docs pages, skill files and the sources of each client. No test here loads the client."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Final

import pytest

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[4]

NUMBER: Final[str] = r'(?:\d+|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)'
# "the six `ATTEMPT_LOST_*` codes", "The eight codes of `PROCESS_LOSS_CODES`", "`PROCESS_LOSS_CODES` holds the 10 codes".
COUNT_OF_THE_SET: Final[re.Pattern[str]] = re.compile(
    rf'\b{NUMBER}\s+`?ATTEMPT_LOST_|\b{NUMBER}\s+codes\s+of\s+`?PROCESS_LOSS_CODES|PROCESS_LOSS_CODES`?\s+\w+\s+(?:the\s+)?{NUMBER}\s+codes',
    re.IGNORECASE,
)
# The pages whose program writes the number from the catalog, and the changelog, which tells what was true then.
NUMBER_ALLOWED: Final[frozenset[str]] = frozenset({
    'website/src/content/docs/tasks/errors.md',
    'website/src/content/docs/typescript/tasks/errors.md',
    'website/src/content/docs/changelog.md',
})
# The pages, the specification, and the package of each client with the skills that it ships.
FOLDERS_OF_TEXTS: Final[tuple[str, ...]] = (
    'website/src/content',
    'spec',
    'clients/python/perennial',
    'clients/typescript/perennial',
    'clients/rust/perennial',
)
SUFFIXES_OF_TEXTS: Final[frozenset[str]] = frozenset({'.md', '.mdx', '.py', '.pyi', '.ts', '.rs', '.toml'})


@pytest.mark.parametrize(
    'text',
    [
        'the six `ATTEMPT_LOST_*` codes',
        'has the two `ATTEMPT_LOST_...` codes',
        'The eight codes of `PROCESS_LOSS_CODES`: the process was lost',
        '`PROCESS_LOSS_CODES` holds the 10 codes of an attempt',
    ],
)
def test_the_pattern_finds_a_stated_number_of_process_loss_codes(text: str) -> None:
    assert COUNT_OF_THE_SET.search(text)


def test_no_hand_text_states_the_number_of_the_process_loss_codes() -> None:
    """Such a number goes wrong with the next code. A text names the set, and the errors page names its codes."""
    about_the_codes = 0
    stated: dict[str, str] = {}
    for folder in FOLDERS_OF_TEXTS:
        for path in sorted((REPOSITORY / folder).rglob('*')):
            if path.suffix not in SUFFIXES_OF_TEXTS or 'node_modules' in path.parts:
                continue
            text = path.read_text()
            about_the_codes += 'PROCESS_LOSS_CODES' in text
            found = COUNT_OF_THE_SET.search(text)
            name = path.relative_to(REPOSITORY).as_posix()
            if found is not None and name not in NUMBER_ALLOWED:
                stated[name] = found.group(0)
    assert about_the_codes > 20, 'the search reads the texts about these codes'
    assert stated == {}


def test_each_client_documents_the_limits_of_the_body_scan() -> None:
    pages = {
        'python': 'website/src/content/docs/concepts/workflows/durable-functions.md',
        'typescript': 'website/src/content/docs/typescript/concepts/workflows/durable-functions.md',
        'rust': 'website/src/content/docs/rust/concepts/workflows/workflow-api.md',
    }
    for client, relative in pages.items():
        path = REPOSITORY / relative
        # guarantee: C04p
        assert path.is_file(), (client, path)
        text = path.read_text(encoding='utf-8')
        for phrase in ('helpers', 'type aliases', 'renamed imports'):
            # guarantee: C04p
            assert phrase in text, (client, phrase)
