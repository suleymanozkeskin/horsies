"""The errors reference page of the website is the text that its program writes, and lists every code of the closed enums
of the client."""

from __future__ import annotations

import importlib.util
import re
from enum import Enum
from pathlib import Path
from types import ModuleType
from typing import Final

import pytest

import perennial

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[4]
SCRIPT: Final[Path] = REPOSITORY / 'website' / 'scripts' / 'errors_reference.py'


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location('errors_reference', SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_page_is_the_text_that_its_program_writes() -> None:
    """A change of the page by hand must also be in the program: the next write would delete it."""
    module = load_script()
    assert module.check_page(module.PAGE.read_text(), module.read_reasons(module.REASONS)) == []


def test_a_change_of_the_page_by_hand_is_reported() -> None:
    module = load_script()
    page = module.PAGE.read_text().replace('Run the whole transaction again.', 'Run it again.', 1)
    [problem] = module.check_page(page, module.read_reasons(module.REASONS))
    assert problem.startswith('the page differs from the generated text')


def test_the_page_lists_every_code_of_the_client_enums() -> None:
    module = load_script()
    assert module.check_structure(module.PAGE.read_text()) == []


def test_a_page_without_a_code_of_the_client_is_reported() -> None:
    module = load_script()
    page = module.PAGE.read_text().replace('`QUARANTINE_NOT_CURRENT`', '`X`')
    first_code = next(iter(module.r.BuiltInCode)).value
    page = page.replace(f'| `{first_code}` |', '| `NOT_A_CODE` |', 1)
    problems = module.check_structure(page)
    assert any('BuiltInCode' in line and first_code in line for line in problems)


@pytest.mark.parametrize(
    'catalog',
    [perennial.TransientCode, perennial.DeployCode, perennial.InvalidCallCode, perennial.CheckProblemCode],
    ids=lambda catalog: catalog.__name__,
)
def test_a_page_with_another_number_of_codes_than_the_client_is_reported(catalog: type[Enum]) -> None:
    module = load_script()
    page = module.PAGE.read_text()
    number = len(catalog)
    assert page.count(f'({number} codes') == 1
    problems = module.check_structure(page.replace(f'({number} codes', f'({number + 1} codes'))
    assert problems == [f'`{catalog.__name__}`: the page says {number + 1} codes, the client has {number}']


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


def test_the_page_names_each_process_loss_code_and_each_lost_attempt_outside_the_set() -> None:
    module = load_script()
    [line] = [line for line in module.PAGE.read_text().splitlines() if line.startswith('`PROCESS_LOSS_CODES` ')]
    codes = [code.value for code in perennial.PROCESS_LOSS_CODES]
    assert f'the {len(codes)} codes' in line
    named = re.findall(r'`([A-Z_]+)`', line)[1:]
    left_out = [
        code.value
        for code in perennial.BuiltInCode
        if code.value.startswith('ATTEMPT_LOST_') and code.value not in codes
    ]
    assert named == [*codes, *left_out]


def test_the_retry_page_says_for_each_process_loss_code_when_it_comes() -> None:
    page = (REPOSITORY / 'website' / 'src' / 'content' / 'docs' / 'tasks' / 'retry-policy.md').read_text()
    section = page.split('### What Ends an Attempt This Way\n', 1)[1].split('\n### ', 1)[0]
    listed = re.findall(r'^\| `([A-Z_]+)` \|', section, re.MULTILINE)
    assert sorted(listed) == sorted(code.value for code in perennial.PROCESS_LOSS_CODES)
