"""Writes, or checks, the code lists of website/src/content/docs/typescript/tasks/errors.md from the unions of the
TypeScript client (clients/typescript/perennial/src/api/types.ts).

The program owns each code list of the page and the number of codes that the page names: the three coded reasons, the
family of `CallerTransactionFailed` and the codes of a configuration problem. The meanings in the tables are written by
hand; `--check` compares the codes of each table with its union, so a table cannot lack a code or name one too many.

    python3 -I website/scripts/errors_reference_typescript.py --check
    python3 -I website/scripts/errors_reference_typescript.py --write

`--types PATH` and `--page PATH` name other files. Exit codes: 0 the page matches, 1 the page differs, 2 the script
cannot read a union or a section.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
TYPES: Final[Path] = REPOSITORY / 'clients' / 'typescript' / 'perennial' / 'src' / 'api' / 'types.ts'
PAGE: Final[Path] = REPOSITORY / 'website' / 'src' / 'content' / 'docs' / 'typescript' / 'tasks' / 'errors.md'

EXIT_MATCHES: Final[int] = 0
EXIT_DIFFERS: Final[int] = 1
EXIT_CANNOT_RUN: Final[int] = 2

# Each coded reason: its list item, the union of its codes, and the retry condition that the line names.
REASONS: Final[tuple[tuple[str, str, str], ...]] = (
    ('TransientError', 'TransientCode', 'LATER'),
    ('DeployError', 'DeployCode', 'AFTER_DEPLOYMENT_CHANGE'),
    ('InvalidCall', 'InvalidCallCode', 'AFTER_CALL_CHANGE'),
)
CALLER_TRANSACTION_LABEL: Final[str] = 'CallerTransactionFailed'
CALLER_TRANSACTION_UNION: Final[str] = 'CallerTransactionCode'
CONFIG_HEADING: Final[str] = '## Configuration Problems'
CONFIG_UNION: Final[str] = 'CheckProblemCode'

# A table whose first column is the code, and the table of the reasons, whose second column is the code of the reason
# (a row whose code comes from another list has words there).
CODE_COLUMN: Final[str] = r'^\| `([A-Z0-9_]+)` \|'
REASON_CODE_COLUMN: Final[str] = r'^\| `[A-Za-z]+` \| `([A-Z0-9_]+)` \|'

# The heading of each table of codes, with the union that it lists and the column of the codes.
TABLES: Final[tuple[tuple[str, str, str], ...]] = (
    ('### Failure Codes (`BuiltInCode`)', 'BuiltInCode', CODE_COLUMN),
    ('### Workflow Failure Causes (`WorkflowFailureCause`)', 'WorkflowFailureCause', CODE_COLUMN),
    ('### Cancel Causes (`CancelCause`)', 'CancelCause', CODE_COLUMN),
    ('### Deadline Causes (`DeadlineCause`)', 'DeadlineCause', CODE_COLUMN),
    ('### Quarantine Reasons (`QuarantineReason`)', 'QuarantineReason', CODE_COLUMN),
    ('## Reasons of Calls', 'ReasonCode', REASON_CODE_COLUMN),
)

# A line of the page that holds the code list of the configuration problems and nothing else.
CODE_LIST_LINE: Final[re.Pattern[str]] = re.compile(r'^`[A-Z0-9_]+`(?:, `[A-Z0-9_]+`)*\.?$')
CONFIG_COUNT: Final[re.Pattern[str]] = re.compile(r'The codes of `CheckProblemCode` \(\d+ codes\):')


class CannotRun(Exception):
    """A union or a section that the script needs is not there."""


def union_codes(types: str, name: str) -> list[str]:
    """The text members of the exported union `name`, in their order. A doc comment inside a union can hold `;` and
    quoted words, so comments are left out first. A member that is no quoted text (a type name, for example) stops the
    script: its codes would be missing from the page with no sign."""
    types = re.sub(r'/\*.*?\*/', '', types, flags=re.DOTALL)
    types = re.sub(r'//[^\n]*', '', types)
    found = re.search(rf'^export type {name} =([^;]*);', types, re.MULTILINE)
    if found is None:
        raise CannotRun(f'the types have no union of codes `{name}`')
    members = [member.strip() for member in found.group(1).split('|') if member.strip()]
    codes = [literal.group(1) for member in members if (literal := re.fullmatch(r'"([A-Z0-9_]+)"', member))]
    if not members or len(codes) != len(members):
        other = [member for member in members if not re.fullmatch(r'"[A-Z0-9_]+"', member)]
        raise CannotRun(f'the union `{name}` has members that are no quoted code: {other}')
    return codes


def listed(codes: list[str]) -> str:
    return ', '.join(f'`{code}`' for code in codes)


def section(page: str, heading: str) -> tuple[int, int]:
    """Where the section of `heading` starts and ends: its lines up to the next heading."""
    start = page.find(f'{heading}\n')
    if start < 0:
        raise CannotRun(f'the page has no heading "{heading}"')
    body = start + len(heading) + 1
    following = re.search(r'^#', page[body:], re.MULTILINE)
    return body, len(page) if following is None else body + following.start()


def with_line(page: str, label: str, text: str) -> str:
    """The page with the list item of `label` replaced by `text`."""
    replaced, count = re.subn(rf'^- `{label}`.*$', lambda _: text, page, flags=re.MULTILINE)
    if count != 1:
        raise CannotRun(f'the page has {count} list items for `{label}`, not 1')
    return replaced


def with_configuration_codes(page: str, codes: list[str]) -> str:
    """The page with the count and the code list of the configuration problems."""
    start, end = section(page, CONFIG_HEADING)
    lines = page[start:end].split('\n')
    lists = [index for index, line in enumerate(lines) if CODE_LIST_LINE.match(line)]
    if len(lists) != 1:
        raise CannotRun(f'the section "{CONFIG_HEADING}" has {len(lists)} code lists, not 1')
    lines[lists[0]] = f'{listed(codes)}.'
    text = '\n'.join(lines)
    count = f'The codes of `{CONFIG_UNION}` ({len(codes)} codes):'
    text = CONFIG_COUNT.sub(count, text) if CONFIG_COUNT.search(text) else text.replace(f'{listed(codes)}.', f'{count}\n\n{listed(codes)}.')
    return page[:start] + text + page[end:]


def generate(page: str, types: str) -> str:
    """The page with every list that the program owns, written from the unions."""
    for label, union, retry in REASONS:
        codes = union_codes(types, union)
        page = with_line(page, label, f'- `{label}` ({len(codes)} codes, retry `{retry}`): {listed(codes)}.')
    family = union_codes(types, CALLER_TRANSACTION_UNION)
    page = with_line(page, CALLER_TRANSACTION_LABEL, f'- `{CALLER_TRANSACTION_LABEL}` carries one more family: {listed(family)}.')
    return with_configuration_codes(page, union_codes(types, CONFIG_UNION))


def table_differences(page: str, types: str) -> list[str]:
    """One line for each table whose codes differ from its union, or that has a code twice."""
    differences: list[str] = []
    for heading, union, column in TABLES:
        start, end = section(page, heading)
        rows = re.findall(column, page[start:end], re.MULTILINE)
        in_table = set(rows)
        codes = set(union_codes(types, union))
        if in_table != codes:
            differences.append(f'{union}: the table lacks {sorted(codes - in_table)} and has too many {sorted(in_table - codes)}')
        repeated = sorted({code for code in rows if rows.count(code) > 1})
        if repeated:
            differences.append(f'{union}: the table repeats {repeated}')
    return differences


def main() -> int:
    parser = argparse.ArgumentParser(description='Write or check the code lists of the TypeScript errors page.')
    mode = parser.add_mutually_exclusive_group(required=True)
    _ = mode.add_argument('--check', action='store_true', help='compare the page with the unions of the client')
    _ = mode.add_argument('--write', action='store_true', help='write the code lists of the page')
    _ = parser.add_argument('--types', type=Path, default=TYPES)
    _ = parser.add_argument('--page', type=Path, default=PAGE)
    arguments = parser.parse_args()
    try:
        types = arguments.types.read_text()
        page = arguments.page.read_text()
        written = generate(page, types)
        differences = table_differences(page, types)
    except (CannotRun, OSError) as problem:
        print(f'errors_reference_typescript: {problem}', file=sys.stderr)
        return EXIT_CANNOT_RUN
    if arguments.write:
        _ = arguments.page.write_text(written)
    elif written != page:
        differences.append('the code lists differ from the unions: run --write')
    for line in differences:
        print(f'errors_reference_typescript: {line}', file=sys.stderr)
    return EXIT_DIFFERS if differences else EXIT_MATCHES


if __name__ == '__main__':
    sys.exit(main())
