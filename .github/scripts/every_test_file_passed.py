"""Refuses a run of `bun test` in which a test file passed no test: `every_test_file_passed.py <report> <folder>...`

`bun test` ends with 0 when a file registers no test, or skips each one. Its JUnit report (`--reporter=junit`) names each file with the
numbers of its tests, and leaves out a file with no test. The folders are read from the folder where `bun test` ran, and a test file is
`*.test.ts`. Exit status: 0 when each test file passed a test, 1 when one did not or a folder has no test file, 2 when the report does not read.
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ElementTree
from pathlib import Path


def passed_by_file(report: Path) -> dict[str, int]:
    """The number of passed tests of each file in `report`. Errors: `OSError`, `ElementTree.ParseError`, and `ValueError` or `KeyError`
    when a count is missing."""
    passed: dict[str, int] = {}
    for suite in ElementTree.parse(report).getroot().findall('testsuite'):
        name = suite.attrib['file']
        ran = int(suite.attrib['tests']) - int(suite.attrib['skipped']) - int(suite.attrib['failures'])
        passed[name] = passed.get(name, 0) + ran
    return passed


def files_without_a_pass(test_files: list[str], passed: dict[str, int]) -> list[str]:
    return [name for name in test_files if passed.get(name, 0) < 1]


def main(arguments: list[str]) -> int:
    report, *folders = arguments
    files_of = {folder: sorted(path.as_posix() for path in Path(folder).rglob('*.test.ts')) for folder in folders}
    for folder, files in files_of.items():
        if not files:
            print(f'error: no test file in {folder}', file=sys.stderr)
            return 1
    test_files = [name for files in files_of.values() for name in files]
    try:
        passed = passed_by_file(Path(report))
    except (OSError, ElementTree.ParseError, KeyError, ValueError) as cause:
        print(f'error: the report {report} does not read: {cause!r}', file=sys.stderr)
        return 2
    empty = files_without_a_pass(test_files, passed)
    for name in empty:
        print(f'error: {name} passed no test', file=sys.stderr)
    print(f'{len(test_files) - len(empty)} of {len(test_files)} test files passed a test')
    return 1 if empty else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
