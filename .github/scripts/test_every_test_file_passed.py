"""The check of the report of `bun test`, on reports as Bun 1.4.4 writes them."""

from __future__ import annotations

from pathlib import Path

import every_test_file_passed
import pytest

SUITE = '<testsuite name="{0}" file="{0}" tests="{1}" assertions="0" failures="0" skipped="{2}" time="0.1" hostname="h">{3}</testsuite>'


def report_of(folder: Path, *suites: str) -> str:
    report = folder / 'report.xml'
    report.write_text(f'<?xml version="1.0" encoding="UTF-8"?>\n<testsuites name="bun test" tests="1">{"".join(suites)}</testsuites>\n')
    return str(report)


@pytest.fixture
def folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    for name in ('tests/unit/a.test.ts', 'tests/unit/tools/b.test.ts', 'tests/lint/c.test.ts'):
        file = tmp_path / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text('')
    monkeypatch.chdir(tmp_path)
    return tmp_path


A = SUITE.format('tests/unit/a.test.ts', 2, 1, '')
B = SUITE.format('tests/unit/tools/b.test.ts', 1, 0, SUITE.format('tests/unit/tools/b.test.ts', 1, 0, ''))
C = SUITE.format('tests/lint/c.test.ts', 1, 0, '')
FOLDERS = ['./tests/unit', './tests/lint']


def test_a_run_in_which_each_file_passed_a_test_is_good(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert every_test_file_passed.main([report_of(folder, A, B, C), *FOLDERS]) == 0
    assert capsys.readouterr().out == '3 of 3 test files passed a test\n'


@pytest.mark.parametrize(
    'suites',
    [pytest.param((A, C), id='not in the report'), pytest.param((A, SUITE.format('tests/unit/tools/b.test.ts', 2, 2, ''), C), id='each test skipped')],
)
def test_a_file_that_passed_no_test_is_named(folder: Path, capsys: pytest.CaptureFixture[str], suites: tuple[str, ...]) -> None:
    assert every_test_file_passed.main([report_of(folder, *suites), *FOLDERS]) == 1
    assert capsys.readouterr().err == 'error: tests/unit/tools/b.test.ts passed no test\n'


def test_a_folder_with_no_test_file_is_refused(folder: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert every_test_file_passed.main([report_of(folder, A, B, C), *FOLDERS, './tests/moved']) == 1
    assert capsys.readouterr().err == 'error: no test file in ./tests/moved\n'


@pytest.mark.parametrize('text', ['', '<testsuites><testsuite file="tests/unit/a.test.ts"/></testsuites>'])
def test_a_report_that_does_not_read_is_no_pass(folder: Path, text: str) -> None:
    (folder / 'report.xml').write_text(text)
    assert every_test_file_passed.main([str(folder / 'report.xml'), *FOLDERS]) == 2
