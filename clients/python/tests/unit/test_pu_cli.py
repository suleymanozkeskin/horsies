# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""What `perennial check` prints and where, the app locator forms, and the message of an app that does not import."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import types
from datetime import timedelta

import pytest

import perennial
from perennial.core import cli as cli_mod
from tests.flow_support import Num


def _definitions(queue_name: str = 'pu_cli_q') -> perennial.Definitions:
    @perennial.task(
        'pu_cli_task',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        output_limit=perennial.OutputLimit.UNLIMITED,
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
        queue=perennial.Queue(queue_name, priority=1),
    )
    async def pu_cli_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
        _ = attempt
        return perennial.Ok(value.n)

    return perennial.Definitions(tasks=(pu_cli_task,))


def _install(monkeypatch: pytest.MonkeyPatch, name: str, **attributes: object) -> None:
    module = types.ModuleType(name)
    vars(module).update(attributes)
    monkeypatch.setitem(sys.modules, name, module)


def test_a_passing_check_prints_the_counts_on_stdout_and_nothing_on_stderr_and_exits_0(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _install(monkeypatch, '_pu_cli_ok', DEFS=_definitions())
    code = cli_mod.main(['check', '_pu_cli_ok:DEFS'])
    captured = capsys.readouterr()
    assert code == cli_mod.EXIT_OK
    # The task names its queue, its retry, its retention, its cancel grace and its output limit explicitly: no default is listed.
    assert captured.out == 'check passed: 1 definitions, 0 builders\n'
    assert captured.err == ''


def test_a_refused_check_prints_each_problem_with_its_severity_code_subject_and_detail_on_stderr_and_exits_8(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _install(monkeypatch, '_pu_cli_bad', DEFS=_definitions(queue_name=''))
    code = cli_mod.main(['check', '_pu_cli_bad:DEFS'])
    captured = capsys.readouterr()
    assert code == cli_mod.EXIT_PROBLEMS
    assert captured.out == ''
    lines = captured.err.splitlines()
    assert lines, captured
    problem_lines = [line for line in lines if line.startswith('[')]
    assert problem_lines, captured
    assert all(line.startswith('[PROBLEM] NAME_INVALID (') for line in problem_lines), lines
    assert 'a name is 1 to 255 bytes; the name `` has 0 bytes' in captured.err


def test_a_locator_with_no_attribute_reads_the_attribute_named_app(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(monkeypatch, '_pu_cli_default_attr', app=_definitions())
    assert cli_mod.main(['check', '_pu_cli_default_attr']) == cli_mod.EXIT_OK


def test_a_locator_reads_an_attribute_path_with_dots(monkeypatch: pytest.MonkeyPatch) -> None:
    holder = types.SimpleNamespace(inner=types.SimpleNamespace(defs=_definitions()))
    _install(monkeypatch, '_pu_cli_dotted', holder=holder)
    assert cli_mod.main(['check', '_pu_cli_dotted:holder.inner.defs']) == cli_mod.EXIT_OK


@pytest.mark.parametrize(
    ('locator', 'phrase'),
    [
        pytest.param('_pu_cli_no_such_module:app', 'No module named', id='module-not-found'),
        pytest.param('_pu_cli_missing_attr:absent', 'absent', id='attribute-not-found'),
    ],
)
def test_an_app_that_does_not_import_prints_the_cause_after_app_import_raised_and_exits_5(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], locator: str, phrase: str
) -> None:
    _install(monkeypatch, '_pu_cli_missing_attr')
    code = cli_mod.main(['check', locator])
    captured = capsys.readouterr()
    assert code == cli_mod.EXIT_IMPORT_ERROR
    assert captured.err.startswith('APP_IMPORT_RAISED: ') and phrase in captured.err, captured.err


def test_a_module_that_raises_when_it_is_imported_exits_5_and_names_the_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    broken = types.ModuleType('_pu_cli_raises')

    def fail_on_access(name: str) -> object:
        raise RuntimeError('the module failed at import')

    broken.__getattr__ = fail_on_access  # type: ignore[attr-defined]  # SAFETY: a module attribute `__getattr__` that the checker does not declare for a module
    monkeypatch.setitem(sys.modules, '_pu_cli_raises', broken)
    code = cli_mod.main(['check', '_pu_cli_raises:app'])
    assert code == cli_mod.EXIT_IMPORT_ERROR
    assert 'the module failed at import' in capsys.readouterr().err


def test_a_value_that_is_not_an_app_or_definitions_is_exit_64_and_names_its_type(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _install(monkeypatch, '_pu_cli_wrong', value=123)
    code = cli_mod.main(['check', '_pu_cli_wrong:value'])
    assert code == cli_mod.EXIT_USAGE_INVALID
    assert 'expected AsyncPerennial, Perennial, or Definitions; got int' in capsys.readouterr().err


def test_the_exit_codes_are_the_named_numbers_and_a_usage_error_is_64() -> None:
    assert (
        cli_mod.EXIT_OK,
        cli_mod.EXIT_DEPLOYMENT_PROBLEM,
        cli_mod.EXIT_TRANSIENT,
        cli_mod.EXIT_IMPORT_ERROR,
        cli_mod.EXIT_FINDINGS,
        cli_mod.EXIT_PROBLEMS,
        cli_mod.EXIT_USAGE_INVALID,
    ) == (0, 3, 4, 6, 7, 8, 64)


@pytest.mark.parametrize(
    'arguments',
    [
        pytest.param([], id='no-command'),
        pytest.param(['unknown-command'], id='unknown-command'),
        pytest.param(['worker'], id='worker-without-locator'),
        pytest.param(['check', '--no-such-option', 'a:b'], id='unknown-option'),
        pytest.param(['installation', 'reset', 'a:b'], id='reset-without-current'),
    ],
)
def test_the_command_run_as_a_module_exits_64_for_a_usage_error(arguments: list[str]) -> None:
    ran = subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', *arguments],
        cwd=pathlib.Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert ran.returncode == 64, ran.stderr
