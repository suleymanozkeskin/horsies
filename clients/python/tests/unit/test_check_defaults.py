"""`check` lists every default that a definition uses, and `horsies check` prints each one as a line.

The core gives the list; the three clients print the same line for it: `[DEFAULT] <option> (<subject>): <value>`. The exit
statuses of the command are the closed `CheckExitCode` set of the core.
"""

from __future__ import annotations

import sys
import types
from datetime import timedelta
from typing import Final

import pytest

import horsies
import horsies._core as _core
from horsies import (
    AsyncAttempt,
    AsyncWorkflowContext,
    DefaultedOption,
    DefinitionDefaults,
    Definitions,
    Execution,
    Ok,
    Queue,
    Retention,
    Retry,
    TaskResult,
    UsedDefault,
    WorkflowResult,
)
from horsies._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from horsies.core import cli as cli_mod

SECOND: Final = timedelta(seconds=1)

ALL_DEFAULTS: Final = (
    UsedDefault(DefaultedOption.QUEUE, 'default (priority 50)'),
    UsedDefault(DefaultedOption.RETRY, 'none (at most one attempt)'),
    UsedDefault(DefaultedOption.RETENTION, '7 days'),
    UsedDefault(DefaultedOption.CANCEL_GRACE, '5 s'),
)


def _definitions(default_retention: Retention = Retention.days(7)) -> Definitions:
    @horsies.task('plain_task', execution=Execution.SHARED, timeout=10 * SECOND)
    async def plain_task(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @horsies.task(
        'named_task',
        execution=Execution.SHARED,
        timeout=10 * SECOND,
        queue=Queue('named_queue', priority=10),
        retry=Retry.fixed(max_attempts=2, delay=2 * SECOND, on=(horsies.BuiltInCode.TASK_TIMEOUT,)),
        retention=Retention.days(30),
        cancel_grace=2 * SECOND,
    )
    async def named_task(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @horsies.durable_function('plain_flow', version=1, execution=Execution.SHARED, deadline=timedelta(minutes=5))
    async def plain_flow(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(value)

    return Definitions(
        tasks=(plain_task, named_task), workflows=(plain_flow,), default_retention=default_retention
    )


def _passed(definitions: Definitions) -> horsies.CheckPassed:
    answer = horsies.check(definitions)
    assert isinstance(answer, Ok), answer
    return answer.value


def test_check_lists_the_defaults_that_each_definition_uses() -> None:
    """A definition that names only the required parts uses all four defaults; a definition that names each option
    uses none; a workflow version has the queue and the retention."""
    assert _passed(_definitions()).defaults == (
        DefinitionDefaults(subject=horsies.CheckSubject(text='task plain_task'), used=ALL_DEFAULTS),
        DefinitionDefaults(
            subject=horsies.CheckSubject(text='workflow plain_flow version 1'),
            used=(ALL_DEFAULTS[0], ALL_DEFAULTS[2]),
        ),
    )


def test_a_default_retention_of_the_definitions_is_the_retention_that_check_lists() -> None:
    listed = _passed(_definitions(Retention.days(14))).defaults
    assert UsedDefault(DefaultedOption.RETENTION, '14 days') in listed[0].used


def _install(monkeypatch: pytest.MonkeyPatch, definitions: Definitions) -> str:
    module = types.ModuleType('_horsies_check_defaults_mod')
    # kein-slop: ignore[no-dynamic-getattr] -- the fake module holds one attribute with a fixed name
    module.__dict__['DEFS'] = definitions
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return f'{module.__name__}:DEFS'


def test_the_check_command_prints_one_line_for_each_default_and_exits_0(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    locator = _install(monkeypatch, _definitions())
    assert cli_mod.main(['check', locator]) == cli_mod.EXIT_OK
    out = capsys.readouterr()
    assert out.out.splitlines() == [
        'check passed: 3 definitions, 0 builders',
        '[DEFAULT] queue (task plain_task): default (priority 50)',
        '[DEFAULT] retry (task plain_task): none (at most one attempt)',
        '[DEFAULT] retention (task plain_task): 7 days',
        '[DEFAULT] cancel_grace (task plain_task): 5 s',
        '[DEFAULT] queue (workflow plain_flow version 1): default (priority 50)',
        '[DEFAULT] retention (workflow plain_flow version 1): 7 days',
    ]
    assert out.err == ''


def test_the_exit_statuses_of_the_check_command_are_the_closed_set_of_the_core() -> None:
    assert [
        cli_mod.EXIT_OK,
        cli_mod.EXIT_FINDINGS,
        cli_mod.EXIT_REFUSED,
        cli_mod.EXIT_TRANSIENT,
        cli_mod.EXIT_IMPORT_ERROR,
        cli_mod.EXIT_USAGE_INVALID,
    ] == [0, 1, 2, 3, 5, 64]
    assert cli_mod.EXIT_USAGE_INVALID == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.USAGE_INVALID]
    assert [_core.check_exit_code_named(name) for name in ('PASSED', 'FINDINGS', 'PROBLEMS', 'TRANSIENT')] == [0, 1, 2, 3]
    with pytest.raises(ValueError, match='unknown check exit code'):
        _core.check_exit_code_named('passed')


def test_a_list_of_problems_and_findings_ends_by_its_worst_entry() -> None:
    assert _core.check_exit_code_of_listed(0, 0) == 0
    assert _core.check_exit_code_of_listed(0, 3) == 1
    assert _core.check_exit_code_of_listed(1, 0) == 2
    assert _core.check_exit_code_of_listed(2, 5) == 2
    assert _core.check_exit_code_of_not_run('TRANSIENT_FAULT') == 3
    assert _core.check_exit_code_of_not_run('DEPLOY_REFUSAL') == 2
    with pytest.raises(ValueError, match='unknown cause'):
        _core.check_exit_code_of_not_run('OTHER')
