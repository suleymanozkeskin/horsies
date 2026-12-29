# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a definition and a setting refuse, and what a task records: the keywords of `perennial.task`, the retry codes of a
task, the timeout of a task, the compiled form of an `async def` task, and a log format that does not exist."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest

import perennial
from perennial import Definitions, Execution, Ok, Retention, Retry, TaskResult
from perennial.core import compile as compile_mod


# SAFETY: `compile_app_definitions` gives a plain bridge dict whose `tasks` entry is a list of task dicts
# and the compiled tasks are mappings of task option names to their wire values
def _compiled_tasks(compiled: dict[str, object]) -> list[dict[str, object]]:  # SAFETY: a compiled app definition is a bridge mapping with values of different types
    # SAFETY: `compile_app_definitions` gives a plain bridge dict whose `tasks` entry is a list of task option mappings
    return cast('list[dict[str, object]]', compiled['tasks'])

LARGEST_TIMEOUT = timedelta(milliseconds=2**32 - 1)


class _Declared(perennial.Error, code='FS3_DECLARED'):
    note: str


class _Undeclared(perennial.Error, code='FS3_UNDECLARED'):
    note: str


class _OtherUndeclared(perennial.Error, code='FS3_OTHER_UNDECLARED'):
    note: str


def _task(name: str, **kwargs: Any) -> perennial.AnyTask:
    options: dict[str, Any] = {  # SAFETY: the options of `perennial.task` are keyword arguments of different types; the cases override single options
        'execution': Execution.SHARED,
        'timeout': timedelta(seconds=5),
        'cancel_grace': timedelta(seconds=1),
        'retry': Retry.none(),
        'retention': Retention.days(7),
    }
    options.update(kwargs)

    @perennial.task(name, **options)
    async def body(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int, _Declared]:
        _ = attempt
        return Ok(value)

    return body


def _problems(task: perennial.AnyTask) -> list[perennial.ConfigProblem]:
    checked = perennial.check(Definitions(tasks=(task,)))
    assert isinstance(checked, perennial.Err), checked
    assert isinstance(checked.error, perennial.InvalidConfig), checked
    return list(checked.error.problems)


# --- the keywords of the decorator ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    'keyword',
    [
        pytest.param({'retry_for': ['RATE_LIMITED']}, id='retry_for-at-the-top'),
        pytest.param({'queue_nam': 'default'}, id='misspelled-queue'),
    ],
)
def test_the_task_decorator_refuses_a_keyword_that_it_does_not_have_and_makes_no_task(keyword: dict[str, Any]) -> None:  # SAFETY: the parametrized case is the keyword arguments of `perennial.task`, of different types
    name = next(iter(keyword))
    with pytest.raises(TypeError, match=f"unexpected keyword argument '{name}'"):
        _ = _task('fs3_unknown_keyword', **keyword)


# --- the timeout of a task ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ('timeout', 'micros'),
    [
        pytest.param(timedelta(seconds=1), 1_000_000, id='the-least-1-s'),
        pytest.param(LARGEST_TIMEOUT, 4_294_967_295_000, id='the-largest-49.7-days'),
    ],
)
def test_a_task_with_the_least_or_the_largest_timeout_passes_the_check_and_compiles_with_that_timeout(
    timeout: timedelta, micros: int
) -> None:
    task = _task('fs3_timeout_at_a_bound', timeout=timeout)
    checked = perennial.check(Definitions(tasks=(task,)))
    assert isinstance(checked, perennial.Ok), checked
    compiled = compile_mod.compile_app_definitions(Definitions(tasks=(task,)))
    (entry,) = compiled['tasks']  # pyright: ignore[reportGeneralTypeIssues]  # SAFETY: `compile_app_definitions` gives a plain dict whose `tasks` entry is a list of dicts that the type does not declare
    assert entry['timeout_micros'] == micros  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare


@pytest.mark.parametrize(
    'timeout',
    [
        pytest.param(timedelta(milliseconds=999), id='999-ms'),
        pytest.param(timedelta(0), id='zero'),
        pytest.param(LARGEST_TIMEOUT + timedelta(milliseconds=1), id='one-ms-above-the-largest'),
        pytest.param(timedelta(days=100_000), id='100000-days'),
    ],
)
def test_a_task_with_a_timeout_outside_its_bounds_is_refused_by_the_check(timeout: timedelta) -> None:
    task = _task('fs3_timeout_out_of_bounds', timeout=timeout)
    checked = perennial.check(Definitions(tasks=(task,)))
    assert isinstance(checked, perennial.Err), checked


# --- the compiled form of an async def task ---------------------------------------------------------------------------


def test_an_async_def_task_keeps_its_name_and_compiles_with_its_timeout_its_grace_and_its_execution_mode() -> None:
    task = _task('fs3_async_task', timeout=timedelta(milliseconds=5000), cancel_grace=timedelta(milliseconds=1500))
    compiled = compile_mod.compile_app_definitions(Definitions(tasks=(task,)))
    (entry,) = compiled['tasks']  # pyright: ignore[reportGeneralTypeIssues]  # SAFETY: `compile_app_definitions` gives a plain dict whose `tasks` entry is a list of dicts that the type does not declare
    assert task.name == 'fs3_async_task'
    assert entry['name'] == 'fs3_async_task'  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare
    assert entry['timeout_micros'] == 5_000_000  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare
    assert entry['cancel_grace_micros'] == 1_500_000  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare
    assert entry['execution_mode'] == 'SHARED_ASYNC'  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare


def test_an_isolated_task_compiles_the_cancel_grace_it_declares_whatever_its_stop_request_is() -> None:
    grace = timedelta(milliseconds=1500)

    @perennial.task(
        'fs3_isolated_left',
        execution=Execution.ISOLATED,
        timeout=timedelta(seconds=5),
        cancel_grace=grace,
        on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY,
        retry=Retry.none(),
        retention=Retention.days(7),
    )
    async def left(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @perennial.task(
        'fs3_isolated_killed',
        execution=Execution.ISOLATED,
        timeout=timedelta(seconds=5),
        cancel_grace=grace,
        on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
        retry=Retry.none(),
        retention=Retention.days(7),
    )
    async def killed(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    compiled = compile_mod.compile_app_definitions(Definitions(tasks=(left, killed)))
    entries = _compiled_tasks(compiled)
    assert [entry['name'] for entry in entries] == ['fs3_isolated_left', 'fs3_isolated_killed']  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare
    assert [entry['cancel_grace_micros'] for entry in entries] == [1_500_000, 1_500_000]  # pyright: ignore[reportIndexIssue]  # SAFETY: an entry of the compiled `tasks` list is a plain dict whose members the type does not declare


def test_a_task_with_a_one_character_name_passes_the_check_and_compiles_under_that_name() -> None:
    task = _task('a')
    assert isinstance(perennial.check(Definitions(tasks=(task,))), perennial.Ok)
    compiled = compile_mod.compile_app_definitions(Definitions(tasks=(task,)))
    assert [entry['name'] for entry in compiled['tasks']] == ['a']  # pyright: ignore[reportIndexIssue, reportGeneralTypeIssues]  # SAFETY: `compile_app_definitions` gives a plain dict whose `tasks` entry is a list of dicts that the type does not declare


# --- the retry codes of a task ------------------------------------------------------------------------------------------


def test_a_retry_on_an_error_that_the_task_does_not_declare_is_a_problem_that_names_the_task_and_the_code() -> None:
    task = _task(
        'fs3_retry_undeclared',
        retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(_Undeclared,)),
    )
    (problem,) = _problems(task)
    assert problem.code is perennial.CheckProblemCode.RETRY_CODE_NOT_DECLARED_BY_TASK
    assert problem.subject.text == 'task fs3_retry_undeclared'
    assert 'FS3_UNDECLARED' in problem.detail


def test_each_retry_code_that_the_task_does_not_declare_is_its_own_problem_and_a_declared_code_adds_none() -> None:
    task = _task(
        'fs3_retry_two_undeclared',
        retry=Retry.fixed(
            max_attempts=2, delay=timedelta(seconds=1), on=(_Undeclared, _Declared, _OtherUndeclared)
        ),
    )
    problems = _problems(task)
    assert [p.code for p in problems] == [perennial.CheckProblemCode.RETRY_CODE_NOT_DECLARED_BY_TASK] * 2
    # The API names no order of the problems of one task: the two codes are the two problems, each once.
    assert sorted(p.detail for p in problems) == [
        '`FS3_OTHER_UNDECLARED` is not an error code that the task declares',
        '`FS3_UNDECLARED` is not an error code that the task declares',
    ]


def test_a_text_in_the_list_of_retry_codes_is_refused_with_an_error_that_names_the_entry() -> None:
    entry = 'BROKR_ERROR'
    task = _task('fs3_retry_text', retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(entry,)))  # pyright: ignore[reportArgumentType]  # SAFETY: the test lists a text where the type wants a built-in code or an error class, to see the refusal of the check
    problems = _problems(task)
    assert any('BROKR_ERROR' in p.detail for p in problems), problems


# --- a log format that does not exist -------------------------------------------------------------------------------------


def test_a_log_format_that_is_not_a_member_of_the_closed_enum_is_refused() -> None:
    telemetry = perennial.Telemetry(logs='XML')  # pyright: ignore[reportArgumentType]  # SAFETY: the test gives a text where the type wants a `LogFormat`, to see the refusal of the check
    task = _task('fs3_log_format')
    created = perennial.AsyncPerennial.create(
        Definitions(tasks=(task,)),
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:55433/fs3_never_connected'),
        telemetry=telemetry,
    )
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
