# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Definition values outside their bounds and definition rules that the core reports: at `check` and at `create`."""

from __future__ import annotations

from datetime import timedelta
from typing import Never
from pathlib import Path

import pytest

import perennial
from perennial import Execution, Ok, Retention, Retry, TaskResult

SEC = timedelta(seconds=1)
RET = Retention.days(7)
URL = 'postgresql://user:pw@db.example/app'


class _FirstSameCode(perennial.Error, code='PY6_SAME_CODE'):
    a: int


class _SecondSameCode(perennial.Error, code='PY6_SAME_CODE'):
    b: str


def _worker() -> perennial.Worker:
    return perennial.Worker(
        'py6_worker',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=SEC),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=SEC),
        isolated=perennial.IsolatedProcesses(count=1),
    )


def _create(definitions: perennial.Definitions) -> perennial.Ok[perennial.AsyncPerennial] | perennial.Err[perennial.InvalidConfig]:
    return perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=URL), worker=_worker())


def _task(name: str) -> perennial.Task[int, int, Never]:
    @perennial.task(
        name,
        execution=Execution.SHARED,
        timeout=5 * SEC,
        cancel_grace=SEC,
        retry=Retry.none(),
        retention=RET,
    )
    async def body(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    return body


def _async_workflow(name: str, *, version: int = 1, max_steps_per_segment: int = 1000) -> perennial.DurableFunction[int, int, Never]:
    @perennial.durable_function(
        name,
        version=version,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
        max_steps_per_segment=max_steps_per_segment,
    )
    async def body(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        return Ok(value)

    return body


def _codes(result: object) -> list[perennial.CheckProblemCode]:  # SAFETY: `result` is the outcome of `check` or `create`; the asserts below narrow it to an `Err` with an `InvalidConfig`
    assert isinstance(result, perennial.Err), result
    assert isinstance(result.error, perennial.InvalidConfig), result.error
    return [problem.code for problem in result.error.problems]


def _check_and_create_codes(definitions: perennial.Definitions) -> tuple[list[perennial.CheckProblemCode], list[perennial.CheckProblemCode]]:
    return _codes(perennial.check(definitions)), _codes(_create(definitions))


@pytest.mark.parametrize(
    ('definitions', 'code', 'subject'),
    [
        pytest.param(
            perennial.Definitions(tasks=(_task(''),)),
            perennial.CheckProblemCode.NAME_INVALID,
            'task ',
            id='empty_task_name',
        ),
        pytest.param(
            perennial.Definitions(tasks=(_task('a' * 256),)),
            perennial.CheckProblemCode.NAME_INVALID,
            'task ' + 'a' * 256,
            id='task_name_above_255_bytes',
        ),
        pytest.param(
            perennial.Definitions(tasks=(_task('\u00e9' * 128),)),
            perennial.CheckProblemCode.NAME_INVALID,
            'task ' + '\u00e9' * 128,
            id='task_name_above_255_utf8_bytes',
        ),
        pytest.param(
            perennial.Definitions(workflows=(_async_workflow('py6_version_zero', version=0),)),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'workflow py6_version_zero version 0',
            id='workflow_version_zero',
        ),
        pytest.param(
            perennial.Definitions(workflows=(_async_workflow('py6_steps_zero', max_steps_per_segment=0),)),
            perennial.CheckProblemCode.VALUE_OUT_OF_BOUND,
            'workflow py6_steps_zero version 1',
            id='max_steps_per_segment_zero',
        ),
    ],
)
def test_an_out_of_bound_definition_value_is_a_coded_problem_at_check_and_at_create(
    definitions: perennial.Definitions, code: perennial.CheckProblemCode, subject: str
) -> None:
    checked, created = _check_and_create_codes(definitions)
    assert code in checked, checked
    assert code in created, created
    for result in (perennial.check(definitions), _create(definitions)):
        assert isinstance(result, perennial.Err), result
        assert isinstance(result.error, perennial.InvalidConfig), result.error
        assert any(problem.code is code and problem.subject.text == subject for problem in result.error.problems)


def test_two_error_classes_with_one_code_give_error_code_repeated_at_check_and_create() -> None:
    @perennial.task('py6_two_errors', execution=Execution.SHARED, timeout=5 * SEC, cancel_grace=SEC, retry=Retry.none(), retention=RET)
    async def two_errors(
        attempt: perennial.AsyncAttempt, value: int
    ) -> TaskResult[int, _FirstSameCode | _SecondSameCode]:
        _ = attempt
        return Ok(value)

    checked, created = _check_and_create_codes(perennial.Definitions(tasks=(two_errors,)))
    assert perennial.CheckProblemCode.ERROR_CODE_REPEATED in checked
    assert perennial.CheckProblemCode.ERROR_CODE_REPEATED in created


def test_two_definitions_with_one_error_code_each_are_no_problem() -> None:
    @perennial.task('py6_first_error', execution=Execution.SHARED, timeout=5 * SEC, cancel_grace=SEC, retry=Retry.none(), retention=RET)
    async def first_error(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int, _FirstSameCode]:
        _ = attempt
        return Ok(value)

    @perennial.task('py6_second_error', execution=Execution.SHARED, timeout=5 * SEC, cancel_grace=SEC, retry=Retry.none(), retention=RET)
    async def second_error(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int, _SecondSameCode]:
        _ = attempt
        return Ok(value)

    assert isinstance(perennial.check(perennial.Definitions(tasks=(first_error, second_error))), perennial.Ok)
    assert isinstance(_create(perennial.Definitions(tasks=(first_error, second_error))), perennial.Ok)


def test_two_run_limits_with_one_name_give_run_limit_name_repeated_at_check_and_create() -> None:
    first = perennial.RunLimit('py6_same_limit', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
    second = perennial.RunLimit('py6_same_limit', initial_max_open=2, when_full=perennial.WhenFull.WAIT)

    def task(name: str, limit: perennial.RunLimit) -> perennial.Task[int, int, Never]:
        @perennial.task(
            name,
            execution=Execution.SHARED,
            timeout=5 * SEC,
            cancel_grace=SEC,
            retry=Retry.none(),
            retention=RET,
            run_limit=limit,
        )
        async def body(attempt: perennial.AsyncAttempt, value: int) -> TaskResult[int]:
            _ = attempt
            return Ok(value)

        return body

    checked, created = _check_and_create_codes(perennial.Definitions(tasks=(task('py6_limit_one', first), task('py6_limit_two', second))))
    assert perennial.CheckProblemCode.RUN_LIMIT_NAME_REPEATED in checked
    assert perennial.CheckProblemCode.RUN_LIMIT_NAME_REPEATED in created


def test_a_durable_function_that_runs_itself_as_a_child_has_no_child_nesting_problem() -> None:
    """The child nesting rule of the core is about graph child nodes with a fixed input; a durable function that runs
    itself as a child has no client-only problem."""

    @perennial.durable_function(
        'py6_self_child',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
    )
    async def self_child(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        child = await ctx.run_child(self_child, value)
        _ = child
        return Ok(value)

    checked = perennial.check(perennial.Definitions(workflows=(self_child,)))
    assert isinstance(checked, perennial.Ok), checked
    assert checked.value.findings == (), checked


def test_a_durable_function_that_runs_itself_as_a_child_with_a_computed_input_has_no_child_nesting_problem() -> None:
    """The rule names a child with a fixed input; a computed input can end the nesting (the engine also bounds the
    depth of a run tree). The body passes `value - 1` and stops at 0."""

    @perennial.durable_function(
        'py6_countdown_child',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
    )
    async def countdown(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        if value > 0:
            child = await ctx.run_child(countdown, value - 1)
            _ = child
        return Ok(value)

    checked = perennial.check(perennial.Definitions(workflows=(countdown,)))
    assert isinstance(checked, perennial.Ok), checked
    assert checked.value.findings == (), checked


def test_open_in_a_durable_body_gives_durable_body_reads_file() -> None:
    @perennial.durable_function(
        'py6_open_body',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
    )
    async def open_body(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        with open('/etc/hosts') as handle:  # noqa: ASYNC230 -- this body is the refused form
            _ = handle.read()
        return Ok(value)

    checked = _codes(perennial.check(perennial.Definitions(workflows=(open_body,))))
    assert perennial.CheckProblemCode.DURABLE_BODY_READS_FILE in checked


def test_path_read_text_in_a_durable_body_gives_durable_body_reads_file() -> None:
    @perennial.durable_function(
        'py6_path_body',
        version=1,
        execution=Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
    )
    async def path_body(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        _ = Path('/etc/hosts').read_text()
        return Ok(value)

    checked = _codes(perennial.check(perennial.Definitions(workflows=(path_body,))))
    assert perennial.CheckProblemCode.DURABLE_BODY_READS_FILE in checked


def test_invalid_config_text_lists_every_problem_code_subject_and_detail() -> None:
    definitions = perennial.Definitions(
        tasks=(_task(''),),
        workflows=(_async_workflow('py6_detail_version', version=0),),
    )
    result = perennial.check(definitions)
    assert isinstance(result, perennial.Err), result
    assert isinstance(result.error, perennial.InvalidConfig), result.error
    detail = result.error.detail
    assert detail is not None
    assert detail.startswith('2 problem(s) in the configuration or the definitions: ')
    assert 'NAME_INVALID' in detail and 'task ' in detail
    assert 'VALUE_OUT_OF_BOUND' in detail and 'workflow py6_detail_version version 0' in detail
    assert 'a name is 1 to 255 bytes' in detail
    assert '`version` is 0; the bound is 1..=32767' in detail


def test_a_def_body_on_an_isolated_workflow_is_allowed_by_the_core_body_kind_rule() -> None:
    @perennial.durable_function(
        'py6_isolated_def',
        version=1,
        execution=Execution.ISOLATED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        retention=RET,
    )
    def isolated_def(ctx: perennial.WorkflowContext, value: int) -> perennial.WorkflowResult[int]:
        _ = ctx
        return Ok(value)

    checked = perennial.check(perennial.Definitions(workflows=(isolated_def,)))
    assert isinstance(checked, Ok), checked
