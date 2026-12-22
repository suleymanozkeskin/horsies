# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportCallIssue=false, reportArgumentType=false, reportUntypedFunctionDecorator=false
"""The execution classes of a task and the caps of a queue, as `create` checks them, and the config objects that cannot
be changed after they are built."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest

import horsies
from tests.flow_support import Num

SECONDS = timedelta(seconds=1)
URL = 'postgresql://user:pw@db.example/app'


def _workers() -> horsies.Worker:
    return horsies.Worker(
        'w',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=SECONDS),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=SECONDS),
        isolated=horsies.IsolatedProcesses(count=1),
    )


def _create(*tasks: horsies.AnyTask) -> horsies.Ok[horsies.AsyncHorsies] | horsies.Err[horsies.InvalidConfig]:
    return horsies.AsyncHorsies.create(
        horsies.Definitions(tasks=tuple(tasks)), database=horsies.Database(url=URL), worker=_workers()
    )


def _async_task(name: str, **options: Any) -> horsies.AnyTask:
    @horsies.task(
        name,
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        **{'execution': horsies.Execution.SHARED, 'timeout': 5 * SECONDS, 'cancel_grace': SECONDS, **options},
    )
    async def body(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value.n)

    # SAFETY: the options reach the decorator by dict spread, so the checker cannot see the `Task` that it gives
    return cast('horsies.AnyTask', body)


def _blocking_task(name: str, **options: Any) -> horsies.AnyTask:
    @horsies.task(
        name,
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        **{'execution': horsies.Execution.SHARED, 'timeout': 5 * SECONDS, **options},
    )
    def body(attempt: horsies.Attempt, value: Num) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value.n)

    # SAFETY: the options reach the decorator by dict spread, so the checker cannot see the `Task` that it gives
    return cast('horsies.AnyTask', body)


def test_the_execution_classes_are_isolated_and_shared() -> None:
    assert {member.name for member in horsies.Execution} == {'ISOLATED', 'SHARED'}


def test_a_shared_task_with_an_async_body_a_shared_task_with_a_def_body_and_an_isolated_task_of_each_kind_are_accepted() -> None:
    isolated_async = _async_task('pu_iso_async', execution=horsies.Execution.ISOLATED)
    isolated_def = _blocking_task('pu_iso_def', execution=horsies.Execution.ISOLATED)
    created = _create(_async_task('pu_shared_async'), _blocking_task('pu_shared_def'), isolated_async, isolated_def)
    assert isinstance(created, horsies.Ok), created


def test_a_shared_task_with_a_def_body_and_a_cancel_grace_is_refused_because_a_thread_seat_cannot_be_cancelled() -> None:
    created = _create(_blocking_task('pu_def_grace', cancel_grace=SECONDS))
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is horsies.CheckProblemCode.CANCEL_GRACE_ON_BLOCKING_SHARED_TASK
    assert problem.subject.text == 'task pu_def_grace'
    # The detail is the core's (the rule moved to the core): the declared grace and why a thread seat takes none.
    assert '`cancel_grace_micros` is 1000000' in problem.detail, problem.detail
    assert 'thread seat, which cannot be cancelled' in problem.detail, problem.detail


@pytest.mark.parametrize('choice', list(horsies.OnStopRequest))
def test_a_shared_task_that_names_a_stop_request_choice_is_refused(choice: horsies.OnStopRequest) -> None:
    for name, make in (('pu_async_stop', _async_task), ('pu_def_stop', _blocking_task)):
        created = _create(make(name, on_stop_request=choice))
        assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
        (problem,) = created.error.problems
        assert problem.code is horsies.CheckProblemCode.ON_STOP_REQUEST_ON_SHARED_TASK
        assert problem.subject.text == f'task {name}'
    assert isinstance(_create(_async_task('pu_iso_stop', execution=horsies.Execution.ISOLATED, on_stop_request=choice)), horsies.Ok)


@pytest.mark.parametrize('execution', [horsies.Execution.SHARED, horsies.Execution.ISOLATED])
def test_a_task_with_no_timeout_is_a_type_error_that_names_the_argument(execution: horsies.Execution) -> None:
    with pytest.raises(TypeError, match="missing 1 required keyword-only argument: 'timeout'"):
        horsies.task(  # pyright: ignore[reportCallIssue]  # SAFETY: the decorator call lacks an argument, on purpose
            'pu_no_timeout', execution=execution, retry=horsies.Retry.none(), retention=horsies.Retention.days(7)
        )


def test_an_execution_value_that_is_not_a_class_is_refused_with_an_error_that_names_the_value() -> None:
    with pytest.raises((TypeError, ValueError, horsies.HorsiesDefect), match='PARALLEL'):
        _async_task('pu_parallel', execution='PARALLEL')


def test_a_queue_cap_of_zero_is_refused_once_as_the_queue_naming_the_least_cap_when_a_worker_is_configured() -> None:
    queue = horsies.Queue('pu_cap', priority=1, cap=horsies.Cap.at_most(0))
    created = _create(_async_task('pu_cap_task', queue=queue))
    assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
    (problem,) = created.error.problems
    # The check of the core owns the bound of a queue cap (spec: `Cap.at_most(1..2,147,483,647)`).
    assert (problem.code, problem.subject.text, problem.detail) == (
        horsies.CheckProblemCode.VALUE_OUT_OF_BOUND,
        'queue pu_cap',
        '`cap` is 0; the bound is 1..=2147483647',
    )


def test_a_negative_queue_cap_is_refused_as_an_invalid_config() -> None:
    queue = horsies.Queue('pu_cap_negative', priority=1, cap=horsies.Cap.at_most(-1))
    created = _create(_async_task('pu_cap_negative_task', queue=queue))
    assert isinstance(created, horsies.Err), created


def test_a_queue_cap_of_one_is_accepted() -> None:
    queue = horsies.Queue('pu_cap_one', priority=1, cap=horsies.Cap.at_most(1))
    assert isinstance(_create(_async_task('pu_cap_one_task', queue=queue)), horsies.Ok)


def test_the_config_objects_cannot_be_changed_after_they_are_built() -> None:
    database = horsies.Database(url=URL)
    worker = horsies.Worker('w', isolated=horsies.IsolatedProcesses(count=1))
    with pytest.raises(AttributeError):
        database.url = 'postgresql://other/db'  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: a frozen database refuses an assignment; the test assigns on purpose
    with pytest.raises(AttributeError):
        worker.name = 'other'  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: a frozen worker refuses an assignment; the test assigns on purpose
