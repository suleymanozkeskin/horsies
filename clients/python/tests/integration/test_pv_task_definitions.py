# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A task that a factory function makes: it closes over a helper, a lambda or a name of its own, and it runs."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import Num, open_runtime, run_idle


def _make_with_a_helper_function(name: str) -> Any:
    def helper(value: int) -> int:
        return value + 40

    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )
    async def body(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(helper(value.n))

    return body


def _make_with_a_lambda_helper(name: str) -> Any:
    helper: Callable[[int], int] = lambda value: value + 40  # noqa: E731

    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )
    async def body(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(helper(value.n))

    return body


def _make_with_a_body_named_wrapper(name: str) -> Any:
    def helper(value: int) -> int:
        return value + 40

    @horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )
    async def wrapper(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(helper(value.n))

    return wrapper


_MAKERS = [
    pytest.param(_make_with_a_helper_function, id='helper-function'),
    pytest.param(_make_with_a_lambda_helper, id='lambda-helper'),
    pytest.param(_make_with_a_body_named_wrapper, id='body-named-wrapper'),
]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('make', _MAKERS)
async def test_a_task_that_a_factory_makes_with_a_helper_is_accepted_by_create_and_runs_to_its_value(
    db_url: str, make: Callable[[str], Any]
) -> None:
    task = make('pv_factory_task')
    runtime = await open_runtime(horsies.Definitions(tasks=(task,)), db_url)
    async with runtime:
        sent = await runtime.app.send(task, Num(n=2))
        assert isinstance(sent, horsies.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert ended == horsies.Completed(42)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_two_tasks_of_one_factory_with_two_names_are_two_tasks_that_each_run(db_url: str) -> None:
    first = _make_with_a_helper_function('pv_factory_first')
    second = _make_with_a_helper_function('pv_factory_second')
    runtime = await open_runtime(horsies.Definitions(tasks=(first, second)), db_url)
    async with runtime:
        sent_first = await runtime.app.send(first, Num(n=1))
        sent_second = await runtime.app.send(second, Num(n=2))
        assert isinstance(sent_first, horsies.Sent) and isinstance(sent_second, horsies.Sent)
        await run_idle(runtime)
        ended_first = await runtime.app.wait(sent_first.run, max_wait=timedelta(seconds=5))
        ended_second = await runtime.app.wait(sent_second.run, max_wait=timedelta(seconds=5))
    assert (ended_first, ended_second) == (horsies.Completed(41), horsies.Completed(42))


def test_the_task_object_has_the_declared_task_name() -> None:
    assert _make_with_a_helper_function('pv_declared_name').name == 'pv_declared_name'
