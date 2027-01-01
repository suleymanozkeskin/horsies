"""A thread of the core keeps its Python thread state between two bodies. A live worker runs the bodies in its child
processes."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Never

import pytest

import perennial

from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import end, sent
from tests.extension import thread_state_app as app_module
from tests.extension.thread_state_app import NOT_SET, SeenByABody

APP = 'tests.extension.thread_state_app:app'
WAIT_SECONDS = 60
BODIES = 6
"""More than the threads that serve one seat, so at least one of them runs two bodies."""
RUNS = 100


async def _value_of[In, T](app: perennial.AsyncPerennial, task: perennial.Task[In, T, Never], value: In) -> T:
    ended = await end(app, await sent(app, task, value), seconds=WAIT_SECONDS)
    assert isinstance(ended, perennial.Completed), ended
    return ended.value


def _assert_default_variables(body: SeenByABody) -> None:
    """No context variable that another body, the import of the app or the start hook set."""
    assert (body.context_variable, body.context_variable_set_before_the_bodies) == (NOT_SET, NOT_SET), body


def _assert_kept(seen: Sequence[SeenByABody]) -> None:
    """`seen` belongs to the bodies 1, 2, 3 ... in their order: each finds the thread local of the body before it on its
    thread, and each context variable at its default."""
    last_on: dict[int, int] = {}
    for number, body in enumerate(seen, start=1):
        assert body.thread_local == last_on.get(body.thread, NOT_SET), (number, seen)
        _assert_default_variables(body)
        last_on[body.thread] = number
    assert len(last_on) < len(seen), f'no thread ran two bodies: {seen}'


@pytest.mark.asyncio
async def test_a_thread_local_stays_on_the_thread_and_a_context_variable_ends_with_its_body(db_url: str) -> None:
    async with running_worker(APP, db_url):
        async with producer(app_module.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app)
            for task in (app_module.on_a_thread_seat, app_module.in_an_isolated_child):
                _assert_kept([await _value_of(app, task, number) for number in range(1, BODIES + 1)])


@pytest.mark.asyncio
async def test_an_async_body_starts_with_each_context_variable_at_its_default(db_url: str) -> None:
    async with running_worker(APP, db_url):
        async with producer(app_module.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app)

            async def seen_beside_bodies_that_set_one() -> list[SeenByABody]:
                setting = [_value_of(app, app_module.leaves_a_variable, number) for number in range(1, 4)]
                looking = [_value_of(app, app_module.sees_the_variables, None) for _ in range(20)]
                _set, seen = await asyncio.gather(asyncio.gather(*setting), asyncio.gather(*looking))
                return seen

            for _round in range(5):
                for body in await seen_beside_bodies_that_set_one():
                    _assert_default_variables(body)


@pytest.mark.asyncio
async def test_a_run_makes_no_python_thread_state(db_url: str) -> None:
    """Before, each attach of a thread of the core made one: three for an async run and one for a blocking run."""
    async with running_worker(APP, db_url):
        async with producer(app_module.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app)
            for states, body in (
                (app_module.states_of_the_async_child, app_module.on_an_async_seat),
                (app_module.states_of_the_thread_child, app_module.on_a_thread_seat),
            ):
                _ = await _value_of(app, body, 0)
                before = await _value_of(app, states, None)
                _ = await asyncio.gather(*(_value_of(app, body, number) for number in range(RUNS)))
                made = await _value_of(app, states, None) - before
                assert made < RUNS // 4, f'{made} thread states for {RUNS} runs of {body.name}'
