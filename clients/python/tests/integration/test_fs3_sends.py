# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The arguments and the forms of a send on the test runtime: a delay of zero, a delayed send while sends are refused,
a send to a queue that no definition registers, the blocking send on a thread that runs an event loop and outside it,
the text of a refused input, and the retention class that a send names."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Never

import psycopg
import pytest

import perennial

import perennial.sets
from tests.flow_support import open_runtime, run_idle, table_count
from tests.task_support import shared_task


@shared_task('fs3_double', retention=perennial.Retention.days(7))
async def _double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@shared_task('fs3_double_14', retention=perennial.Retention.days(14))
async def _double_14(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@shared_task('fs3_echo', retention=perennial.Retention.days(7))
# SAFETY: the echo task takes any value: the tests send values that the codec accepts and values that it refuses
async def _echo(attempt: perennial.AsyncAttempt, value: Any) -> perennial.TaskResult[Any]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('a', retention=perennial.Retention.days(7))
async def _one_character(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value + 1)


DEFINITIONS = perennial.Definitions(tasks=(_double, _double_14, _echo, _one_character))
OTHER_QUEUE = perennial.Queue('fs3_nowhere', priority=3)


async def _open(db_url: str) -> perennial.TestRuntime:
    return await open_runtime(DEFINITIONS, db_url)


def _blocking_app(db_url: str, **kwargs: Any) -> perennial.Perennial:
    created = perennial.Perennial.create(DEFINITIONS, database=perennial.Database(url=db_url), **kwargs)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _state(runtime: perennial.TestRuntime, run: perennial.AnyTaskRunRef) -> perennial.TaskRunFacts:
    found = await runtime.app.state(run)
    assert isinstance(found, perennial.Found), found
    return found.value


async def _class_days(db_url: str) -> list[int | None]:
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute(
            'SELECT c.period_days FROM perennial.perennial_task_runs r '
            'JOIN perennial.perennial_retention_classes c USING (retention_class_id) ORDER BY r.sent_at'
        )
        return [row[0] for row in await cursor.fetchall()]


# --- a delay of zero -------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_with_a_delay_of_zero_is_sent_due_at_once_and_runs_without_a_clock_advance_in_the_async_and_the_blocking_form(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_double, 4, delay=timedelta(0))
        assert isinstance(sent, perennial.Sent), sent
        state = await _state(runtime, sent.run)

        def blocking() -> perennial.sets.SendOutcome[perennial.TaskRunRef[int, int, Never]]:
            with _blocking_app(db_url) as sync_app:
                return sync_app.send(_double, 5, delay=timedelta(0))

        blocking_sent = await asyncio.to_thread(blocking)
        assert isinstance(blocking_sent, perennial.Sent), blocking_sent
        await run_idle(runtime)
        first = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        second = await runtime.app.wait(blocking_sent.run, max_wait=timedelta(seconds=5))
    assert timedelta(0) <= state.due_at - state.sent_at <= timedelta(seconds=1), state
    assert (first, second) == (perennial.Completed(8), perennial.Completed(10))


# --- a delay while sends are refused -------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_with_a_delay_is_refused_as_sends_turned_off_when_the_client_refuses_sends_and_writes_nothing(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        created = perennial.AsyncPerennial.create(
            DEFINITIONS, database=perennial.Database(url=db_url), refuse_sends_and_starts=True
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            refused = await app.send(_double, 1, delay=timedelta(seconds=60))
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.DeployError), refused
    assert refused.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF
    assert written == 0


# --- a send to a queue that no definition registers -----------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('delay', [None, timedelta(seconds=60)], ids=['immediate', 'delayed'])
async def test_a_send_to_a_queue_that_no_definition_registers_is_refused_as_queue_not_registered_and_writes_nothing(
    db_url: str, delay: timedelta | None
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_double, 1, queue=OTHER_QUEUE, delay=delay)
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.DeployError), refused
    assert refused.reason.code is perennial.DeployCode.QUEUE_NOT_REGISTERED
    assert written == 0


# --- the blocking send on a thread that runs an event loop, and outside it ------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'arguments',
    [
        pytest.param({}, id='plain'),
        pytest.param({'delay': timedelta(seconds=5)}, id='delayed'),
        pytest.param({'priority': 7, 'retention': perennial.Retention.days(14)}, id='with-options'),
    ],
)
async def test_a_blocking_send_on_a_thread_that_runs_an_event_loop_raises_a_defect_that_names_the_loop_and_writes_nothing(
    db_url: str, arguments: dict[str, Any]  # SAFETY: the arguments of the send are keyword arguments of different types
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sync_app = _blocking_app(db_url)
        try:
            with pytest.raises(perennial.PerennialDefect, match='event loop'):
                _ = sync_app.send(_double, 1, **arguments)
            written = await table_count(db_url, 'perennial_task_runs')
        finally:
            await asyncio.to_thread(sync_app.__exit__, None, None, None)
    assert written == 0


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_blocking_send_with_a_delay_outside_a_loop_is_sent_due_after_its_delay_and_runs_after_the_clock_passes_it(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:

        def blocking() -> perennial.sets.SendOutcome[perennial.TaskRunRef[int, int, Never]]:
            with _blocking_app(db_url) as sync_app:
                return sync_app.send(_double, 6, delay=timedelta(seconds=5))

        sent = await asyncio.to_thread(blocking)
        assert isinstance(sent, perennial.Sent), sent
        state = await _state(runtime, sent.run)
        await run_idle(runtime)
        waiting = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=0))
        assert isinstance(await runtime.clock.advance(timedelta(seconds=6)), perennial.Ok)
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert timedelta(seconds=4) <= state.due_at - state.sent_at <= timedelta(seconds=6), state
    assert isinstance(waiting, perennial.StillOpen), waiting
    assert ended == perennial.Completed(12)


# --- the text of a refused input --------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('secret', 'cause'),
    [
        pytest.param({'send-marker-7f3a': float('nan')}, 'non-finite float', id='key-of-a-non-finite-value'),
        pytest.param({'k': ['send-marker-7f3a', {1: 'send-marker-7f3a'}]}, 'key must be str', id='int-key-under-a-text'),
        pytest.param(['send-marker-7f3a', object()], 'cannot cross the wire', id='object-after-a-text'),
    ],
)
async def test_the_detail_of_a_refused_input_names_the_cause_and_holds_no_value_of_the_input(
    db_url: str, secret: object, cause: str  # SAFETY: a pytest case value: a payload that the codec refuses, of any type
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_echo, secret)
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert cause in refused.reason.detail, refused.reason.detail
    assert 'send-marker-7f3a' not in refused.reason.detail, refused.reason.detail
    assert 'send-marker-7f3a' not in repr(refused), repr(refused)


# --- the retention class that a send names ------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_names_a_registered_period_is_stored_in_that_class_and_a_send_that_names_none_takes_the_class_of_its_task(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        by_task = await runtime.app.send(_double, 1)
        named = await runtime.app.send(_double, 2, retention=perennial.Retention.days(14))
        named_of_another_task = await runtime.app.send(_double_14, 3, retention=perennial.Retention.days(7))
        assert all(isinstance(s, perennial.Sent) for s in (by_task, named, named_of_another_task))
        days = await _class_days(db_url)
    assert days == [7, 14, 7], days


# --- a waiter of a run that expires ----------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_waiter_of_a_run_whose_deadline_passes_before_its_first_attempt_is_woken_with_deadline_passed(
    db_url: str,
) -> None:
    runtime = await _open(db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold the run'), perennial.Applied)
        sent = await runtime.app.send(_double, 5, start_by=perennial.FirstAttempt(timedelta(seconds=10)))
        assert isinstance(sent, perennial.Sent), sent
        waiter = asyncio.create_task(runtime.app.wait(sent.run, max_wait=timedelta(seconds=60)))
        await asyncio.sleep(0.5)
        assert not waiter.done()
        assert isinstance(await runtime.clock.advance(timedelta(seconds=20)), perennial.Ok)
        await run_idle(runtime)
        ended = await asyncio.wait_for(waiter, timeout=15)
    assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.DeadlinePassed), ended


# --- a task with a name of one character ----------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_with_a_one_character_name_is_registered_runs_and_names_itself_in_its_state(db_url: str) -> None:
    runtime = await _open(db_url)
    async with runtime:
        sent = await runtime.app.send(_one_character, 41)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
        state = await _state(runtime, sent.run)
    assert ended == perennial.Completed(42)
    assert state.task_name == 'a'


# --- a list that holds itself ---------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_list_that_holds_itself_is_refused_as_an_input_without_a_recursion_error_and_nothing_is_written(
    db_url: str,
) -> None:
    looped: list[Any] = []
    looped.append(looped)
    runtime = await _open(db_url)
    async with runtime:
        refused = await runtime.app.send(_echo, looped)
        written = await table_count(db_url, 'perennial_task_runs')
    assert isinstance(refused, perennial.NotSent) and isinstance(refused.reason, perennial.InvalidCall), refused
    assert refused.reason.code is perennial.InvalidCallCode.INPUT_REFUSED
    assert 'nesting depth exceeds' in refused.reason.detail, refused.reason.detail
    assert written == 0
