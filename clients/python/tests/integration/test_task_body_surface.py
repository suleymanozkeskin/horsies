# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a task body can call (no result waits), and what a stored input that cannot be read does to a task run."""

from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import psycopg
import pydantic
import pytest

import perennial

import perennial.sets

WAIT_NAMES: tuple[str, ...] = ('wait', 'wait_change', 'wait_output', 'wait_published', 'wait_reply')


@dataclass(frozen=True)
class Point:
    x: int
    y: int


class Person(pydantic.BaseModel):
    first: str
    age: int


@dataclass(frozen=True)
class BodyFacts:
    wait_members: list[str]
    wait_members_on_a_thread: list[str]
    sent_run_text: str
    read_state_of_sent_run: bool


@perennial.task(
    'surface_child',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _child(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.task(
    'surface_async_parent',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _async_parent(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[BodyFacts]:
    members = [name for name in WAIT_NAMES if hasattr(attempt.app, name)]  # kein-slop: ignore[no-dynamic-getattr] -- the test pins by name which wait members the body's app lacks
    on_thread: list[str] = []

    def _probe() -> None:
        on_thread.extend(name for name in WAIT_NAMES if hasattr(attempt.app, name))  # kein-slop: ignore[no-dynamic-getattr] -- the test pins by name which wait members the body's app lacks

    thread = threading.Thread(target=_probe)
    thread.start()
    await asyncio.to_thread(thread.join)
    sent = await attempt.app.send(_child, value)
    assert isinstance(sent, perennial.SentOnCommit | perennial.Sent), sent
    state = await attempt.app.state(sent.run)
    return perennial.Ok(
        BodyFacts(
            wait_members=members,
            wait_members_on_a_thread=on_thread,
            sent_run_text=sent.run.id.to_text(),
            read_state_of_sent_run=isinstance(state, perennial.Found),
        )
    )


@perennial.task(
    'surface_thread_parent',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    retention=perennial.Retention.days(7),
)
def _thread_parent(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[BodyFacts]:
    members = [name for name in WAIT_NAMES if hasattr(attempt.app, name)]  # kein-slop: ignore[no-dynamic-getattr] -- the test pins by name which wait members the body's app lacks
    on_thread: list[str] = []

    def _probe() -> None:
        on_thread.extend(name for name in WAIT_NAMES if hasattr(attempt.app, name))  # kein-slop: ignore[no-dynamic-getattr] -- the test pins by name which wait members the body's app lacks

    thread = threading.Thread(target=_probe)
    thread.start()
    thread.join()
    sent = attempt.app.send(_child, value)
    assert isinstance(sent, perennial.SentOnCommit | perennial.Sent), sent
    state = attempt.app.state(sent.run)
    return perennial.Ok(
        BodyFacts(
            wait_members=members,
            wait_members_on_a_thread=on_thread,
            sent_run_text=sent.run.id.to_text(),
            read_state_of_sent_run=isinstance(state, perennial.Found),
        )
    )


@perennial.task(
    'surface_point',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _point_task(attempt: perennial.AsyncAttempt, value: Point) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.x + value.y)


@perennial.task(
    'surface_person',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _person_task(attempt: perennial.AsyncAttempt, value: Person) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value.first)


DEFS = perennial.Definitions(tasks=(_child, _async_parent, _thread_parent, _point_task, _person_task))


async def _open(db_url: str) -> perennial.TestRuntime:
    res = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(res, perennial.Ok), f'TestRuntime.create failed: {res}'
    return res.value


async def _idle(rt: perennial.TestRuntime) -> None:
    res = await rt.run_until_idle(max_items=500)
    assert isinstance(res, perennial.Ok), f'run_until_idle failed: {res}'


async def _run_body_with_sends(
    task: perennial.Task[int, BodyFacts, Never], db_url: str
) -> tuple[BodyFacts, perennial.sets.TaskWaitOutcome[int, Never]]:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(task, 21)
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        out = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, perennial.Completed), out
        facts: BodyFacts = out.value
        parsed = perennial.TaskRunId.parse(facts.sent_run_text)
        assert isinstance(parsed, perennial.Ok), parsed
        child_out = await rt.app.wait(_child.ref(parsed.value), max_wait=timedelta(seconds=5))
        return facts, child_out


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_def_task_has_no_result_wait_but_can_send_and_read_state(db_url: str) -> None:
    facts, child_out = await _run_body_with_sends(_thread_parent, db_url)
    assert facts.wait_members == [] and facts.wait_members_on_a_thread == []
    assert facts.read_state_of_sent_run is True
    assert child_out == perennial.Completed(42)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_async_task_has_no_result_wait_and_its_sent_task_runs_for_the_caller(db_url: str) -> None:
    facts, child_out = await _run_body_with_sends(_async_parent, db_url)
    assert facts.wait_members == [] and facts.wait_members_on_a_thread == []
    assert facts.read_state_of_sent_run is True
    assert child_out == perennial.Completed(42)


async def _overwrite_stored_input(db_url: str, stored_text: str) -> None:
    async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
        await conn.execute(
            "UPDATE perennial.perennial_task_runs SET input = '\\x00'::bytea || convert_to(%s, %s)",
            (stored_text, 'UTF8'),
        )


async def _fail_with_stored_input[In, T, E](
    task: perennial.Task[In, T, E], valid_value: In, stored_text: str, db_url: str
) -> perennial.sets.TaskWaitOutcome[T, E]:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(task, valid_value)
        assert isinstance(sent, perennial.Sent), sent
        await _overwrite_stored_input(db_url, stored_text)
        await _idle(rt)
        return await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_of_the_wrong_json_type_fails_the_task_as_stored_input_unreadable(db_url: str) -> None:
    out = await _fail_with_stored_input(_point_task, Point(x=1, y=2), '"not an object"', db_url)
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), out
    assert out.reason.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_fails_a_model_check_fails_the_task_as_stored_input_unreadable(db_url: str) -> None:
    out = await _fail_with_stored_input(_person_task, Person(first='Ada', age=36), '{"first": "Ada", "age": "old"}', db_url)
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), out
    assert out.reason.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_app_reads_the_task_name_state_and_times_of_a_completed_task(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_point_task, Point(x=3, y=4))
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)

        def _read_with_the_blocking_app() -> tuple[perennial.TaskRunFacts, perennial.AttemptEnded]:
            created = perennial.Perennial.create(DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as blocking_app:
                state = blocking_app.state(sent.run)
                attempts = blocking_app.attempts(sent.run)
                assert isinstance(state, perennial.Found) and isinstance(attempts, perennial.Found)
                first = attempts.value[0]
                assert isinstance(first, perennial.AttemptEnded)
                return state.value, first

        state, attempt = await asyncio.to_thread(_read_with_the_blocking_app)
    assert state.task_name == 'surface_point'
    assert isinstance(state.state, perennial.RunEnded) and state.state.end is perennial.RunEndKind.COMPLETED
    assert isinstance(state.queue, perennial.OnQueue) and state.queue.name == 'default'
    assert isinstance(attempt.end, perennial.AttemptCompleted)
    assert attempt.began_at is not None and attempt.claimed_at <= attempt.began_at <= attempt.end.ended_at
