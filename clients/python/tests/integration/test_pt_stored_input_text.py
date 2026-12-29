# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A stored input that the task cannot read: the body does not run, the run fails, and the text of the failure holds no
part of the stored value."""

from __future__ import annotations

import datetime
import enum
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal

import psycopg
import pydantic
import pytest

import perennial

import perennial.sets
from tests.flow_support import open_runtime, run_idle
from tests.outcome_support import system_failure_text
from tests.ss_support import uuid_of
from tests.task_support import TaskCall, shared_task, task_call

_MARKER = 'secretMARKER'
_BODY_RUNS: list[str] = []


class _Color(enum.Enum):
    RED = 'red'


@dataclass(frozen=True)
class _Count:
    n: int


@dataclass(frozen=True)
class _Mode:
    mode: Literal['a', 'b']


@dataclass(frozen=True)
class _Paint:
    color: _Color


@dataclass(frozen=True)
class _Day:
    day: datetime.date


@dataclass(frozen=True)
class _Maybe:
    value: int | None


@dataclass(frozen=True)
class _Id:
    id: uuid.UUID


class _Model(pydantic.BaseModel):
    n: int


@shared_task('pt_stored_count', retention=perennial.Retention.days(1))
async def _count(attempt: perennial.AsyncAttempt, value: _Count) -> perennial.TaskResult[str]:
    _ = attempt
    _BODY_RUNS.append('count')
    return perennial.Ok('ran')


@shared_task('pt_stored_mode', retention=perennial.Retention.days(1))
async def _mode(attempt: perennial.AsyncAttempt, value: _Mode) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('mode')
    return perennial.Ok('ran')


@shared_task('pt_stored_paint', retention=perennial.Retention.days(1))
async def _paint(attempt: perennial.AsyncAttempt, value: _Paint) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('paint')
    return perennial.Ok('ran')


@shared_task('pt_stored_day', retention=perennial.Retention.days(1))
async def _day(attempt: perennial.AsyncAttempt, value: _Day) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('day')
    return perennial.Ok('ran')


@shared_task('pt_stored_maybe', retention=perennial.Retention.days(1))
async def _maybe(attempt: perennial.AsyncAttempt, value: _Maybe) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('maybe')
    return perennial.Ok('ran')


@shared_task('pt_stored_id', retention=perennial.Retention.days(1))
async def _id(attempt: perennial.AsyncAttempt, value: _Id) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('id')
    return perennial.Ok('ran')


@shared_task('pt_stored_model', retention=perennial.Retention.days(1))
async def _model(attempt: perennial.AsyncAttempt, value: _Model) -> perennial.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('model')
    return perennial.Ok('ran')


async def _run_with_stored_input(db_url: str, call: TaskCall, stored_json: str) -> perennial.sets.TaskWaitOutcome[object, object]:
    runtime = await open_runtime(perennial.Definitions(tasks=(call.task,)), db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), perennial.Applied)
        sent = await call.send(runtime.app)
        assert isinstance(sent, perennial.Sent), sent
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            await conn.execute(
                'UPDATE perennial.perennial_task_runs SET input = %s WHERE id = %s',
                (b'\x00' + stored_json.encode(), uuid_of(sent.run)),
            )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), perennial.Applied)
        await run_idle(runtime)
        return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))


_CASES = [
    pytest.param(task_call(_count, _Count(1)), f'{{"n":"{_MARKER}"}}', id='wrong_scalar'),
    pytest.param(task_call(_id, _Id(uuid.uuid4())), f'{{"id":"{_MARKER}"}}', id='uuid'),
    pytest.param(task_call(_mode, _Mode('a')), f'{{"mode":"{_MARKER}"}}', id='literal'),
    pytest.param(task_call(_paint, _Paint(_Color.RED)), f'{{"color":"{_MARKER}"}}', id='enum'),
    pytest.param(task_call(_day, _Day(datetime.date(2026, 1, 1))), f'{{"day":"{_MARKER}"}}', id='date'),
    pytest.param(task_call(_maybe, _Maybe(1)), f'{{"value":"{_MARKER}"}}', id='union'),
    pytest.param(task_call(_model, _Model(n=1)), f'{{"n":"{_MARKER}"}}', id='pydantic_model'),
]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(('call', 'stored_json'), _CASES)
async def test_a_stored_input_that_does_not_read_fails_the_run_and_the_failure_holds_no_part_of_the_input(
    db_url: str, call: TaskCall, stored_json: str
) -> None:
    ended = await _run_with_stored_input(db_url, call, stored_json)
    failure = system_failure_text(ended)
    assert failure.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE
    assert failure.detail.startswith('the stored input does not read as the input type: ')
    assert _MARKER not in failure.detail, failure.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_does_not_read_stops_the_run_before_the_body_and_ends_it_with_an_error(db_url: str) -> None:
    _BODY_RUNS.clear()
    ended = await _run_with_stored_input(db_url, task_call(_count, _Count(1)), f'{{"n":"{_MARKER}"}}')
    failure = system_failure_text(ended)
    assert failure.code is perennial.BuiltInCode.STORED_INPUT_UNREADABLE
    assert failure.detail == 'the stored input does not read as the input type: n: expected int, got str'
    assert _BODY_RUNS == []
    # The same task reads an input that is valid.
    ok = await _run_with_stored_input(db_url, task_call(_count, _Count(1)), '{"n":4}')
    assert ok == perennial.Completed('ran') and _BODY_RUNS == ['count']
