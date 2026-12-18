# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A stored input that the task cannot read: the body does not run, the run fails, and the text of the failure holds no
part of the stored value."""

from __future__ import annotations

import datetime
import enum
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal

import psycopg
import pydantic
import pytest

import horsies
from tests.flow_support import open_runtime, run_idle
from tests.ss_support import uuid_of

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


def _task(name: str) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(1),
    )


@_task('pt_stored_count')
async def _count(attempt: horsies.AsyncAttempt, value: _Count) -> horsies.TaskResult[str]:
    _ = attempt
    _BODY_RUNS.append('count')
    return horsies.Ok('ran')


@_task('pt_stored_mode')
async def _mode(attempt: horsies.AsyncAttempt, value: _Mode) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('mode')
    return horsies.Ok('ran')


@_task('pt_stored_paint')
async def _paint(attempt: horsies.AsyncAttempt, value: _Paint) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('paint')
    return horsies.Ok('ran')


@_task('pt_stored_day')
async def _day(attempt: horsies.AsyncAttempt, value: _Day) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('day')
    return horsies.Ok('ran')


@_task('pt_stored_maybe')
async def _maybe(attempt: horsies.AsyncAttempt, value: _Maybe) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('maybe')
    return horsies.Ok('ran')


@_task('pt_stored_id')
async def _id(attempt: horsies.AsyncAttempt, value: _Id) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('id')
    return horsies.Ok('ran')


@_task('pt_stored_model')
async def _model(attempt: horsies.AsyncAttempt, value: _Model) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    _BODY_RUNS.append('model')
    return horsies.Ok('ran')


async def _run_with_stored_input(db_url: str, task: Any, sent_value: Any, stored_json: str) -> Any:
    runtime = await open_runtime(horsies.Definitions(tasks=(task,)), db_url)
    async with runtime:
        assert isinstance(await runtime.app.queues.pause('default', reason='hold'), horsies.Applied)
        sent = await runtime.app.send(task, sent_value)
        assert isinstance(sent, horsies.Sent), sent
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as conn:
            await conn.execute(
                'UPDATE horsies.horsies_task_runs SET input = %s WHERE id = %s',
                (b'\x00' + stored_json.encode(), uuid_of(sent.run)),
            )
        assert isinstance(await runtime.app.queues.resume('default', reason='go'), horsies.Applied)
        await run_idle(runtime)
        return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))


def _leak(reason: str) -> Any:
    return pytest.mark.xfail(strict=True, reason=f'the failure of a stored input that does not read holds no part of it: {reason}')


_CASES = [
    pytest.param(_count, _Count(1), f'{{"n":"{_MARKER}"}}', id='wrong_scalar'),
    pytest.param(_id, _Id(uuid.uuid4()), f'{{"id":"{_MARKER}"}}', id='uuid'),
    pytest.param(
        _mode, _Mode('a'), f'{{"mode":"{_MARKER}"}}', id='literal', marks=_leak("the detail has the value 'secretMARKER' of the Literal"),
    ),
    pytest.param(
        _paint, _Paint(_Color.RED), f'{{"color":"{_MARKER}"}}', id='enum', marks=_leak("the detail has invalid Color value 'secretMARKER'"),
    ),
    pytest.param(
        _day, _Day(datetime.date(2026, 1, 1)), f'{{"day":"{_MARKER}"}}', id='date', marks=_leak("the detail has Invalid isoformat string: 'secretMARKER'"),
    ),
    pytest.param(
        _maybe, _Maybe(1), f'{{"value":"{_MARKER}"}}', id='union', marks=_leak("the detail has no union branch matched 'secretMARKER'"),
    ),
    pytest.param(
        _model, _Model(n=1), f'{{"n":"{_MARKER}"}}', id='pydantic_model', marks=_leak("the detail has the pydantic error with input_value='secretMARKER'"),
    ),
]


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(('task', 'sent_value', 'stored_json'), _CASES)
async def test_a_stored_input_that_does_not_read_fails_the_run_and_the_failure_holds_no_part_of_the_input(
    db_url: str, task: Any, sent_value: Any, stored_json: str
) -> None:
    ended = await _run_with_stored_input(db_url, task, sent_value, stored_json)
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert 'CodecError' in ended.reason.detail
    assert _MARKER not in ended.reason.detail, ended.reason.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_input_that_does_not_read_stops_the_run_before_the_body_and_ends_it_with_an_error(db_url: str) -> None:
    _BODY_RUNS.clear()
    ended = await _run_with_stored_input(db_url, _count, _Count(1), f'{{"n":"{_MARKER}"}}')
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail == 'CodecError: expected int, got str'
    assert _BODY_RUNS == []
    # The same task reads an input that is valid.
    ok = await _run_with_stored_input(db_url, _count, _Count(1), '{"n":4}')
    assert ok == horsies.Completed('ran') and _BODY_RUNS == ['count']
