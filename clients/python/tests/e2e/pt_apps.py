# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Worker app (`HORSIES_APP_LOCATOR` entry point) of the live tests of the client calls inside a worker child: a start
hook and a task body call the client of their own app, and write what they got into the file `HORSIES_CALLS_FILE`."""

from __future__ import annotations

import pathlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

import horsies
from tests.flow_support import Num
from tests import environment

_APP: dict[str, horsies.AsyncHorsies] = {}


def _append(line: str) -> None:
    with pathlib.Path(environment.required_variable('HORSIES_CALLS_FILE')).open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


async def _record(label: str, call: Callable[[], Awaitable[Any]]) -> None:
    try:
        outcome = await call()
    except BaseException as error:  # the defect of a refused call is an exception
        _append(f'{label}|raised|{type(error).__name__}|{error}')
    else:
        _append(f'{label}|returned|{type(outcome).__name__}|{outcome!r}')


@horsies.task(
    'pt_echo',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def echo(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@horsies.task(
    'pt_calls_the_client',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def calls_the_client(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    app = _APP['app']
    unknown = horsies.TaskRunRef.of_id(horsies.TaskRunId._from_uuid(uuid.uuid4()))
    await _record('body_send', lambda: app.send(echo, Num(n=1)))
    await _record('body_wait', lambda: app.wait(unknown, max_wait=timedelta(seconds=1)))
    await _record('body_wait_zero_limit', lambda: app.wait(unknown, max_wait=timedelta(0)))
    return horsies.Ok(value.n)


DEFINITIONS = horsies.Definitions(tasks=(echo, calls_the_client))


async def _hook() -> None:
    app = _APP['app']
    await _record('hook_send', lambda: app.send(echo, Num(n=1)))


def _build() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'pt-calls',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        child_process_start=horsies.ChildProcessStart(_hook, max_duration=timedelta(seconds=10)),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    _APP['app'] = created.value
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'calling_app':
            return _build()
        case _:
            raise AttributeError(name)
