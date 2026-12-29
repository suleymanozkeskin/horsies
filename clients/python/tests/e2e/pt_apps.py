# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""Worker app (`PERENNIAL_APP_LOCATOR` entry point) of the live tests of the client calls inside a worker child: a start
hook and a task body call the client of their own app, and write what they got into the file `PERENNIAL_CALLS_FILE`."""

from __future__ import annotations

import pathlib
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

import perennial
from tests.flow_support import Num
from tests import environment

_APP: dict[str, perennial.AsyncPerennial] = {}


def _append(line: str) -> None:
    with pathlib.Path(environment.required_variable('PERENNIAL_CALLS_FILE')).open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


async def _record(label: str, call: Callable[[], Awaitable[Any]]) -> None:
    try:
        outcome = await call()
    except BaseException as error:  # the defect of a refused call is an exception
        _append(f'{label}|raised|{type(error).__name__}|{error}')
    else:
        _append(f'{label}|returned|{type(outcome).__name__}|{outcome!r}')


@perennial.task(
    'pt_echo',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def echo(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'pt_calls_the_client',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=20),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def calls_the_client(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    app = _APP['app']
    unknown = perennial.TaskRunRef.of_id(perennial.TaskRunId._from_uuid(uuid.uuid4()))
    await _record('body_send', lambda: app.send(echo, Num(n=1)))
    await _record('body_wait', lambda: app.wait(unknown, max_wait=timedelta(seconds=1)))
    await _record('body_wait_zero_limit', lambda: app.wait(unknown, max_wait=timedelta(0)))
    return perennial.Ok(value.n)


DEFINITIONS = perennial.Definitions(tasks=(echo, calls_the_client))


async def _hook() -> None:
    app = _APP['app']
    await _record('hook_send', lambda: app.send(echo, Num(n=1)))


def _build() -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'pt-calls',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        child_process_start=perennial.ChildProcessStart(_hook, max_duration=timedelta(seconds=10)),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    _APP['app'] = created.value
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'calling_app':
            return _build()
        case _:
            raise AttributeError(name)
