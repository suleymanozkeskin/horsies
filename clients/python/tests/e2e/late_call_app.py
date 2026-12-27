"""The worker app of `test_late_call_live.py`: a body that sends through `attempt.app` when the test tells it to."""

from __future__ import annotations

import asyncio
import pathlib
from dataclasses import dataclass
from datetime import timedelta

import perennial
from tests import environment


@dataclass(frozen=True)
class Folder:
    """The folder in which the test and the body leave files for each other."""

    path: str


@perennial.task(
    'late_call_target',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    retention=perennial.Retention.days(1),
)
async def target(attempt: perennial.AsyncAttempt, label: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(label)


@perennial.task(
    'late_call_sender',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=60),
    retention=perennial.Retention.days(1),
)
async def sender(attempt: perennial.AsyncAttempt, folder: Folder) -> perennial.TaskResult[str]:
    """Writes `started`, waits for the file `send_now`, sends, and writes what the send answered to `answered`."""
    files = pathlib.Path(folder.path)
    (files / 'started').write_text('started', encoding='utf-8')
    while not (files / 'send_now').exists():
        await asyncio.sleep(0.02)
    match await attempt.app.send(target, 'late', delay=timedelta(hours=1)):
        case perennial.NotSent(reason=perennial.AttemptLostClaim() as lost):
            answered = f'{lost.code} {lost.retry}'
        case other:
            answered = repr(other)
    (files / 'answered.part').write_text(answered, encoding='utf-8')
    (files / 'answered.part').rename(files / 'answered')
    return perennial.Ok('sent')


DEFINITIONS = perennial.Definitions(tasks=(target, sender))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name != 'app':
        raise AttributeError(name)
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'late-call',
            shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
