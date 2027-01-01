"""The task of `test_left_tasks_of_a_run.py`: its body returns while an asyncio task of its own still works."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from pathlib import Path
from typing import Final, assert_never

import perennial

from tests import environment

GOES_ON_FOR: Final[float] = 1.5
"""Seconds that the asyncio task works after the body returned. A run that does not wait for it ends long before."""
GRACE: Final[timedelta] = timedelta(seconds=20)
"""The cancel grace: the time that the left task has to end."""


class MadeBy(StrEnum):
    """What makes the asyncio task of the body."""

    THE_LOOP = 'THE_LOOP'
    HAND = 'HAND'
    HAND_WITH_AN_EAGER_START = 'HAND_WITH_AN_EAGER_START'


@dataclass(frozen=True, slots=True)
class LeftTask:
    """The asyncio task that a body leaves. It makes the file `path` when it ends."""

    made_by: MadeBy
    path: str


_LEFT: Final[set[asyncio.Task[None]]] = set()
"""asyncio keeps no strong reference to a task: the left tasks stay here until they end."""


async def _work_and_make_the_file(path: Path) -> None:
    await asyncio.sleep(GOES_ON_FOR)
    path.touch()


def _start(left: LeftTask) -> asyncio.Task[None]:
    work = _work_and_make_the_file(Path(left.path))
    loop = asyncio.get_running_loop()
    match left.made_by:
        case MadeBy.THE_LOOP:
            return loop.create_task(work)
        case MadeBy.HAND:
            return asyncio.Task(work, loop=loop)
        case MadeBy.HAND_WITH_AN_EAGER_START:
            return asyncio.Task(work, loop=loop, eager_start=True)
        case _:
            assert_never(left.made_by)


@perennial.task(
    'lt_leaves_a_task', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=60), cancel_grace=GRACE
)
async def leaves_a_task(attempt: perennial.AsyncAttempt, left: LeftTask) -> perennial.TaskResult[None]:
    task = _start(left)
    _LEFT.add(task)
    task.add_done_callback(_LEFT.discard)
    return perennial.Ok(None)


DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(tasks=(leaves_a_task,))


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=perennial.Worker(
            'left-tasks',
            shared_async=perennial.SharedAsyncProcesses(
                count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)
            ),
        ),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == 'app':
        return _app()
    raise AttributeError(name)
