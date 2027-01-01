"""A child process lives longer than some of its threads. A thread that ran a blocking body ends after some seconds with no
work, and Python drops what it holds for that thread."""

from __future__ import annotations

from datetime import timedelta
from typing import Final, Never

import pytest

import perennial

from tests.e2e import ended_thread_apps
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import sent

APP: Final = 'tests.e2e.ended_thread_apps:app'
WAIT: Final = timedelta(seconds=60)


async def _process_of(app: perennial.AsyncPerennial, task: perennial.Task[None, int, Never]) -> int:
    ended = await app.wait(await sent(app, task, None), max_wait=WAIT)
    assert isinstance(ended, perennial.Completed), ended
    return ended.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_child_goes_on_after_the_thread_of_a_blocking_body_ended(db_url: str) -> None:
    """In a child that starts as a new process, musl clears the value by which Python finds the state of the thread before
    it runs the destructors of Rust. A state that one of them gives back ends the child."""
    async with running_worker(APP, db_url), producer(ended_thread_apps.DEFINITIONS, db_url) as app:
        await wait_for_live_worker(app)
        child = await _process_of(app, ended_thread_apps.leave_a_value_on_the_thread)
        assert await _process_of(app, ended_thread_apps.see_the_value_dropped) == child
