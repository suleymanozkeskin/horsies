"""A run finds each asyncio task that its body left, also one that no task factory made, in a child of a live worker."""

from __future__ import annotations

from pathlib import Path

import pytest

import perennial

from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import end, sent
from tests.extension import left_task_app as app_module
from tests.extension.left_task_app import LeftTask, MadeBy

APPS = ['tests.extension.left_task_app:app', 'tests.extension.left_task_uvloop_app:app']
WAIT_SECONDS = 60


@pytest.mark.asyncio
@pytest.mark.parametrize('app_of_the_worker', APPS, ids=['asyncio', 'uvloop'])
async def test_a_run_ends_after_the_asyncio_task_that_its_body_left(
    db_url: str, tmp_path: Path, app_of_the_worker: str
) -> None:
    async with running_worker(app_of_the_worker, db_url):
        async with producer(app_module.DEFINITIONS, db_url) as app:
            await wait_for_live_worker(app)
            # Two rounds: a run finds its task also after the bridge learned one that no factory made.
            for number, made_by in enumerate([*MadeBy, *MadeBy]):
                end_of_the_task = tmp_path / f'{number}_{made_by.value}'
                run = await sent(app, app_module.leaves_a_task, LeftTask(made_by, str(end_of_the_task)))
                ended = await end(app, run, seconds=WAIT_SECONDS)
                assert isinstance(ended, perennial.Completed), (made_by, ended)
                assert end_of_the_task.exists(), f'the run ended before the task made by {made_by.value}'
