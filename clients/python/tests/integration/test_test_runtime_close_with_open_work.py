"""`TestRuntime.close` while a step of the runtime runs a body."""

from __future__ import annotations

import asyncio

import pytest

import perennial
from tests.flow_support import open_runtime
from tests.task_support import WEEK, shared_task

CLOSE_BOUND_SECONDS = 20.0


@shared_task('close_calls_the_app', retention=WEEK)
async def _calls_the_app(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


DEFINITIONS = perennial.Definitions(tasks=(_calls_the_app,))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_close_ends_while_a_step_runs_a_body_that_then_calls_the_app_of_the_runtime(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    body_runs, body_may_call = asyncio.Event(), asyncio.Event()
    answers: list[object] = []

    async def stand_in(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
        _ = attempt
        body_runs.set()
        await body_may_call.wait()
        answers.append(await runtime.app.ops.database_time())
        return perennial.Ok(value)

    runtime.with_body(_calls_the_app, stand_in)
    sent = await runtime.app.send(_calls_the_app, 1)
    assert isinstance(sent, perennial.Sent), sent
    steps = asyncio.create_task(runtime.run_until_idle(max_items=50))
    await asyncio.wait_for(body_runs.wait(), timeout=20)
    closing = asyncio.create_task(runtime.close())
    await asyncio.sleep(0.3)  # close waits for the steps now
    body_may_call.set()
    done, _ = await asyncio.wait({closing}, timeout=CLOSE_BOUND_SECONDS)
    ended = closing in done
    for task in (steps, closing):
        task.cancel()
    _ = await asyncio.gather(steps, closing, return_exceptions=True)
    assert ended, f'close did not end within {CLOSE_BOUND_SECONDS:.0f} s: the body waits for the app, close waits for the body'
    assert isinstance(answers[0], perennial.Found), answers
