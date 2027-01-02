"""A send that names a queue and no priority has the priority of that queue, from a durable body as from the app. The
priority is a part of the request that a key stands for."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

USUAL = perennial.Queue('named_queue_usual', priority=10)
BULK = perennial.Queue('named_queue_bulk', priority=90)
KEY = perennial.Once('named_queue_key', keep=timedelta(hours=1))


@shared_task('named_queue_work', retention=WEEK, queue=USUAL)
async def work(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(number)


@shared_task('named_queue_bulk_work', retention=WEEK, queue=BULK)
async def bulk_work(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    """The definition that names the queue `BULK`, so the deploy knows it."""
    _ = attempt
    return perennial.Ok(number)


@perennial.durable_function(
    'named_queue_sender', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
)
async def sender(ctx: perennial.AsyncWorkflowContext, number: int) -> perennial.WorkflowResult[list[str]]:
    """Sends `work` to `BULK`, with no key and with the `KEY` that the app has used: the ids of the new run and of the
    run of the app, or the two outcomes when one is another."""
    plain = await ctx.send(work, number, queue=BULK)
    keyed = await ctx.send_keyed(work, number, key=KEY, queue=BULK)
    match plain, keyed:
        case perennial.Sent(run=new_run), perennial.AlreadySent(run=run_of_the_key):
            return perennial.Ok([new_run.id.to_text(), run_of_the_key.id.to_text()])
        case _:
            return perennial.Ok([repr(plain), repr(keyed)])


DEFINITIONS = perennial.Definitions(tasks=(work, bulk_work), workflows=(sender,))


async def test_a_body_that_sends_to_a_named_queue_makes_the_request_that_the_app_makes(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        of_the_app = await runtime.app.send_keyed(work, 1, key=KEY, queue=BULK)
        assert isinstance(of_the_app, perennial.Sent), of_the_app
        started = await runtime.app.start(sender, 1)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        plain, keyed = ended.value
        assert keyed == of_the_app.run.id.to_text()
        run_of_the_body = perennial.TaskRunId.parse(plain)
        assert isinstance(run_of_the_body, perennial.Ok), plain
        states = [await runtime.app.state(run) for run in (of_the_app.run, work.ref(run_of_the_body.value))]
    assert all(isinstance(state, perennial.Found) for state in states), states
    assert [state.value.priority for state in states if isinstance(state, perennial.Found)] == [90, 90]
