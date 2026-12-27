"""A send that names a queue and no priority has the priority of that queue, from a durable body as from the app. The
priority is a part of the request that a key stands for."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

USUAL = horsies.Queue('named_queue_usual', priority=10)
BULK = horsies.Queue('named_queue_bulk', priority=90)
KEY = horsies.Once('named_queue_key', keep=timedelta(hours=1))


@shared_task('named_queue_work', retention=WEEK, queue=USUAL)
async def work(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(number)


@shared_task('named_queue_bulk_work', retention=WEEK, queue=BULK)
async def bulk_work(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    """The definition that names the queue `BULK`, so the deploy knows it."""
    _ = attempt
    return horsies.Ok(number)


@horsies.durable_function(
    'named_queue_sender', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(hours=1), retention=WEEK
)
async def sender(ctx: horsies.AsyncWorkflowContext, number: int) -> horsies.WorkflowResult[list[str]]:
    """Sends `work` to `BULK`, with no key and with `KEY`: the id of the run that the plain send made and the id of the run
    that an equal keyed send made before, or the outcome of a send that answers something else."""
    plain = await ctx.send(work, number, queue=BULK)
    keyed = await ctx.send_keyed(work, number, key=KEY, queue=BULK)
    of_plain = plain.run.id.to_text() if isinstance(plain, horsies.Sent) else repr(plain)
    of_keyed = keyed.run.id.to_text() if isinstance(keyed, horsies.AlreadySent) else repr(keyed)
    return horsies.Ok([of_plain, of_keyed])


DEFINITIONS = horsies.Definitions(tasks=(work, bulk_work), workflows=(sender,))


async def test_a_body_that_sends_to_a_named_queue_makes_the_request_that_the_app_makes(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        of_the_app = await runtime.app.send_keyed(work, 1, key=KEY, queue=BULK)
        assert isinstance(of_the_app, horsies.Sent), of_the_app
        started = await runtime.app.start(sender, 1)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, horsies.Completed), ended
        plain, keyed = ended.value
        assert keyed == of_the_app.run.id.to_text()
        run_of_the_body = horsies.TaskRunId.parse(plain)
        assert isinstance(run_of_the_body, horsies.Ok), plain
        states = [await runtime.app.state(run) for run in (of_the_app.run, work.ref(run_of_the_body.value))]
    assert all(isinstance(state, horsies.Found) for state in states), states
    assert [state.value.priority for state in states if isinstance(state, horsies.Found)] == [90, 90]
