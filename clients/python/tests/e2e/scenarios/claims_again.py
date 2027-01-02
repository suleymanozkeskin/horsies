"""A worker that loses its claim of a task in an outage, and gets the time to claim the same task again."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios.claim_writes import AttemptClaim, ClaimState, attempt_claim, find_attempt_claim
from tests.e2e.scenarios.harness import POLL
from tests.e2e.scenarios.helpers_a import STEP_BOUND, state_at_next_beat, task_status_within, worker_facts
from tests.e2e.scenarios.worker_outage import WorkerOutage

CLAIM_POLL_INTERVAL: Final = timedelta(seconds=5)
"""The longest time between two claims of a worker (`CLAIM_POLL_INTERVAL` of core/worker/src/worker/config.rs)."""


async def lose_claim_in_outage(
    app: perennial.AsyncPerennial, url: str, outage: WorkerOutage, worker: perennial.WorkerId, run: perennial.AnyTaskRunRef
) -> AttemptClaim:
    """Cut `worker`, which claimed `run` ahead of its busy seats, from the database until its claim lease ended and another
    worker gave the task back. Then let it reach the database again. Gives the lost claim.

    The worker may claim the task again at once, or only when a seat is free. So this waits until the worker claimed it
    again or two claim polls passed, whichever comes first, and it does not tell which one it was.

    The scenario needs a peer that recovers claims and has no seat for `run`."""
    lost = attempt_claim(url, run)
    assert lost.state is ClaimState.CLAIMED, lost
    outage.begin()
    status = await task_status_within(app, run, perennial.TaskRunStateCode.WAITING, bound=STEP_BOUND)
    assert status == perennial.TaskRunOpen(code=perennial.TaskRunStateCode.WAITING), f'the claim did not end: {status}'
    last_beat = (await worker_facts(app, worker)).last_beat_at
    outage.end()
    assert await state_at_next_beat(app, worker, last_beat) is perennial.WorkerStateCode.LIVE
    polls_end = time.monotonic() + 2 * CLAIM_POLL_INTERVAL.total_seconds()
    while find_attempt_claim(url, run) is None and time.monotonic() < polls_end:
        await asyncio.sleep(POLL.total_seconds())
    return lost
