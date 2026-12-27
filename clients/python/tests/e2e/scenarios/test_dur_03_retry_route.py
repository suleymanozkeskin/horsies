"""Scenario DUR-03, the route of a retry: the second attempt of a step waits on the queue of the first one, with the priority of
its call, and runs on a seat of the same kind, after a declared error and after the loss of its worker."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import describe_run
from tests.e2e.scenarios.helpers_g import database_time, pids_of
from tests.e2e.scenarios.helpers_i import RECOVERED_WORK_BOUND
from tests.e2e.scenarios.helpers_j import attempts_of_run
from tests.e2e.scenarios.mix import STEP_BOUND, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs.retry_route import (
    FIRST_ATTEMPT_GATE,
    ROUTED,
    SIBLING_PRIORITY,
    STEP_PRIORITY,
    Routed,
    RouteIn,
    program,
)
from tests.e2e.scenarios.waiting_entry import waiting_due_at, waiting_since

LOCATOR: Final = 'tests.e2e.scenarios.programs.retry_route:app_one_shared_seat'
KEY: Final = 'r'


class FirstAttemptEnds(Enum):
    """How the first attempt of the step ends."""

    WITH_A_DECLARED_ERROR = 'declared_error'
    WITH_ITS_WORKER = 'lost_worker'


CASES: Final = [pytest.param(case, id=case.value) for case in FirstAttemptEnds]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('ends', CASES)
async def test_dur_03_a_retry_keeps_the_queue_the_priority_and_the_seat_kind_of_its_step(
    scenario: Scenario, ends: FirstAttemptEnds
) -> None:
    prog = program()
    url = scenario.url
    worker: WorkerProcess = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.run_routed, RouteIn(key=KEY))
        await wait_body_starts(url, 'routed', KEY, 1)
        step = await task_step_run(app, run, 1, prog.routed)
        pause = await app.queues.pause(ROUTED.name, reason='scenario')
        assert isinstance(pause, perennial.Applied), pause
        match ends:
            case FirstAttemptEnds.WITH_A_DECLARED_ERROR:
                ledger.open_gate(url, FIRST_ATTEMPT_GATE)
            case FirstAttemptEnds.WITH_ITS_WORKER:
                worker.kill_tree()
                worker = scenario.workers.start(LOCATOR, name='w2')
                await live_worker_id(app, worker.pid)

        async def second_attempt_waits() -> datetime | None:
            return waiting_since(url, step, 2)

        retry_due = await wait_until(second_attempt_waits, bound=RECOVERED_WORK_BOUND, what='the second attempt waiting')
        sent = await app.send(prog.sibling, RouteIn(key='sibling'), priority=SIBLING_PRIORITY)
        assert isinstance(sent, perennial.Sent), sent
        sibling_due = waiting_due_at(url, sent.run)
        assert sibling_due < retry_due, f'the sibling is due {sibling_due}, the retry {retry_due}'

        async def retry_is_due() -> bool | None:
            return True if await database_time(app) > retry_due else None

        await wait_until(retry_is_due, bound=STEP_BOUND, what='the due time of the retry passed')
        # The worker claims on: a later run on the default queue, with a priority after the one of the step, completes.
        unrouted = await app.send(prog.unrouted, RouteIn(key='unrouted'))
        assert isinstance(unrouted, perennial.Sent), unrouted
        assert await app.wait(unrouted.run, max_wait=STEP_BOUND) == perennial.Completed(Routed(key='unrouted'))
        # guarantee: R2
        assert [start.attempt for start in ledger.body_starts(url, 'routed')] == [1], (
            f'the retry left the paused queue {ROUTED.name}: {ledger.body_starts(url, "routed")}'
        )

        resume = await app.queues.resume(ROUTED.name, reason='scenario')
        assert isinstance(resume, perennial.Applied), resume
        end = await app.wait(run, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Routed(key=KEY)), f'{end}: {await describe_run(app, run)}'
        assert await app.wait(sent.run, max_wait=STEP_BOUND) == perennial.Completed(Routed(key='sibling'))
        starts = ledger.body_starts(url)
        # guarantee: R2
        assert [(start.body, start.attempt) for start in starts] == [
            ('routed', 1), ('unrouted', 1), ('routed', 2), ('sibling', 1)
        ], f'the retry of priority {STEP_PRIORITY} went after the sibling of priority {SIBLING_PRIORITY}: {starts}'
        shared_child, retried_in = starts[1].pid, starts[2].pid
        assert shared_child in pids_of(worker), starts
        # guarantee: R2
        assert retried_in == shared_child, f'the retry left its shared seat (process {shared_child}): {starts}'

        attempts = await attempts_of_run(app, step)
        assert [attempt.number for attempt in attempts] == [1, 2], attempts
        assert isinstance(attempts[1].end, perennial.AttemptCompleted), attempts
        inv.check_effects_once(url, {'routed': {KEY}, 'sibling': {'sibling'}, 'unrouted': {'unrouted'}})
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await inv.check_no_stuck_run(app)
