"""MOD-05, the seat of a wake-up: each wake-up runs in a child process of the mode that its function declares, and the
blocking code of a `def` durable function blocks only the thread of its own seat."""

from __future__ import annotations

from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import describe_run
from tests.e2e.scenarios.helpers_j import SNAPSHOT_BOUND
from tests.e2e.scenarios.mix import STEP_BOUND, start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.wake_up_seats import (
    CHILDREN,
    SHARED_SEATS,
    STAND_STILL_GATE,
    LoopOfThread,
    SeatIn,
    program,
)

LOCATOR: Final = 'tests.e2e.scenarios.programs.wake_up_seats:app_mixed'
KIND_OF: Final = {
    Mode.ISOLATED: perennial.ExecutionKind.ISOLATED,
    Mode.SHARED_ASYNC: perennial.ExecutionKind.SHARED_ASYNC,
    Mode.SHARED_THREAD: perennial.ExecutionKind.SHARED_THREAD,
}


async def kinds_of_children(app: perennial.AsyncPerennial, worker_pid: int) -> dict[int, perennial.ExecutionKind]:
    """The seat kind of each child process of the worker `worker_pid`, by pid, once its snapshot lists every child."""

    async def read() -> dict[int, perennial.ExecutionKind] | None:
        health = await app.ops.health()
        assert isinstance(health, perennial.Found), health
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == worker_pid and len(facts.child_processes) == CHILDREN:
                return {child.pid: child.execution for child in facts.child_processes}
        return None

    return await wait_until(read, bound=SNAPSHOT_BOUND, what=f'the {CHILDREN} child processes of worker {worker_pid}')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mod_05_every_wake_up_runs_in_a_child_of_the_mode_that_its_function_declares(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        kinds = await kinds_of_children(app, worker.pid)
        runs = {mode: await start_run(app, prog.tell_seats[mode], SeatIn(key=mode.value)) for mode in Mode}
        for mode, run in runs.items():
            end = await app.wait(run, max_wait=STEP_BOUND)
            assert isinstance(end, perennial.Completed), f'{mode}: {end}: {await describe_run(app, run)}'
            wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
            assert [wake_up.ended_how for wake_up in wake_ups] == [
                perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED
            ], wake_ups
            pids = [end.value.first.pid, end.value.second.pid]
            # guarantee: D62p
            assert [kinds.get(pid) for pid in pids] == [KIND_OF[mode]] * 2, (
                f'a wake-up of the {mode.value} function ran outside a child of its mode: pids {pids}, children {kinds}'
            )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mod_05_blocking_durable_bodies_block_only_the_threads_of_their_own_seats(scenario: Scenario) -> None:
    prog = program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    keys = [f'block-{number}' for number in range(1, SHARED_SEATS + 1)]
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        kinds = await kinds_of_children(app, worker.pid)
        runs = {key: await start_run(app, prog.block_a_seat, SeatIn(key=key)) for key in keys}
        # Every body stands still in its thread at the same time: a body on a shared event loop would hold up the others.
        starts = [(await wait_body_starts(scenario.url, 'stand_still', key, 1))[0] for key in keys]
        ledger.open_gate(scenario.url, STAND_STILL_GATE)
        ends = [await app.wait(run, max_wait=STEP_BOUND) for run in runs.values()]
        seats = [end.value for end in ends if isinstance(end, perennial.Completed)]
        assert len(seats) == len(keys), ends
        # guarantee: D64p
        assert [kinds.get(seat.pid) for seat in seats] == [perennial.ExecutionKind.SHARED_THREAD] * len(keys), (
            f'a blocking durable body ran outside a thread child: {seats}, children {kinds}'
        )
        # guarantee: D64p
        assert [seat.loop for seat in seats] == [LoopOfThread.NO_LOOP] * len(keys), (
            f'a blocking body ran in the thread of a loop: {seats}'
        )
        assert {seat.pid for seat in seats} == {start.pid for start in starts}, f'{seats}, {starts}'
        # guarantee: D64p
        assert len({seat.thread for seat in seats}) == len(keys), f'two blocking bodies shared a thread at one time: {seats}'
        inv.check_effects_once(scenario.url, {'stand_still': set(keys)})
        await inv.check_no_stuck_run(app)
