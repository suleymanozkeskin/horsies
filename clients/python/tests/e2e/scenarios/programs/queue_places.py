"""Scenario QUE-01, the places of a capped queue, and the queue of a wake-up.

- `hold_place` waits on the queue `CAPPED` (two places). It stands at the gate `queue_places_hold:<key>` and does not react to
  a stop request.
- `after_capped` waits on the queue `AFTER_CAPPED`, which is claimed after `CAPPED`, and completes at once. When a run of it
  has completed, a claim has passed over the runs that waited on `CAPPED` when it was sent.
- The durable function `hold_a_place_awake` has its wake-ups on `CAPPED`. It starts two `hold_place` steps, runs the inline
  step `stay_awake`, which stands at the gate `queue_places_stay_awake`, and then waits for the two steps.
- The durable functions `wait_on_east` and `wait_on_west` have their wake-ups on the queues `EAST` and `WEST`, and wait for the
  signal `Go`.

The tasks run on isolated seats and the wake-ups on shared async seats. The worker apps are `app_claims_ahead` (one task seat,
and one task claimed ahead of it) and `app_free_task_seats` (`FREE_TASK_SEATS` task seats, nothing claimed ahead). They keep the
default liveness of perennial: no scenario of this program ends a worker.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    MAX_DRAIN_TIME,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

CAP: Final = 2
FREE_TASK_SEATS: Final = 4
WAKE_UP_SEATS: Final = 4
STAY_AWAKE_GATE: Final = 'queue_places_stay_awake'
STAY_AWAKE_TIMEOUT: Final = timedelta(minutes=4)
"""Far above the time that a scenario keeps the wake-up open: the four scenarios of this program take 43 s together (Python
client, 16 cores, three test processes at once)."""
WAKE_UP_TIME_LIMIT: Final = timedelta(minutes=5)
"""Above `STAY_AWAKE_TIMEOUT`: the check asks it of every inline step (INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT)."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
GO_WITHIN: Final = timedelta(minutes=10)
"""The bound of the wait for `Go`: far above the scenario (see `STAY_AWAKE_TIMEOUT`), so only the signal ends the wait."""

CAPPED: Final = perennial.Queue('queue_places_capped', priority=1, cap=perennial.Cap.at_most(CAP))
AFTER_CAPPED: Final = perennial.Queue('queue_places_after_capped', priority=90)
EAST: Final = perennial.Queue('queue_places_east', priority=20)
WEST: Final = perennial.Queue('queue_places_west', priority=21)


def hold_gate(key: str) -> str:
    return f'queue_places_hold:{key}'


@dataclass(frozen=True)
class PlaceIn:
    key: str


@dataclass(frozen=True)
class Placed:
    key: str


@perennial.signal('queue_places_go', buffer_limit=1)
@dataclass(frozen=True)
class Go(perennial.Signal):
    note: str


def awake_step_keys(key: str) -> tuple[str, str]:
    """The keys of the two `hold_place` steps of a run of `hold_a_place_awake`."""
    return f'{key}:1', f'{key}:2'


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    hold_place: perennial.Task[PlaceIn, Placed, Never]
    after_capped: perennial.Task[PlaceIn, Placed, Never]
    stay_awake: perennial.Task[PlaceIn, Placed, Never]
    hold_a_place_awake: perennial.DurableFunction[PlaceIn, Placed, Never]
    wait_on_east: perennial.DurableFunction[PlaceIn, Placed, Never]
    wait_on_west: perennial.DurableFunction[PlaceIn, Placed, Never]


async def _wait_for_go(ctx: perennial.AsyncWorkflowContext, value: PlaceIn) -> perennial.WorkflowResult[Placed]:
    match await ctx.wait(Go.arrival(), until=GO_WITHIN):
        case perennial.SignalReceived():
            return perennial.Ok(Placed(key=value.key))
        case perennial.TimeReached():
            raise AssertionError(f'{value.key}: no Go within {GO_WITHIN}')


@functools.cache
def program() -> Program:
    isolated, shared = perennial.Execution.ISOLATED, perennial.Execution.SHARED

    @perennial.task(
        'queue_places_hold_place', execution=isolated, timeout=GATED_BODY_TIMEOUT, queue=CAPPED,
        on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY,
    )
    def hold_place(attempt: perennial.Attempt, value: PlaceIn) -> perennial.TaskResult[Placed]:
        ledger.record_start('hold_place', value.key, facts_of(attempt))
        closed = ledger.wait_gate(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'hold_place {value.key}: the gate {closed.gate} was never opened')
        ledger.apply_effect('hold_place', value.key, facts_of(attempt))
        return perennial.Ok(Placed(key=value.key))

    @perennial.task('queue_places_after_capped', execution=isolated, timeout=BODY_TIMEOUT, queue=AFTER_CAPPED)
    async def after_capped(attempt: perennial.AsyncAttempt, value: PlaceIn) -> perennial.TaskResult[Placed]:
        await ledger.record_start_async('after_capped', value.key, facts_of(attempt))
        await ledger.apply_effect_async('after_capped', value.key, facts_of(attempt))
        return perennial.Ok(Placed(key=value.key))

    @perennial.task('queue_places_stay_awake', execution=shared, timeout=STAY_AWAKE_TIMEOUT)
    async def stay_awake(attempt: perennial.AsyncAttempt, value: PlaceIn) -> perennial.TaskResult[Placed]:
        await ledger.record_start_async('stay_awake', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(STAY_AWAKE_GATE)
        if closed is not None:
            raise RuntimeError(f'stay_awake {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('stay_awake', value.key, facts_of(attempt))
        return perennial.Ok(Placed(key=value.key))

    @perennial.durable_function(
        'queue_places_hold_a_place_awake', version=1, execution=shared, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), queue=CAPPED
    )
    async def hold_a_place_awake(ctx: perennial.AsyncWorkflowContext, value: PlaceIn) -> perennial.WorkflowResult[Placed]:
        steps = [await ctx.start_step(hold_place, PlaceIn(key=key)) for key in awake_step_keys(value.key)]
        match await ctx.run_inline_step(stay_awake, value):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
        for outcome in await ctx.wait_all_list(steps):
            match outcome:
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(Placed(key=value.key))

    @perennial.durable_function(
        'queue_places_wait_on_east', version=1, execution=shared, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), queue=EAST, signals=(Go,)
    )
    async def wait_on_east(ctx: perennial.AsyncWorkflowContext, value: PlaceIn) -> perennial.WorkflowResult[Placed]:
        return await _wait_for_go(ctx, value)

    @perennial.durable_function(
        'queue_places_wait_on_west', version=1, execution=shared, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), queue=WEST, signals=(Go,)
    )
    async def wait_on_west(ctx: perennial.AsyncWorkflowContext, value: PlaceIn) -> perennial.WorkflowResult[Placed]:
        return await _wait_for_go(ctx, value)

    return Program(
        definitions=perennial.Definitions(
            tasks=(hold_place, after_capped, stay_awake), workflows=(hold_a_place_awake, wait_on_east, wait_on_west)
        ),
        hold_place=hold_place, after_capped=after_capped, stay_awake=stay_awake, hold_a_place_awake=hold_a_place_awake,
        wait_on_east=wait_on_east, wait_on_west=wait_on_west,
    )


def _worker(name: str, *, task_seats: int, claimed_ahead: int | None) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=task_seats),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=WAKE_UP_SEATS, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=WAKE_UP_TIME_LIMIT),
        prefetch_buffer=claimed_ahead,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_claims_ahead':
            worker = _worker('queue-places-claims-ahead', task_seats=1, claimed_ahead=1)
        case 'app_free_task_seats':
            worker = _worker('queue-places-free-task-seats', task_seats=FREE_TASK_SEATS, claimed_ahead=None)
        case _:
            raise AttributeError(name)
    return worker_app(program().definitions, worker)
