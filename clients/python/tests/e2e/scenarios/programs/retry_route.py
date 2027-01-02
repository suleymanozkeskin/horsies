"""Scenario DUR-03, the route of a retry: the queue, the priority and the seat kind of a step whose first attempt did not end well.

- `routed` waits on the queue `ROUTED` for a shared async seat. Its first attempt stands at the gate `retry_route_first` and
  then ends with `TryLater`; its second attempt completes.
- `sibling` waits on the same queue for the same seat kind, and completes at once.
- `unrouted` waits on the default queue for the same seat kind, and completes at once.
- `isolated_sibling` waits on the queue `ROUTED` for an isolated seat, and completes at once. It is there so that the queue has
  a route to an isolated seat too.
- The durable function `run_routed` runs `routed` as a step, with the priority `STEP_PRIORITY` in the call. Its wake-ups run on
  isolated seats.

The worker `app_one_shared_seat` has one shared async seat, so the body starts of `routed`, `sibling` and `unrouted` give their
claim order, and they all run in one child process.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

FIRST_ATTEMPT_GATE: Final = 'retry_route_first'
STEP_PRIORITY: Final = 7
SIBLING_PRIORITY: Final = 20
"""Between the priority of the step and the priority of the queue, which a run with no priority of its own gets: a retry that
lost the priority of its call goes after the sibling."""
RETRY_DELAY: Final = timedelta(seconds=3)
"""The time in which a scenario sends the sibling after the first attempt ended: so the sibling is due before the retry. The
sibling is due 0.05 to 0.15 s after that end (Python client, 16 cores, three test processes at once)."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)

ROUTED: Final = perennial.Queue('retry_route_routed', priority=50)


class TryLater(perennial.Error, code='RETRY_ROUTE_TRY_LATER'):
    key: str


@dataclass(frozen=True)
class RouteIn:
    key: str


@dataclass(frozen=True)
class Routed:
    key: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    routed: perennial.Task[RouteIn, Routed, TryLater]
    sibling: perennial.Task[RouteIn, Routed, Never]
    unrouted: perennial.Task[RouteIn, Routed, Never]
    isolated_sibling: perennial.Task[RouteIn, Routed, Never]
    run_routed: perennial.DurableFunction[RouteIn, Routed, TryLater]


def _quick_task(
    name: str, body: str, *, execution: perennial.Execution, queue: perennial.Queue
) -> perennial.Task[RouteIn, Routed, Never]:
    @perennial.task(name, execution=execution, timeout=BODY_TIMEOUT, queue=queue)
    async def quick(attempt: perennial.AsyncAttempt, value: RouteIn) -> perennial.TaskResult[Routed]:
        await ledger.record_start_async(body, value.key, facts_of(attempt))
        await ledger.apply_effect_async(body, value.key, facts_of(attempt))
        return perennial.Ok(Routed(key=value.key))

    return quick


@functools.cache
def program() -> Program:
    isolated, shared = perennial.Execution.ISOLATED, perennial.Execution.SHARED
    retry_once = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(TryLater, *LOSS_CODES))

    @perennial.task('retry_route_routed', execution=shared, timeout=GATED_BODY_TIMEOUT, retry=retry_once, queue=ROUTED)
    async def routed(attempt: perennial.AsyncAttempt, value: RouteIn) -> perennial.TaskResult[Routed, TryLater]:
        await ledger.record_start_async('routed', value.key, facts_of(attempt))
        if attempt.number == 1:
            closed = await ledger.wait_gate_async(FIRST_ATTEMPT_GATE)
            if closed is not None:
                raise RuntimeError(f'routed {value.key}: the gate {closed.gate} was never opened')
            return perennial.Err(TryLater(key=value.key))
        await ledger.apply_effect_async('routed', value.key, facts_of(attempt))
        return perennial.Ok(Routed(key=value.key))

    sibling = _quick_task('retry_route_sibling', 'sibling', execution=shared, queue=ROUTED)
    unrouted = _quick_task('retry_route_unrouted', 'unrouted', execution=shared, queue=perennial.Queue.DEFAULT)
    isolated_sibling = _quick_task('retry_route_isolated_sibling', 'isolated_sibling', execution=isolated, queue=ROUTED)

    @perennial.durable_function('retry_route_run_routed', version=1, execution=isolated, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def run_routed(ctx: perennial.AsyncWorkflowContext, value: RouteIn) -> perennial.WorkflowResult[Routed, TryLater]:
        match await ctx.run_step(routed, value, priority=STEP_PRIORITY):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case TryLater() as declared:
                return perennial.Err(declared)
            case perennial.NotCompleted() as failure:
                return failure

    return Program(
        definitions=perennial.Definitions(tasks=(routed, sibling, unrouted, isolated_sibling), workflows=(run_routed,)),
        routed=routed, sibling=sibling, unrouted=unrouted, isolated_sibling=isolated_sibling, run_routed=run_routed,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_one_shared_seat':
            worker = perennial.Worker(
                'retry-route-one-shared-seat',
                isolated=perennial.IsolatedProcesses(count=2),
                shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=MAX_DRAIN_TIME),
                workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
                claim_lease=CLAIM_LEASE,
                beat_interval=BEAT_INTERVAL,
                self_stop_after=SELF_STOP_AFTER,
                liveness_margin=LIVENESS_MARGIN,
                shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
            )
            return worker_app(program().definitions, worker)
        case _:
            raise AttributeError(name)
