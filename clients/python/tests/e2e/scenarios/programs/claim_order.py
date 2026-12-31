"""Scenario QUE-01, the claim order of one queue: due times, ids, a retry, and a step whose input has the names of its options.

Every task runs on isolated seats, and the worker app `app_one_task_seat` has one of them and claims nothing ahead. So a
scenario holds the seat, lets runs wait, frees the seat, and the body starts in the ledger give the claim order.

- `hold` stands at the gate `claim_order_hold:<key>`.
- `ordered` completes at once.
- `ordered_retry` stands at the gate `claim_order_retry` on its first attempt, ends it with `TryLater`, and completes on its
  second attempt.
- `named_like_options` takes an input whose fields are named like the options of a step call, and gives them back.
- The durable function `call_with_options` runs `named_like_options` as a step with other values in the options of the same
  names. Its wake-ups run on a shared seat.

`ordered`, `ordered_retry` and `named_like_options` record their starts under the body name `ordered`.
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
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

RETRY_GATE: Final = 'claim_order_retry'
OPTION_PRIORITY: Final = 1
"""The priority of the step call: before every run of the default priority."""
OPTION_START_BY: Final = timedelta(minutes=10)
"""The time that the step call gives its first attempt. It never passes: the three scenarios of this program take 37 s
together (Python client, 16 cores, three test processes at once)."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)


def hold_gate(key: str) -> str:
    return f'claim_order_hold:{key}'


class TryLater(perennial.Error, code='CLAIM_ORDER_TRY_LATER'):
    key: str


@dataclass(frozen=True)
class OrderIn:
    key: str


@dataclass(frozen=True)
class Ordered:
    key: str


@dataclass(frozen=True)
class NamedLikeOptions:
    """An input whose fields have the names of the options of a step call."""

    key: str
    priority: int
    start_by: str
    end_hooks: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    hold: perennial.Task[OrderIn, Ordered, Never]
    ordered: perennial.Task[OrderIn, Ordered, Never]
    ordered_retry: perennial.Task[OrderIn, Ordered, TryLater]
    named_like_options: perennial.Task[NamedLikeOptions, NamedLikeOptions, Never]
    call_with_options: perennial.DurableFunction[NamedLikeOptions, NamedLikeOptions, Never]


@functools.cache
def program() -> Program:
    isolated = perennial.Execution.ISOLATED
    retry_once = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(TryLater,))

    @perennial.task('claim_order_hold', execution=isolated, timeout=GATED_BODY_TIMEOUT)
    async def hold(attempt: perennial.AsyncAttempt, value: OrderIn) -> perennial.TaskResult[Ordered]:
        await ledger.record_start_async('hold', value.key, facts_of(attempt))
        closed = await ledger.wait_gate_async(hold_gate(value.key))
        if closed is not None:
            raise RuntimeError(f'hold {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('hold', value.key, facts_of(attempt))
        return perennial.Ok(Ordered(key=value.key))

    @perennial.task('claim_order_ordered', execution=isolated, timeout=BODY_TIMEOUT)
    async def ordered(attempt: perennial.AsyncAttempt, value: OrderIn) -> perennial.TaskResult[Ordered]:
        await ledger.record_start_async('ordered', value.key, facts_of(attempt))
        await ledger.apply_effect_async('ordered', value.key, facts_of(attempt))
        return perennial.Ok(Ordered(key=value.key))

    @perennial.task('claim_order_ordered_retry', execution=isolated, timeout=GATED_BODY_TIMEOUT, retry=retry_once)
    async def ordered_retry(attempt: perennial.AsyncAttempt, value: OrderIn) -> perennial.TaskResult[Ordered, TryLater]:
        await ledger.record_start_async('ordered', value.key, facts_of(attempt))
        if attempt.number == 1:
            closed = await ledger.wait_gate_async(RETRY_GATE)
            if closed is not None:
                raise RuntimeError(f'ordered_retry {value.key}: the gate {closed.gate} was never opened')
            return perennial.Err(TryLater(key=value.key))
        await ledger.apply_effect_async('ordered', value.key, facts_of(attempt))
        return perennial.Ok(Ordered(key=value.key))

    @perennial.task('claim_order_named_like_options', execution=isolated, timeout=BODY_TIMEOUT)
    async def named_like_options(
        attempt: perennial.AsyncAttempt, value: NamedLikeOptions
    ) -> perennial.TaskResult[NamedLikeOptions]:
        await ledger.record_start_async('ordered', value.key, facts_of(attempt))
        await ledger.apply_effect_async('ordered', value.key, facts_of(attempt))
        return perennial.Ok(value)

    @perennial.durable_function(
        'claim_order_call_with_options', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def call_with_options(
        ctx: perennial.AsyncWorkflowContext, value: NamedLikeOptions
    ) -> perennial.WorkflowResult[NamedLikeOptions]:
        outcome = await ctx.run_step(
            named_like_options, value, priority=OPTION_PRIORITY,
            start_by=perennial.FirstAttempt(OPTION_START_BY), end_hooks=(),
        )
        match outcome:
            case perennial.Completed(echoed):
                return perennial.Ok(echoed)
            case perennial.NotCompleted() as failure:
                return failure

    return Program(
        definitions=perennial.Definitions(
            tasks=(hold, ordered, ordered_retry, named_like_options), workflows=(call_with_options,)
        ),
        hold=hold, ordered=ordered, ordered_retry=ordered_retry, named_like_options=named_like_options,
        call_with_options=call_with_options,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_one_task_seat':
            worker = perennial.Worker(
                'claim-order-one-task-seat',
                isolated=perennial.IsolatedProcesses(count=1),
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
