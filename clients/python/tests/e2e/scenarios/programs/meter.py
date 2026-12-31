# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-05: meter subscription.

Durable function `meter` version 1 (`max_steps_per_segment` 12) bills each `Usage` signal with the queued step
`bill_usage`. Each usage takes three steps: the record of `segment_steps_left()`, the wait and the bill. The body
records the steps left before it decides on them, so its output shows each value. `segment_steps_left()` counts the
steps up to the replay position, so every replay reads the same number (see `test_dur_05_repro_...`). When the recorded
value is under `ROLL_BELOW`, it runs the inline step `checkpoint` (it stands at the gate `roll`; a lost try is
repeated) and returns `ctx.new_segment(meter v2, carried totals)`. Version 2 records the steps left at its first line,
bills the rest and returns after `TOTAL_USAGES` usages. The output holds every recorded value of the steps left, in
order.

Durable function `greedy` (`max_steps_per_segment` 5) records 8 values and never rolls.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.meter:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

TOTAL_USAGES: Final = 20
V1_SEGMENT_STEPS: Final = 12
ROLL_BELOW: Final = 5
"""Version 1 rolls when fewer than this many steps are left before the record of the value: after 3 usages (9 steps)
3 are left; the record takes 1, the checkpoint 1 and a repeat of it 1, so the segment ends exactly full."""
GREEDY_SEGMENT_STEPS: Final = 5
RAISED_GREEDY_SEGMENT_STEPS: Final = 10
"""The greedy segment limit of the build that completes the greedy run."""
GREEDY_STEPS: Final = 8
DEFAULT_SEGMENT_STEPS: Final = 1_000
"""The `max_steps_per_segment` of a durable function that names none (the API default)."""
PROBE_SLEEP: Final = timedelta(seconds=2)
"""The sleep of the probe: it ends the first wake-up, so the body is replayed."""
ROLL_GATE: Final = 'roll'
USAGE_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the wait for a usage: far above the scenario's run time."""
INLINE_GATED_TIMEOUT: Final = timedelta(seconds=45)
"""The timeout of the inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule)."""
CHECKPOINT_TRIES: Final = 2
"""The tries of `checkpoint`: the scenario kills one worker, which loses one try."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 8
SIGNAL_BUFFER: Final = 32
"""The buffer of the usage signal: above the 20 usages that the scenario sends before the run consumes them."""


@perennial.signal('dur05_usage', buffer_limit=SIGNAL_BUFFER)
@dataclass(frozen=True)
class Usage(perennial.Signal):
    usage_id: str
    cents: int


@dataclass(frozen=True)
class MeterIn:
    customer: str
    billed: int
    cents: int
    steps_left: tuple[int, ...]
    """The recorded values of `segment_steps_left()` in the segments before this one, oldest first."""


@dataclass(frozen=True)
class MeterOut:
    customer: str
    usages: int
    cents: int
    steps_left: tuple[int, ...]
    """The recorded values of `segment_steps_left()` in every segment, oldest first."""


@dataclass(frozen=True)
class BillIn:
    customer: str
    usage_id: str
    cents: int


@dataclass(frozen=True)
class Billed:
    usage_id: str


@dataclass(frozen=True)
class CheckpointIn:
    customer: str


@dataclass(frozen=True)
class CheckpointDone:
    customer: str


@dataclass(frozen=True)
class GreedyIn:
    name: str


@dataclass(frozen=True)
class GreedyOut:
    steps: int


@dataclass(frozen=True)
class ProbeIn:
    name: str


@dataclass(frozen=True)
class ProbeOut:
    left_at_start: int


def _bill(facts: ledger.AttemptFacts, value: BillIn) -> perennial.TaskResult[Billed]:
    ledger.record_start('bill', value.usage_id, facts)
    ledger.apply_effect('bill', value.usage_id, facts)
    return perennial.Ok(Billed(usage_id=value.usage_id))


def _checkpoint(facts: ledger.AttemptFacts, value: CheckpointIn) -> perennial.TaskResult[CheckpointDone]:
    ledger.record_start('checkpoint', value.customer, facts)
    closed = ledger.wait_gate(ROLL_GATE)
    if closed is not None:
        raise RuntimeError(f'checkpoint {value.customer}: the gate {closed.gate} was never opened')
    return perennial.Ok(CheckpointDone(customer=value.customer))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    meter_v1: perennial.DurableFunction[MeterIn, MeterOut, Any]
    meter_v2: perennial.DurableFunction[MeterIn, MeterOut, Any]
    greedy: perennial.DurableFunction[GreedyIn, GreedyOut, Any]
    steps_left_probe: perennial.DurableFunction[ProbeIn, ProbeOut, Any]
    bill_usage: perennial.Task[BillIn, Billed, Any]
    checkpoint: perennial.Task[CheckpointIn, CheckpointDone, Any]


@functools.cache
def program(mode: Mode, greedy_limit: int = GREEDY_SEGMENT_STEPS) -> Program:
    execution = mode.execution
    shared = perennial.Execution.SHARED

    if mode.blocking:

        @perennial.task('dur05_bill_usage', execution=execution, timeout=BODY_TIMEOUT)
        def bill_usage(attempt: perennial.Attempt, value: BillIn) -> perennial.TaskResult[Billed]:
            return _bill(facts_of(attempt), value)

        @perennial.task('dur05_checkpoint', execution=shared, timeout=INLINE_GATED_TIMEOUT)
        def checkpoint(attempt: perennial.Attempt, value: CheckpointIn) -> perennial.TaskResult[CheckpointDone]:
            return _checkpoint(facts_of(attempt), value)

    else:

        @perennial.task('dur05_bill_usage', execution=execution, timeout=BODY_TIMEOUT)
        async def bill_usage(attempt: perennial.AsyncAttempt, value: BillIn) -> perennial.TaskResult[Billed]:
            return await asyncio.to_thread(_bill, facts_of(attempt), value)

        @perennial.task('dur05_checkpoint', execution=shared, timeout=INLINE_GATED_TIMEOUT)
        async def checkpoint(attempt: perennial.AsyncAttempt, value: CheckpointIn) -> perennial.TaskResult[CheckpointDone]:
            return await asyncio.to_thread(_checkpoint, facts_of(attempt), value)

    if mode.blocking:

        @perennial.durable_function(
            'dur05_meter', version=2, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Usage,),
        )
        def meter_v2(ctx: perennial.WorkflowContext, value: MeterIn) -> perennial.WorkflowResult[MeterOut]:
            billed, cents = value.billed, value.cents
            left = ctx.segment_steps_left()
            match ctx.record(lambda: left):
                case perennial.Ok(seen_left):
                    steps_left = (*value.steps_left, seen_left)
                case perennial.Err() as refused:
                    raise AssertionError(f'record refused: {refused}')
            while billed < TOTAL_USAGES:
                match ctx.wait(Usage.arrival(), until=USAGE_WINDOW):
                    case perennial.SignalReceived() as received:
                        match ctx.run_step(
                            bill_usage, BillIn(customer=value.customer, usage_id=received.payload.usage_id, cents=received.payload.cents)
                        ):
                            case perennial.Completed():
                                billed += 1
                                cents += received.payload.cents
                            case perennial.NotCompleted() as failed:
                                return failed
                    case perennial.TimeReached():
                        raise AssertionError('no usage came within the window')
            return perennial.Ok(MeterOut(customer=value.customer, usages=billed, cents=cents, steps_left=steps_left))

        @perennial.durable_function(
            'dur05_meter', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Usage,),
            max_steps_per_segment=V1_SEGMENT_STEPS,
        )
        def meter_v1(ctx: perennial.WorkflowContext, value: MeterIn) -> perennial.WorkflowResult[MeterOut]:
            billed, cents, steps_left = value.billed, value.cents, list(value.steps_left)
            while billed < TOTAL_USAGES:
                left = ctx.segment_steps_left()
                match ctx.record(lambda: left):
                    case perennial.Ok(seen_left):
                        steps_left.append(seen_left)
                    case perennial.Err() as refused:
                        raise AssertionError(f'record refused: {refused}')
                if seen_left < ROLL_BELOW:
                    outcome = ctx.run_inline_step(checkpoint, CheckpointIn(customer=value.customer))
                    for _ in range(CHECKPOINT_TRIES - 1):
                        match outcome:
                            case perennial.Completed():
                                break
                            case perennial.NotCompleted():
                                outcome = ctx.run_inline_step(checkpoint, CheckpointIn(customer=value.customer))
                    match outcome:
                        case perennial.Completed():
                            carried = MeterIn(
                                customer=value.customer, billed=billed, cents=cents, steps_left=tuple(steps_left)
                            )
                            match ctx.new_segment(meter_v2, carried):
                                case perennial.Ok(segment):
                                    return segment
                                case perennial.Err() as refused_roll:
                                    raise AssertionError(f'new_segment refused: {refused_roll}')
                        case perennial.NotCompleted() as checkpoint_failed:
                            return checkpoint_failed
                match ctx.wait(Usage.arrival(), until=USAGE_WINDOW):
                    case perennial.SignalReceived() as received:
                        match ctx.run_step(
                            bill_usage, BillIn(customer=value.customer, usage_id=received.payload.usage_id, cents=received.payload.cents)
                        ):
                            case perennial.Completed():
                                billed += 1
                                cents += received.payload.cents
                            case perennial.NotCompleted() as failed:
                                return failed
                    case perennial.TimeReached():
                        raise AssertionError('no usage came within the window')
            return perennial.Ok(MeterOut(customer=value.customer, usages=billed, cents=cents, steps_left=tuple(steps_left)))

        @perennial.durable_function(
            'dur05_greedy', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            max_steps_per_segment=greedy_limit,
        )
        def greedy(ctx: perennial.WorkflowContext, value: GreedyIn) -> perennial.WorkflowResult[GreedyOut]:
            for number in range(GREEDY_STEPS):
                perennial.ignore(ctx.record(lambda number=number: number))
            return perennial.Ok(GreedyOut(steps=GREEDY_STEPS))

        @perennial.durable_function('dur05_steps_left_probe', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def steps_left_probe(ctx: perennial.WorkflowContext, value: ProbeIn) -> perennial.WorkflowResult[ProbeOut]:
            left = ctx.segment_steps_left()
            if left == DEFAULT_SEGMENT_STEPS:
                ctx.sleep(PROBE_SLEEP)
            else:
                ctx.now()
            return perennial.Ok(ProbeOut(left_at_start=left))

    else:

        @perennial.durable_function(
            'dur05_meter', version=2, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Usage,),
        )
        async def meter_v2(ctx: perennial.AsyncWorkflowContext, value: MeterIn) -> perennial.WorkflowResult[MeterOut]:
            billed, cents = value.billed, value.cents
            left = ctx.segment_steps_left()
            match await ctx.record(lambda: left):
                case perennial.Ok(seen_left):
                    steps_left = (*value.steps_left, seen_left)
                case perennial.Err() as refused:
                    raise AssertionError(f'record refused: {refused}')
            while billed < TOTAL_USAGES:
                match await ctx.wait(Usage.arrival(), until=USAGE_WINDOW):
                    case perennial.SignalReceived() as received:
                        match await ctx.run_step(
                            bill_usage, BillIn(customer=value.customer, usage_id=received.payload.usage_id, cents=received.payload.cents)
                        ):
                            case perennial.Completed():
                                billed += 1
                                cents += received.payload.cents
                            case perennial.NotCompleted() as failed:
                                return failed
                    case perennial.TimeReached():
                        raise AssertionError('no usage came within the window')
            return perennial.Ok(MeterOut(customer=value.customer, usages=billed, cents=cents, steps_left=steps_left))

        @perennial.durable_function(
            'dur05_meter', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Usage,),
            max_steps_per_segment=V1_SEGMENT_STEPS,
        )
        async def meter_v1(ctx: perennial.AsyncWorkflowContext, value: MeterIn) -> perennial.WorkflowResult[MeterOut]:
            billed, cents, steps_left = value.billed, value.cents, list(value.steps_left)
            while billed < TOTAL_USAGES:
                left = ctx.segment_steps_left()
                match await ctx.record(lambda: left):
                    case perennial.Ok(seen_left):
                        steps_left.append(seen_left)
                    case perennial.Err() as refused:
                        raise AssertionError(f'record refused: {refused}')
                if seen_left < ROLL_BELOW:
                    outcome = await ctx.run_inline_step(checkpoint, CheckpointIn(customer=value.customer))
                    for _ in range(CHECKPOINT_TRIES - 1):
                        match outcome:
                            case perennial.Completed():
                                break
                            case perennial.NotCompleted():
                                outcome = await ctx.run_inline_step(checkpoint, CheckpointIn(customer=value.customer))
                    match outcome:
                        case perennial.Completed():
                            carried = MeterIn(
                                customer=value.customer, billed=billed, cents=cents, steps_left=tuple(steps_left)
                            )
                            match ctx.new_segment(meter_v2, carried):
                                case perennial.Ok(segment):
                                    return segment
                                case perennial.Err() as refused_roll:
                                    raise AssertionError(f'new_segment refused: {refused_roll}')
                        case perennial.NotCompleted() as checkpoint_failed:
                            return checkpoint_failed
                match await ctx.wait(Usage.arrival(), until=USAGE_WINDOW):
                    case perennial.SignalReceived() as received:
                        match await ctx.run_step(
                            bill_usage, BillIn(customer=value.customer, usage_id=received.payload.usage_id, cents=received.payload.cents)
                        ):
                            case perennial.Completed():
                                billed += 1
                                cents += received.payload.cents
                            case perennial.NotCompleted() as failed:
                                return failed
                    case perennial.TimeReached():
                        raise AssertionError('no usage came within the window')
            return perennial.Ok(MeterOut(customer=value.customer, usages=billed, cents=cents, steps_left=tuple(steps_left)))

        @perennial.durable_function(
            'dur05_greedy', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            max_steps_per_segment=greedy_limit,
        )
        async def greedy(ctx: perennial.AsyncWorkflowContext, value: GreedyIn) -> perennial.WorkflowResult[GreedyOut]:
            for number in range(GREEDY_STEPS):
                perennial.ignore(await ctx.record(lambda number=number: number))
            return perennial.Ok(GreedyOut(steps=GREEDY_STEPS))

        @perennial.durable_function('dur05_steps_left_probe', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def steps_left_probe(ctx: perennial.AsyncWorkflowContext, value: ProbeIn) -> perennial.WorkflowResult[ProbeOut]:
            left = ctx.segment_steps_left()
            if left == DEFAULT_SEGMENT_STEPS:
                await ctx.sleep(PROBE_SLEEP)
            else:
                await ctx.now()
            return perennial.Ok(ProbeOut(left_at_start=left))

    definitions = perennial.Definitions(tasks=(bill_usage, checkpoint), workflows=(meter_v1, meter_v2, greedy, steps_left_probe))
    return Program(
        mode=mode, definitions=definitions, meter_v1=meter_v1, meter_v2=meter_v2, greedy=greedy,
        steps_left_probe=steps_left_probe, bill_usage=bill_usage, checkpoint=checkpoint,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'dur05-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def _large_app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'dur05-large-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode, RAISED_GREEDY_SEGMENT_STEPS).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode; `app_large_<mode>`: the build with the raised greedy limit."""
    for mode in (Mode.SHARED_ASYNC, Mode.SHARED_THREAD):
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'app_large_{mode.value}':
            return _large_app(mode)
    raise AttributeError(name)
