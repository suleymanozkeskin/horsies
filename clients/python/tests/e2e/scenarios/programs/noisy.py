# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-02: noisy neighbours of a shared child process.

The durable function `watch` starts the queued step `held_step` and then runs the inline step `held_inline`: the
wake-up holds its seat in the shared child while the inline step stands at a gate, and the queued step holds another
seat of the same child at the same gate. The task `culprit` then spoils the child:
- `shared_async`: its first attempt blocks the event loop of the shared child with `time.sleep` for
  `BLOCK_SECONDS` (a `def`-style block inside an `async def` body);
- `shared_thread`: its first attempt (a `def` body on a thread seat, timeout 1 s) sleeps for `BLOCK_SECONDS` and so
  ignores its timeout (a thread seat cannot be stopped).

Every body records its start in the ledger and the first apply of its effect under the run's key. The worker of this
program has `wake_up_crash_limit` 1: one counted wake-up crash quarantines the run, so a wake-up that the worker kills
as a neighbour must not be counted. The task `quick` records its start and completes: new work that arrives while a
child drains.
"""

from __future__ import annotations

import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

HOLD_GATE: Final = 'noisy-hold'
BLOCK_SECONDS: Final = 30.0
"""How long the first attempt of the culprit blocks its child: far above the time the worker needs to find the block
(a few seconds, plus the drain of the neighbours on a thread seat), so the worker kills the child before the body ends
by itself."""
THREAD_CULPRIT_TIMEOUT: Final = timedelta(seconds=1)
"""The timeout that the thread culprit ignores (the catalog's 1 s)."""
ASYNC_CULPRIT_TIMEOUT: Final = timedelta(seconds=60)
"""The timeout of the async culprit: above `BLOCK_SECONDS` (a blocked loop cannot run a timeout)."""
MAX_DRAIN_TIME: Final = timedelta(seconds=3)
"""The drain bound of the shared children (the catalog's 3 s): the time that a stuck child gives its neighbours."""
WAKE_UP_CRASH_LIMIT: Final = 1
"""One counted crash quarantines a run: a neighbour kill must not count."""
INLINE_STEP_TIMEOUT: Final = timedelta(seconds=30)
"""The timeout of the inline step: the check requires it below the wake-up time limit of the worker (60 s, the default);
it is above the time that the step stands at its gate (the harness opens the gate seconds after the child died)."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 6
ISOLATED_PROCESSES: Final = 2


@dataclass(frozen=True)
class DrainTimes:
    """The drain bound of the shared children, and the two times of the program that must stay on their side of it."""

    max_drain_time: timedelta
    culprit_blocks_for: timedelta
    """Above `max_drain_time`: the worker kills the child while the culprit still blocks it."""
    inline_step_timeout: timedelta
    """Above `max_drain_time`, so the inline step is a neighbour and not a second stuck body; below the wake-up time limit
    of the worker (60 s)."""


CATALOG_DRAIN: Final = DrainTimes(MAX_DRAIN_TIME, timedelta(seconds=BLOCK_SECONDS), INLINE_STEP_TIMEOUT)
SNAPSHOT_SEEN_DRAIN: Final = DrainTimes(
    max_drain_time=timedelta(seconds=40), culprit_blocks_for=timedelta(seconds=120),
    inline_step_timeout=timedelta(seconds=55),
)
"""A drain that lasts longer than the 30 s between two snapshots of a worker, so `ops.health` shows the draining child."""


@dataclass(frozen=True)
class Hold:
    key: str


@dataclass(frozen=True)
class Held:
    key: str


@dataclass(frozen=True)
class Spoil:
    key: str


@dataclass(frozen=True)
class Spoiled:
    key: str


@dataclass(frozen=True)
class InlineLost:
    """The inline step ended with a built-in code (its wake-up was killed with its child): the code's text."""

    code: str


@dataclass(frozen=True)
class Watched:
    key: str
    step: Held
    inline: Held | InlineLost


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    watch: perennial.DurableFunction[Hold, Watched, None]
    held_step: perennial.Task[Hold, Held, None]
    held_inline: perennial.Task[Hold, Held, None]
    culprit: perennial.Task[Spoil, Spoiled, None]
    quick: perennial.Task[Hold, Held, None]


def inline_result(outcome: perennial.sets.StepOutcome[Held, None]) -> Held | InlineLost:
    """The inline step has no retry policy: a kill of its wake-up ends it with the code of the kill, and the body goes on
    with that fact (a durable body decides what a lost step means to it)."""
    match outcome:
        case perennial.Completed(held):
            return held
        case perennial.NotCompleted(perennial.BuiltInFailure() as failure):
            return InlineLost(code=str(failure.code.value))
        case other:
            raise RuntimeError(f'the inline step ended with an unexpected outcome: {other}')


@functools.cache
def program(mode: Mode, drain: DrainTimes = CATALOG_DRAIN) -> Program:
    match mode:
        case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
            pass
        case Mode.ISOLATED:
            raise ValueError('MOD-02 runs on shared seats only: an isolated body has no neighbour')
    execution = mode.execution
    neighbour_codes = (perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP, perennial.BuiltInCode.NEIGHBOUR_STUCK)
    neighbour_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=neighbour_codes)
    culprit_retry = perennial.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY,
        on=(perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, perennial.BuiltInCode.TASK_STUCK, perennial.BuiltInCode.TASK_TIMEOUT),
    )

    if mode.blocking:

        @perennial.task('mod02_held_step', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=neighbour_retry)
        def held_step(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[Held]:
            ledger.record_start('step', value.key, facts_of(attempt))
            closed = ledger.wait_gate(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'step {value.key}: the gate {closed.gate} was never opened')
            ledger.apply_effect('step', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_held_inline', execution=execution, timeout=drain.inline_step_timeout)
        def held_inline(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[Held]:
            ledger.record_start('inline', value.key, facts_of(attempt))
            closed = ledger.wait_gate(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'inline {value.key}: the gate {closed.gate} was never opened')
            ledger.apply_effect('inline', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_quick', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def quick(attempt: perennial.Attempt, value: Hold) -> perennial.TaskResult[Held]:
            ledger.record_start('quick', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_culprit', execution=execution, timeout=THREAD_CULPRIT_TIMEOUT, retry=culprit_retry)
        def culprit(attempt: perennial.Attempt, value: Spoil) -> perennial.TaskResult[Spoiled]:
            ledger.record_start('culprit', value.key, facts_of(attempt))
            if attempt.number == 1:
                time.sleep(drain.culprit_blocks_for.total_seconds())  # a thread seat cannot be stopped: this ignores the timeout
            ledger.apply_effect('culprit', value.key, facts_of(attempt))
            return perennial.Ok(Spoiled(key=value.key))

    else:

        @perennial.task('mod02_held_step', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=neighbour_retry)
        async def held_step(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('step', value.key, facts_of(attempt))
            closed = await ledger.wait_gate_async(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'step {value.key}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('step', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_held_inline', execution=execution, timeout=drain.inline_step_timeout)
        async def held_inline(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('inline', value.key, facts_of(attempt))
            closed = await ledger.wait_gate_async(HOLD_GATE)
            if closed is not None:
                raise RuntimeError(f'inline {value.key}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('inline', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_quick', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def quick(attempt: perennial.AsyncAttempt, value: Hold) -> perennial.TaskResult[Held]:
            await ledger.record_start_async('quick', value.key, facts_of(attempt))
            return perennial.Ok(Held(key=value.key))

        @perennial.task('mod02_culprit', execution=execution, timeout=ASYNC_CULPRIT_TIMEOUT, retry=culprit_retry)
        async def culprit(attempt: perennial.AsyncAttempt, value: Spoil) -> perennial.TaskResult[Spoiled]:
            await ledger.record_start_async('culprit', value.key, facts_of(attempt))
            if attempt.number == 1:
                time.sleep(drain.culprit_blocks_for.total_seconds())  # blocks the event loop of the shared child on purpose  # noqa: ASYNC251 -- the program under test blocks the loop on purpose
            await ledger.apply_effect_async('culprit', value.key, facts_of(attempt))
            return perennial.Ok(Spoiled(key=value.key))

    if mode.blocking:

        @perennial.durable_function('mod02_watch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def watch(ctx: perennial.WorkflowContext, value: Hold) -> perennial.WorkflowResult[Watched]:
            pending = ctx.start_step(held_step, value)
            inline = inline_result(ctx.run_inline_step(held_inline, value))
            (stepped,) = ctx.wait_all_list([pending])
            match stepped:
                case perennial.Completed(step):
                    return perennial.Ok(Watched(key=value.key, step=step, inline=inline))
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.durable_function('mod02_watch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def watch(ctx: perennial.AsyncWorkflowContext, value: Hold) -> perennial.WorkflowResult[Watched]:
            pending = await ctx.start_step(held_step, value)
            inline = inline_result(await ctx.run_inline_step(held_inline, value))
            (stepped,) = await ctx.wait_all_list([pending])
            match stepped:
                case perennial.Completed(step):
                    return perennial.Ok(Watched(key=value.key, step=step, inline=inline))
                case perennial.NotCompleted() as failure:
                    return failure

    definitions = perennial.Definitions(tasks=(held_step, held_inline, culprit, quick), workflows=(watch,))
    return Program(
        mode=mode, definitions=definitions, watch=watch, held_step=held_step, held_inline=held_inline, culprit=culprit,
        quick=quick,
    )


def _worker(mode: Mode, drain: DrainTimes) -> perennial.Worker:
    """One shared child of the mode under test, and isolated children for the retry of the culprit; the crash limit is
    `WAKE_UP_CRASH_LIMIT`."""
    shared_async = perennial.SharedAsyncProcesses(
        count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=drain.max_drain_time
    )
    shared_thread = perennial.SharedThreadProcesses(
        count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=drain.max_drain_time
    )
    return perennial.Worker(
        f'mod02-{mode.value}',
        isolated=perennial.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=shared_async,
        shared_thread=shared_thread,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of one shared mode (locator `tests.e2e.scenarios.programs.noisy:app_shared_async`);
    `app_<mode>_long_drain`: the same with `SNAPSHOT_SEEN_DRAIN`."""
    for mode in (Mode.SHARED_ASYNC, Mode.SHARED_THREAD):
        for suffix, drain in (('', CATALOG_DRAIN), ('_long_drain', SNAPSHOT_SEEN_DRAIN)):
            if name == f'app_{mode.value}{suffix}':
                return worker_app(program(mode, drain).definitions, _worker(mode, drain))
    raise AttributeError(name)

