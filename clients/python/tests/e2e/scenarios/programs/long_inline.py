# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-03: an inline step that the wake-up time limit stops.

The worker's `wake_up_time_limit` is 3 s. The check refuses an inline step whose own timeout is not below that limit, so
the step that the limit stops is one that starts late in the wake-up: `long_inline` runs the inline step `nap` twice in one
wake-up. The first nap (1 s) ends. The second nap (5 s, own timeout 2.5 s) is still running when the wake-up reaches 3 s.
The wake-up ends by its time limit; the next wake-up records the second nap as ended with
`INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT`, and the body goes on with that fact.
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import Mode, facts_of, worker_app
from tests.e2e.scenarios.programs.seats import SharedSeats, build_worker

WAKE_UP_TIME_LIMIT: Final = timedelta(seconds=3)
"""The limit of the scenario (the catalog's 3 s)."""
WAKE_UP_TIME_SLICE: Final = timedelta(seconds=1)
WAKE_UP_LINGER: Final = timedelta(seconds=1)
"""Slice and linger: their sum is below the limit (the check `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`)."""
NAP_TIMEOUT: Final = timedelta(seconds=2.5)
"""The inline task's own timeout: below `WAKE_UP_TIME_LIMIT` (the check `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`)."""
WARM_SECONDS: Final = 1.0
LONG_SECONDS: Final = 5.0
"""The second nap sleeps past the limit and past its own timeout; at its start the wake-up has used `WARM_SECONDS` (plus
its start), so the limit (3 s) comes 2 s into the nap, before its timeout (2.5 s)."""
WAKE_UP_CRASH_LIMIT: Final = 3

# An inline step is a shared task (`async def`): an isolated wake-up and a shared async wake-up both run it in their own seat.
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)


@dataclass(frozen=True)
class LongIn:
    key: str


@dataclass(frozen=True)
class NapIn:
    key: str
    label: str
    seconds: float


@dataclass(frozen=True)
class Napped:
    key: str
    label: str


@dataclass(frozen=True)
class LongReport:
    key: str
    warm: Napped
    long_nap_code: str
    """The built-in code (its text) that the second nap ended with."""


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    long_inline: perennial.DurableFunction[LongIn, LongReport, None]
    nap: perennial.Task[NapIn, Napped, None]


def nap_key(key: str, label: str) -> str:
    return f'{key}:{label}'


@functools.cache
def program(mode: Mode) -> Program:
    match mode:
        case Mode.ISOLATED | Mode.SHARED_ASYNC:
            pass
        case Mode.SHARED_THREAD:
            raise ValueError('MOD-03 runs on isolated and shared async seats')

    @perennial.task('mod03_nap', execution=perennial.Execution.SHARED, timeout=NAP_TIMEOUT)
    async def nap(attempt: perennial.AsyncAttempt, value: NapIn) -> perennial.TaskResult[Napped]:
        key = nap_key(value.key, value.label)
        await ledger.record_start_async('nap', key, facts_of(attempt))
        await asyncio.sleep(value.seconds)
        await ledger.apply_effect_async('nap', key, facts_of(attempt))
        return perennial.Ok(Napped(key=value.key, label=value.label))

    @perennial.durable_function('mod03_long_inline', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def long_inline(ctx: perennial.AsyncWorkflowContext, value: LongIn) -> perennial.WorkflowResult[LongReport]:
        match await ctx.run_inline_step(nap, NapIn(key=value.key, label='warm', seconds=WARM_SECONDS)):
            case perennial.Completed(warm):
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match await ctx.run_inline_step(nap, NapIn(key=value.key, label='long', seconds=LONG_SECONDS)):
            case perennial.Completed():
                return perennial.Ok(LongReport(key=value.key, warm=warm, long_nap_code='COMPLETED'))
            case perennial.NotCompleted(perennial.BuiltInFailure() as stopped):
                return perennial.Ok(LongReport(key=value.key, warm=warm, long_nap_code=str(stopped.code.value)))
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(tasks=(nap,), workflows=(long_inline,))
    return Program(mode=mode, definitions=definitions, long_inline=long_inline, nap=nap)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the worker app of `isolated` or `shared_async` (locator `...programs.long_inline:app_isolated`)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            worker = build_worker(
                f'mod03-{mode.value}',
                isolated=2,
                shared_async=SharedSeats(processes=1, seats=4),
                shared_thread=None,
                workflows=perennial.WorkflowPolicy(
                    wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=WAKE_UP_TIME_LIMIT,
                    wake_up_time_slice=WAKE_UP_TIME_SLICE, linger=WAKE_UP_LINGER,
                ),
            )
            return worker_app(program(mode).definitions, worker)
    raise AttributeError(name)
