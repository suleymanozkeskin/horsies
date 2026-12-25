# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-06: failure catalogue.

Durable function `failure_catalogue` runs one queued step per name of its input (each a failing task body) and returns
the end of each step as a text (`COMPLETED`, the code of a built-in failure, or the code of a declared error). Each task
fails in one way, on the seat kind of the mode (a `def` body on a thread seat).

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.failures:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

STEPS: Final = (
    'raises', 'wrong_type', 'unencodable', 'returns_none', 'times_out', 'too_large', 'drops_refusal',
    'returns_refusal', 'drops_maybe', 'exhausts', 'blocked_by_deadline',
)
"""The failing steps, in the order of the durable body."""
STEP_TIMEOUT: Final = timedelta(seconds=1)
"""The timeout of the task `times_out` (the smallest a task takes): its body sleeps past it."""
OVERRUN: Final = timedelta(seconds=30)
"""How long the body of `times_out` sleeps: far past its timeout, so only the timeout ends it."""
EXHAUST_ATTEMPTS: Final = 3
BLOCKED_DEADLINE: Final = timedelta(seconds=2)
"""Start-by time of the step `blocked_by_deadline` (every attempt): below `BLOCKED_RETRY_DELAY`."""
BLOCKED_RETRY_DELAY: Final = timedelta(seconds=4)
"""The retry delay of `blocked_by_deadline`: the retry would begin after its deadline, so it is refused."""
STORED_VALUE_LIMIT_BYTES: Final = 64 * 1024
OVERSIZE_CHARS: Final = STORED_VALUE_LIMIT_BYTES + 1_024
"""Characters (one byte each) of the result of `too_large`: over the stored-value limit."""
INVALID_PRIORITY: Final = 0
"""A priority that no send accepts (1 to 100): the send of `drops_refusal` and `returns_refusal` is refused."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4


class Flaky(horsies.Error, code='DUR06_FLAKY'):
    attempt: int


class Late(horsies.Error, code='DUR06_LATE'):
    attempt: int


@dataclass(frozen=True)
class StepIn:
    name: str


@dataclass(frozen=True)
class Value:
    name: str


@dataclass(frozen=True)
class CatalogueIn:
    names: tuple[str, ...]
    """The failing steps that this run makes, in order (names of `STEPS`)."""


@dataclass(frozen=True)
class Catalogue:
    ends: tuple[str, ...]
    """One text per step of `CatalogueIn.names`, in order."""


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    failure_catalogue: horsies.DurableFunction[CatalogueIn, Catalogue, Any]
    tasks: dict[str, Any]  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key


def _start(facts: ledger.AttemptFacts, value: StepIn) -> None:
    ledger.record_start(value.name, 'step', facts)


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The text of a step end: COMPLETED, the code of a declared error, or the code of the failed reason."""
    match outcome:
        case horsies.Completed():
            return 'COMPLETED'
        case Flaky() | Late():
            return outcome.__class__.__name__.upper()
        case horsies.NotCompleted(reason=horsies.BuiltInFailure(code=code)):
            return str(code.value)
        case horsies.NotCompleted(reason=horsies.FailedOutcomeReturned() as returned):
            return str(returned.code.value)
        case horsies.NotCompleted(reason=horsies.Cancelled(code=code)):
            return f'CANCELLED {code.value}'
        case horsies.NotCompleted(reason=horsies.DeadlinePassed(code=code)):
            return f'DEADLINE {code.value}'
        case _:
            return f'UNEXPECTED {type(outcome).__name__}'


def _blocking_tasks(execution: horsies.Execution, noop: Any) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    exhaust_retry = horsies.Retry.fixed(max_attempts=EXHAUST_ATTEMPTS, delay=RETRY_DELAY, on=(Flaky,))
    blocked_retry = horsies.Retry.fixed(max_attempts=2, delay=BLOCKED_RETRY_DELAY, on=(Late,))
    other_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(Flaky,))
    too_large_retry = horsies.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY, on=(Flaky, horsies.BuiltInCode.RESULT_TOO_LARGE)
    )

    @horsies.task('dur06_raises', execution=execution, timeout=BODY_TIMEOUT)
    def raises(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        raise ValueError('the body raised')

    @horsies.task('dur06_wrong_type', execution=execution, timeout=BODY_TIMEOUT)
    def wrong_type(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        return horsies.Ok('text, not a Value')  # pyright: ignore[reportReturnType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_unencodable', execution=execution, timeout=BODY_TIMEOUT)
    def unencodable(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        return horsies.Ok(lambda: 1)  # pyright: ignore[reportReturnType, reportArgumentType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_returns_none', execution=execution, timeout=BODY_TIMEOUT)
    def returns_none(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        return None  # pyright: ignore[reportReturnType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_times_out', execution=execution, timeout=STEP_TIMEOUT, retry=other_retry)
    def times_out(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value, Flaky]:
        _start(facts_of(attempt), value)
        time.sleep(OVERRUN.total_seconds())
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_too_large', execution=execution, timeout=BODY_TIMEOUT, retry=too_large_retry)
    def too_large(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[str, Flaky]:
        _start(facts_of(attempt), value)
        return horsies.Ok('x' * OVERSIZE_CHARS)

    @horsies.task('dur06_drops_refusal', execution=execution, timeout=BODY_TIMEOUT)
    def drops_refusal(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        attempt.app.send(noop, StepIn(name='noop'), priority=INVALID_PRIORITY)
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_returns_refusal', execution=execution, timeout=BODY_TIMEOUT)
    def returns_refusal(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        match attempt.app.send(noop, StepIn(name='noop'), priority=INVALID_PRIORITY):
            case horsies.Sent():
                return horsies.Ok(Value(name=value.name))
            case horsies.NotSent() as refused:
                return refused
            case other:
                raise AssertionError(f'unexpected send outcome {other}')

    @horsies.task('dur06_drops_maybe', execution=execution, timeout=BODY_TIMEOUT)
    def drops_maybe(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
        _start(facts_of(attempt), value)
        attempt.app.send(noop, StepIn(name='noop'))
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_exhausts', execution=execution, timeout=BODY_TIMEOUT, retry=exhaust_retry)
    def exhausts(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value, Flaky]:
        _start(facts_of(attempt), value)
        return horsies.Err(Flaky(attempt=attempt.number))

    @horsies.task('dur06_blocked', execution=execution, timeout=BODY_TIMEOUT, retry=blocked_retry)
    def blocked(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value, Late]:
        _start(facts_of(attempt), value)
        return horsies.Err(Late(attempt=attempt.number))

    return {
        'raises': raises, 'wrong_type': wrong_type, 'unencodable': unencodable, 'returns_none': returns_none,
        'times_out': times_out, 'too_large': too_large, 'drops_refusal': drops_refusal,
        'returns_refusal': returns_refusal, 'drops_maybe': drops_maybe, 'exhausts': exhausts, 'blocked_by_deadline': blocked,
    }


def _async_tasks(execution: horsies.Execution, noop: Any) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    exhaust_retry = horsies.Retry.fixed(max_attempts=EXHAUST_ATTEMPTS, delay=RETRY_DELAY, on=(Flaky,))
    blocked_retry = horsies.Retry.fixed(max_attempts=2, delay=BLOCKED_RETRY_DELAY, on=(Late,))
    other_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(Flaky,))
    too_large_retry = horsies.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY, on=(Flaky, horsies.BuiltInCode.RESULT_TOO_LARGE)
    )

    @horsies.task('dur06_raises', execution=execution, timeout=BODY_TIMEOUT)
    async def raises(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        raise ValueError('the body raised')

    @horsies.task('dur06_wrong_type', execution=execution, timeout=BODY_TIMEOUT)
    async def wrong_type(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return horsies.Ok('text, not a Value')  # pyright: ignore[reportReturnType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_unencodable', execution=execution, timeout=BODY_TIMEOUT)
    async def unencodable(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return horsies.Ok(lambda: 1)  # pyright: ignore[reportReturnType, reportArgumentType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_returns_none', execution=execution, timeout=BODY_TIMEOUT)
    async def returns_none(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return None  # pyright: ignore[reportReturnType]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the scenario checks how the worker ends such a run

    @horsies.task('dur06_times_out', execution=execution, timeout=STEP_TIMEOUT, retry=other_retry)
    async def times_out(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value, Flaky]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        await asyncio.sleep(OVERRUN.total_seconds())
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_too_large', execution=execution, timeout=BODY_TIMEOUT, retry=too_large_retry)
    async def too_large(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[str, Flaky]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return horsies.Ok('x' * OVERSIZE_CHARS)

    @horsies.task('dur06_drops_refusal', execution=execution, timeout=BODY_TIMEOUT)
    async def drops_refusal(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        await attempt.app.send(noop, StepIn(name='noop'), priority=INVALID_PRIORITY)
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_returns_refusal', execution=execution, timeout=BODY_TIMEOUT)
    async def returns_refusal(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        match await attempt.app.send(noop, StepIn(name='noop'), priority=INVALID_PRIORITY):
            case horsies.Sent():
                return horsies.Ok(Value(name=value.name))
            case horsies.NotSent() as refused:
                return refused
            case other:
                raise AssertionError(f'unexpected send outcome {other}')

    @horsies.task('dur06_drops_maybe', execution=execution, timeout=BODY_TIMEOUT)
    async def drops_maybe(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        await attempt.app.send(noop, StepIn(name='noop'))
        return horsies.Ok(Value(name=value.name))

    @horsies.task('dur06_exhausts', execution=execution, timeout=BODY_TIMEOUT, retry=exhaust_retry)
    async def exhausts(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value, Flaky]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return horsies.Err(Flaky(attempt=attempt.number))

    @horsies.task('dur06_blocked', execution=execution, timeout=BODY_TIMEOUT, retry=blocked_retry)
    async def blocked(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value, Late]:
        await asyncio.to_thread(_start, facts_of(attempt), value)
        return horsies.Err(Late(attempt=attempt.number))

    return {
        'raises': raises, 'wrong_type': wrong_type, 'unencodable': unencodable, 'returns_none': returns_none,
        'times_out': times_out, 'too_large': too_large, 'drops_refusal': drops_refusal,
        'returns_refusal': returns_refusal, 'drops_maybe': drops_maybe, 'exhausts': exhausts, 'blocked_by_deadline': blocked,
    }


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    if mode.blocking:

        @horsies.task('dur06_noop', execution=execution, timeout=BODY_TIMEOUT)
        def noop(attempt: horsies.Attempt, value: StepIn) -> horsies.TaskResult[Value]:
            return horsies.Ok(Value(name=value.name))

        tasks = _blocking_tasks(execution, noop)
    else:

        @horsies.task('dur06_noop', execution=execution, timeout=BODY_TIMEOUT)
        async def noop(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Value]:
            return horsies.Ok(Value(name=value.name))

        tasks = _async_tasks(execution, noop)
    raises, wrong_type, unencodable = tasks['raises'], tasks['wrong_type'], tasks['unencodable']
    returns_none, times_out, too_large = tasks['returns_none'], tasks['times_out'], tasks['too_large']
    drops_refusal, returns_refusal, drops_maybe = tasks['drops_refusal'], tasks['returns_refusal'], tasks['drops_maybe']
    exhausts, blocked = tasks['exhausts'], tasks['blocked_by_deadline']

    if mode.blocking:

        @horsies.durable_function('dur06_failure_catalogue', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        def failure_catalogue(ctx: horsies.WorkflowContext, value: CatalogueIn) -> horsies.WorkflowResult[Catalogue]:
            ends: list[str] = []
            for name in value.names:
                match name:
                    case 'raises':
                        ends.append(describe(ctx.run_step(raises, StepIn(name='raises'))))
                    case 'wrong_type':
                        ends.append(describe(ctx.run_step(wrong_type, StepIn(name='wrong_type'))))
                    case 'unencodable':
                        ends.append(describe(ctx.run_step(unencodable, StepIn(name='unencodable'))))
                    case 'returns_none':
                        ends.append(describe(ctx.run_step(returns_none, StepIn(name='returns_none'))))
                    case 'times_out':
                        ends.append(describe(ctx.run_step(times_out, StepIn(name='times_out'))))
                    case 'too_large':
                        ends.append(describe(ctx.run_step(too_large, StepIn(name='too_large'))))
                    case 'drops_refusal':
                        ends.append(describe(ctx.run_step(drops_refusal, StepIn(name='drops_refusal'))))
                    case 'returns_refusal':
                        ends.append(describe(ctx.run_step(returns_refusal, StepIn(name='returns_refusal'))))
                    case 'drops_maybe':
                        ends.append(describe(ctx.run_step(drops_maybe, StepIn(name='drops_maybe'))))
                    case 'exhausts':
                        ends.append(describe(ctx.run_step(exhausts, StepIn(name='exhausts'))))
                    case 'blocked_by_deadline':
                        ends.append(
                            describe(
                                ctx.run_step(
                                    blocked, StepIn(name='blocked_by_deadline'),
                                    deadline=horsies.Deadline.every_attempt(BLOCKED_DEADLINE),
                                )
                            )
                        )
                    case unknown:
                        raise AssertionError(f'no such step {unknown}')
            return horsies.Ok(Catalogue(ends=tuple(ends)))

    else:

        @horsies.durable_function('dur06_failure_catalogue', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
        async def failure_catalogue(
            ctx: horsies.AsyncWorkflowContext, value: CatalogueIn
        ) -> horsies.WorkflowResult[Catalogue]:
            ends: list[str] = []
            for name in value.names:
                match name:
                    case 'raises':
                        ends.append(describe(await ctx.run_step(raises, StepIn(name='raises'))))
                    case 'wrong_type':
                        ends.append(describe(await ctx.run_step(wrong_type, StepIn(name='wrong_type'))))
                    case 'unencodable':
                        ends.append(describe(await ctx.run_step(unencodable, StepIn(name='unencodable'))))
                    case 'returns_none':
                        ends.append(describe(await ctx.run_step(returns_none, StepIn(name='returns_none'))))
                    case 'times_out':
                        ends.append(describe(await ctx.run_step(times_out, StepIn(name='times_out'))))
                    case 'too_large':
                        ends.append(describe(await ctx.run_step(too_large, StepIn(name='too_large'))))
                    case 'drops_refusal':
                        ends.append(describe(await ctx.run_step(drops_refusal, StepIn(name='drops_refusal'))))
                    case 'returns_refusal':
                        ends.append(describe(await ctx.run_step(returns_refusal, StepIn(name='returns_refusal'))))
                    case 'drops_maybe':
                        ends.append(describe(await ctx.run_step(drops_maybe, StepIn(name='drops_maybe'))))
                    case 'exhausts':
                        ends.append(describe(await ctx.run_step(exhausts, StepIn(name='exhausts'))))
                    case 'blocked_by_deadline':
                        ends.append(
                            describe(
                                await ctx.run_step(
                                    blocked, StepIn(name='blocked_by_deadline'),
                                    deadline=horsies.Deadline.every_attempt(BLOCKED_DEADLINE),
                                )
                            )
                        )
                    case unknown:
                        raise AssertionError(f'no such step {unknown}')
            return horsies.Ok(Catalogue(ends=tuple(ends)))

    definitions = horsies.Definitions(
        tasks=(noop, raises, wrong_type, unencodable, returns_none, times_out, too_large, drops_refusal,
               returns_refusal, drops_maybe, exhausts, blocked),
        workflows=(failure_catalogue,),
        cluster=horsies.Cluster(stored_value_limit_bytes=STORED_VALUE_LIMIT_BYTES),
    )
    return Program(mode=mode, definitions=definitions, failure_catalogue=failure_catalogue, tasks=tasks)


def _worker(name: str) -> horsies.Worker:
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    return worker_app(program(mode).definitions, _worker(f'dur06-{mode.value}'))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
