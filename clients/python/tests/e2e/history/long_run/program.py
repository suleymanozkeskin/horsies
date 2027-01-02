"""The program of a long run: four tasks that apply a fenced effect, and a flow with steps, an inline step and signals.

Every body records its start in the ledger, works for the time its input names, and applies the fenced effect of its key
(`scenarios.ledger`), with the body's name as the name of the effect. So the history has, for each attempt, its start,
its token and its effect.

A worker process reads two URLs: `DATABASE_URL`, the direct URL of the run's database, for the ledger (the outside system
of the bodies, which has no faults in this version), and `HISTORY_ENGINE_URL`, the URL of the fault proxy of this worker,
for the engine. The locators of the four workers are the names of `WORKER_LOCATORS`.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests import environment
from tests.e2e.history.form import TaskPolicy
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
)

ENGINE_URL_VARIABLE: Final = 'HISTORY_ENGINE_URL'
"""The variable that names the engine URL of a worker process: its fault proxy."""

SHARED_TASK: Final = 'hc_effect_shared'
ISOLATED_TASK: Final = 'hc_effect_isolated'
THREAD_TASK: Final = 'hc_effect_thread'
ONCE_TASK: Final = 'hc_effect_once'
INLINE_TASK: Final = 'hc_inline'
FLOW: Final = 'hc_flow'
SIGNAL: Final = 'hc_signal'

RETRIED_ATTEMPTS: Final = 4
"""The attempts of a task that retries a loss. Engine tuning: more attempts let a run live through more faults before it
ends `NotCompleted`; a run ends either way, and the checker's allowance counts the lost attempts, so no rule changes."""

WAIT_WINDOW: Final = timedelta(seconds=20)
"""How long the flow waits for each signal. Engine tuning: a longer window takes more signals and keeps flows open
longer; every flow still ends, and the settle bound (`bounds.settle_bound`) counts the window."""

SIGNAL_BUFFER: Final = 4
"""The `buffer_limit` of the signal: the most signals that wait for a flow. Engine tuning: past it a signal is refused
with `SignalBufferFull`, an answer that the checker reads as refused."""

INLINE_TIMEOUT: Final = timedelta(seconds=30)
"""The timeout of the inline step. An inline step's timeout must be below the wake-up time limit of the worker (60 s by
default; the check `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`); its body does two ledger writes."""

PARENT_POOL: Final = 8
"""The pool of the parent process of a worker. Engine tuning: it bounds the connections that a worker takes on the
shared server (`bounds.CONNECTIONS_SHARE`); a smaller pool makes claims and ends wait for a connection."""


@dataclass(frozen=True)
class EffectIn:
    key: str
    work_ms: int


@dataclass(frozen=True)
class EffectDone:
    key: str


@dataclass(frozen=True)
class FlowIn:
    label: str
    steps: int
    signals: int
    work_ms: int


@dataclass(frozen=True)
class FlowOut:
    label: str
    steps_completed: tuple[str, ...]
    signals_consumed: tuple[str, ...]


@perennial.signal(SIGNAL, buffer_limit=SIGNAL_BUFFER, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class HcSignal(perennial.Signal):
    signal_id: str


def retry_of(policy: TaskPolicy) -> perennial.Retry:
    """The retry of a task from its recorded policy: the one source of both."""
    if policy.max_attempts == 1:
        return perennial.Retry.none()
    codes = tuple(perennial.BuiltInCode(code) for code in policy.retried_codes)
    return perennial.Retry.fixed(max_attempts=policy.max_attempts, delay=RETRY_DELAY, on=codes)


LOSS_RETRIED: Final = tuple(code.value for code in LOSS_CODES)
POLICIES: Final[tuple[TaskPolicy, ...]] = (
    TaskPolicy(SHARED_TASK, RETRIED_ATTEMPTS, LOSS_RETRIED),
    TaskPolicy(ISOLATED_TASK, RETRIED_ATTEMPTS, LOSS_RETRIED),
    TaskPolicy(THREAD_TASK, RETRIED_ATTEMPTS, LOSS_RETRIED),
    TaskPolicy(ONCE_TASK, 1, ()),
    TaskPolicy(INLINE_TASK, RETRIED_ATTEMPTS, LOSS_RETRIED),
)
"""The retry policy of each task, as the history records it (`TaskPolicy`)."""

POLICY_OF: Final[dict[str, TaskPolicy]] = {policy.task_name: policy for policy in POLICIES}


async def _effect(name: str, attempt: perennial.AsyncAttempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
    facts = facts_of(attempt)
    await ledger.record_start_async(name, value.key, facts, task_run_id=attempt.run_id.to_text())
    await asyncio.sleep(value.work_ms / 1000)
    await ledger.apply_effect_async(name, value.key, facts)
    return perennial.Ok(EffectDone(key=value.key))


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    shared: perennial.Task[EffectIn, EffectDone, Never]
    isolated: perennial.Task[EffectIn, EffectDone, Never]
    thread: perennial.Task[EffectIn, EffectDone, Never]
    once: perennial.Task[EffectIn, EffectDone, Never]
    flow: perennial.DurableFunction[FlowIn, FlowOut, Never]


def _tasks() -> tuple[perennial.Task[EffectIn, EffectDone, Never], ...]:
    @perennial.task(SHARED_TASK, execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=retry_of(POLICY_OF[SHARED_TASK]))
    async def shared(attempt: perennial.AsyncAttempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
        return await _effect(SHARED_TASK, attempt, value)

    @perennial.task(ISOLATED_TASK, execution=perennial.Execution.ISOLATED, timeout=BODY_TIMEOUT, retry=retry_of(POLICY_OF[ISOLATED_TASK]))
    async def isolated(attempt: perennial.AsyncAttempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
        return await _effect(ISOLATED_TASK, attempt, value)

    @perennial.task(THREAD_TASK, execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=retry_of(POLICY_OF[THREAD_TASK]))
    def thread(attempt: perennial.Attempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
        facts = facts_of(attempt)
        ledger.record_start(THREAD_TASK, value.key, facts, task_run_id=attempt.run_id.to_text())
        time.sleep(value.work_ms / 1000)
        ledger.apply_effect(THREAD_TASK, value.key, facts)
        return perennial.Ok(EffectDone(key=value.key))

    @perennial.task(ONCE_TASK, execution=perennial.Execution.SHARED, timeout=BODY_TIMEOUT, retry=retry_of(POLICY_OF[ONCE_TASK]))
    async def once(attempt: perennial.AsyncAttempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
        return await _effect(ONCE_TASK, attempt, value)

    @perennial.task(INLINE_TASK, execution=perennial.Execution.SHARED, timeout=INLINE_TIMEOUT, retry=retry_of(POLICY_OF[INLINE_TASK]))
    async def inline(attempt: perennial.AsyncAttempt, value: EffectIn) -> perennial.TaskResult[EffectDone]:
        return await _effect(INLINE_TASK, attempt, value)

    return shared, isolated, thread, once, inline


def _flow(shared: perennial.Task[EffectIn, EffectDone, Never], inline: perennial.Task[EffectIn, EffectDone, Never]) -> perennial.DurableFunction[FlowIn, FlowOut, Never]:
    @perennial.durable_function(
        FLOW, version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE,
        signals=(HcSignal,), other_targets=(shared, inline),
    )
    async def flow(ctx: perennial.AsyncWorkflowContext, value: FlowIn) -> perennial.WorkflowResult[FlowOut]:
        pending = [
            await ctx.start_step(shared, EffectIn(key=f'{value.label}:s{number}', work_ms=value.work_ms))
            for number in range(1, value.steps + 1)
        ]
        completed: list[str] = []
        match await ctx.run_inline_step(inline, EffectIn(key=f'{value.label}:inline', work_ms=0)):
            case perennial.Completed(EffectDone(key=key)):
                completed.append(key)
            case perennial.NotCompleted():
                pass
        consumed: list[str] = []
        for _ in range(value.signals):
            match await ctx.wait(HcSignal.arrival(match_key=value.label), until=WAIT_WINDOW):
                case perennial.SignalReceived(payload=HcSignal(signal_id=signal_id)):
                    consumed.append(signal_id)
                case perennial.TimeReached():
                    break
        for outcome in await ctx.wait_all_list(pending):
            match outcome:
                case perennial.Completed(EffectDone(key=key)):
                    completed.append(key)
                case perennial.NotCompleted():
                    pass
        return perennial.Ok(FlowOut(label=value.label, steps_completed=tuple(completed), signals_consumed=tuple(consumed)))

    return flow


@functools.cache
def program() -> Program:
    shared, isolated, thread, once, inline = _tasks()
    flow = _flow(shared, inline)
    definitions = perennial.Definitions(tasks=(shared, isolated, thread, once, inline), workflows=(flow,))
    return Program(definitions, shared, isolated, thread, once, flow)


def _worker(name: str, *, isolated: int | None, shared_async: int | None, shared_thread: int | None) -> perennial.Worker:
    return perennial.Worker(
        name,
        isolated=None if isolated is None else perennial.IsolatedProcesses(count=isolated),
        shared_async=None if shared_async is None else perennial.SharedAsyncProcesses(
            count=1, seats_per_process=shared_async, max_drain_time=MAX_DRAIN_TIME,
        ),
        shared_thread=None if shared_thread is None else perennial.SharedThreadProcesses(
            count=1, seats_per_process=shared_thread, max_drain_time=MAX_DRAIN_TIME,
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


WORKER_KINDS: Final[dict[str, perennial.Worker]] = {
    'app_mixed': _worker('hc-mixed', isolated=2, shared_async=3, shared_thread=2),
    'app_isolated': _worker('hc-isolated', isolated=3, shared_async=None, shared_thread=None),
    'app_shared': _worker('hc-shared', isolated=1, shared_async=4, shared_thread=1),
}
"""The worker kinds of a long run: all three groups, isolated children only, and mostly shared async seats. Every kind
serves every task mode of the program (the check `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`; an isolated child serves each
mode). Engine tuning: the seat counts set how much work runs at once, not what a rule allows."""

WORKER_LOCATORS: Final[tuple[tuple[str, str], ...]] = (
    ('mixed1', f'{__name__}:app_mixed'),
    ('mixed2', f'{__name__}:app_mixed'),
    ('isolated', f'{__name__}:app_isolated'),
    ('shared', f'{__name__}:app_shared'),
)
"""The four workers of a long run: the name of each and its locator."""


def __getattr__(name: str) -> perennial.AsyncPerennial:
    worker = WORKER_KINDS.get(name)
    if worker is None:
        raise AttributeError(name)
    created = perennial.AsyncPerennial.create(
        program().definitions,
        database=perennial.Database(url=environment.required_variable(ENGINE_URL_VARIABLE), pool_size=PARENT_POOL),
        worker=worker,
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
