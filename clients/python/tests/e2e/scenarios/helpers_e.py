# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared pieces of the scenarios CMP-02, CMP-04, CMP-05, CMP-06, CMP-08 and CMP-09 (group e).

Program side: `sync_task` makes a task from one sync core for any seat mode (a `def` body on a thread seat, an `async
def` body that runs the core on a worker thread of the body otherwise), so a core is written once per task. Test side:
reads and waits of child runs that these scenarios share. New file: it changes no shared helper.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Final, Never, overload

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    BODY_TIMEOUT,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
)

STEP_BOUND: Final = timedelta(seconds=60)
"""How long a gated step, a node or a state change may take to show on a loaded machine (as the other scenario files)."""

DATABASE_STEP_CONNECTIONS: Final = 2
"""Connections per shared child process for database steps (a shared group refuses a database step without them)."""

type Core[In, T, E: perennial.Error] = Callable[[ledger.AttemptFacts, In], perennial.TaskResult[T, E]]
"""The sync body of a task: the facts of the attempt and the input give the task result."""


@overload
def sync_task[In, T](
    name: str,
    mode: Mode,
    core: Core[In, T, Never],
    *,
    input_type: type[In],
    ok_type: type[T],
    error_type: None = None,
    retry: perennial.Retry | None = None,
    timeout: timedelta = BODY_TIMEOUT,
    shared: bool = False,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
) -> perennial.Task[In, T, Never]: ...


@overload
def sync_task[In, T, E: perennial.Error](
    name: str,
    mode: Mode,
    core: Core[In, T, E],
    *,
    input_type: type[In],
    ok_type: type[T],
    error_type: type[E],
    retry: perennial.Retry | None = None,
    timeout: timedelta = BODY_TIMEOUT,
    shared: bool = False,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
) -> perennial.Task[In, T, E]: ...


def sync_task[In, T, E: perennial.Error](
    name: str,
    mode: Mode,
    core: Core[In, T, E],
    *,
    input_type: type[In],
    ok_type: type[T],
    error_type: type[E] | None = None,
    retry: perennial.Retry | None = None,
    timeout: timedelta = BODY_TIMEOUT,
    shared: bool = False,
    published: tuple[perennial.AnyPublishedValue, ...] = (),
) -> perennial.Task[In, T, E]:
    """The task `name` whose body is `core`. A thread seat runs `core` directly; every other seat kind runs it on a
    worker thread of the body (the ledger blocks). `shared=True` declares it on a shared seat whatever the mode (an
    inline step is never isolated)."""
    # SAFETY: the result type is a Python type expression that the body annotation takes at run time; it is built from `ok_type` and `error_type`
    result_type: object = perennial.TaskResult[ok_type] if error_type is None else perennial.TaskResult[ok_type, error_type]
    execution = perennial.Execution.SHARED if shared else mode.execution
    policy = retry if retry is not None else perennial.Retry.none()
    if mode.blocking:

        def blocking_body(attempt: perennial.Attempt, value: In) -> perennial.TaskResult[T, E]:
            return core(facts_of(attempt), value)

        blocking_body.__annotations__ = {'attempt': perennial.Attempt, 'value': input_type, 'return': result_type}
        return perennial.task(name, execution=execution, timeout=timeout, retry=policy, published=published)(blocking_body)

    async def async_body(attempt: perennial.AsyncAttempt, value: In) -> perennial.TaskResult[T, E]:
        return await asyncio.to_thread(core, facts_of(attempt), value)

    async_body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': input_type, 'return': result_type}
    return perennial.task(name, execution=execution, timeout=timeout, retry=policy, published=published)(async_body)


def effect_core[In, T](
    body: str, key_of: Callable[[In], str], result_of: Callable[[In], T], *, gate: str | None = None
) -> Core[In, T, Never]:
    """A core that records its start under `body`, waits at `gate` when it has one, applies the effect `body` under the
    business key `key_of(value)`, and returns `Ok(result_of(value))`."""

    def core(facts: ledger.AttemptFacts, value: In) -> perennial.TaskResult[T, Never]:
        key = key_of(value)
        ledger.record_start(body, key, facts)
        if gate is not None:
            closed = ledger.wait_gate(gate)
            if closed is not None:
                raise RuntimeError(f'{body} {key}: the gate {closed.gate} was never opened')
        ledger.apply_effect(body, key, facts)
        return perennial.Ok(result_of(value))

    return core


GATED_TIMEOUT: Final = GATED_BODY_TIMEOUT
"""The timeout of a body that waits at a gate (re-exported: above the gate bound)."""


def database_step_worker(name: str, *, isolated: int, shared_seats: int, linger: timedelta | None = None) -> perennial.Worker:
    """A worker with the three child groups; the shared groups hold connections for database steps."""
    policy = (
        perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT)
        if linger is None
        else perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, linger=linger)
    )
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=isolated),
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=shared_seats, max_drain_time=MAX_DRAIN_TIME,
            database_step_connections=DATABASE_STEP_CONNECTIONS,
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=shared_seats, max_drain_time=MAX_DRAIN_TIME,
            database_step_connections=DATABASE_STEP_CONNECTIONS,
        ),
        workflows=policy,
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


# --- Test side


@overload
async def child_run[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.Task[In, T, E], *, what: str
) -> perennial.TaskRunRef[In, T, E]: ...


@overload
async def child_run[In, T, E](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.DurableFunction[In, T, E], *, what: str
) -> perennial.DurableRunRef[In, T, E]: ...


@overload
async def child_run[In, T](
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.Graph[In, T], *, what: str
) -> perennial.GraphRunRef[In, T]: ...


@overload
async def child_run(
    app: perennial.AsyncPerennial, parent: perennial.AnyWorkflowRunRef, step: int | str, definition: perennial.AnyWorkflow, *, what: str
) -> perennial.AnyWorkflowRunRef: ...


async def child_run(
    app: perennial.AsyncPerennial,
    parent: perennial.AnyWorkflowRunRef,
    step: int | str,
    definition: Any,  # SAFETY: the overloads of child_run tie the definition kind to the returned ref; this implementation runs the step read for whichever definition kind the caller gives
    *,
    what: str,
) -> perennial.AnyTaskRunRef | perennial.AnyWorkflowRunRef:
    """The ref of the run that step or node `step` of `parent` made, once it made it."""

    async def read() -> perennial.TaskRunId | perennial.WorkflowRunId | None:
        return await inv.step_run_id(app, parent, step, definition)

    return inv.ref_of_definition(definition, await wait_until(read, bound=STEP_BOUND, what=what))


async def wait_body_keys(url: str, body: str, keys: set[str], *, count: int = 1) -> None:
    """Wait until the body `body` has started `count` times for every key in `keys`."""

    async def read() -> bool | None:
        started: dict[str, int] = {}
        for start in ledger.body_starts(url, body):
            started[start.key] = started.get(start.key, 0) + 1
        return True if all(started.get(key, 0) >= count for key in keys) else None

    try:
        await wait_until(read, bound=STEP_BOUND, what=f'{count} start(s) of {body} for {sorted(keys)}')
    except AssertionError as error:
        seen = [(s.body, s.key) for s in ledger.body_starts(url)]
        raise AssertionError(f'{error}; the ledger holds the starts {seen}') from error


async def wait_effect_keys(url: str, effect: str, keys: set[str]) -> None:
    async def read() -> bool | None:
        applied = {e.key for e in ledger.effects(url) if e.effect == effect}
        return True if keys <= applied else None

    await wait_until(read, bound=STEP_BOUND, what=f'the effect {effect} for {sorted(keys)}')


def open_gate_for(url: str, gate: str) -> None:
    ledger.open_gate(url, gate)
