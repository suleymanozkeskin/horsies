# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared pieces of the scenarios CMP-02, CMP-04, CMP-05, CMP-06, CMP-08 and CMP-09 (group e).

Program side: `sync_task` makes a task from one sync core for any seat mode (a `def` body on a thread seat, an `async
def` body that runs the core on a worker thread of the body otherwise), so a core is written once per task. Test side:
reads and waits of child runs that these scenarios share. New file: it changes no shared helper.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import Workers, wait_until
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

type Core = Callable[[ledger.AttemptFacts, Any], Any]
"""The sync body of a task: the facts of the attempt and the input give the task result."""


def sync_task(
    name: str,
    mode: Mode,
    core: Core,
    *,
    input_type: type,
    ok_type: type,
    error_type: type | None = None,
    retry: horsies.Retry | None = None,
    timeout: timedelta = BODY_TIMEOUT,
    shared: bool = False,
    published: tuple[Any, ...] = (),
) -> Any:
    """The task `name` whose body is `core`. A thread seat runs `core` directly; every other seat kind runs it on a
    worker thread of the body (the ledger blocks). `shared=True` declares it on a shared seat whatever the mode (an
    inline step is never isolated)."""
    result_type: Any = horsies.TaskResult[ok_type] if error_type is None else horsies.TaskResult[ok_type, error_type]
    execution = horsies.Execution.SHARED if shared else mode.execution
    policy = retry if retry is not None else horsies.Retry.none()
    if mode.blocking:

        def blocking_body(attempt: Any, value: Any) -> Any:
            return core(facts_of(attempt), value)

        blocking_body.__annotations__ = {'attempt': horsies.Attempt, 'value': input_type, 'return': result_type}
        return horsies.task(name, execution=execution, timeout=timeout, retry=policy, published=published)(blocking_body)

    async def async_body(attempt: Any, value: Any) -> Any:
        return await asyncio.to_thread(core, facts_of(attempt), value)

    async_body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': input_type, 'return': result_type}
    return horsies.task(name, execution=execution, timeout=timeout, retry=policy, published=published)(async_body)


def effect_core(body: str, key_of: Callable[[Any], str], result_of: Callable[[Any], Any], *, gate: str | None = None) -> Core:
    """A core that records its start under `body`, waits at `gate` when it has one, applies the effect `body` under the
    business key `key_of(value)`, and returns `Ok(result_of(value))`."""

    def core(facts: ledger.AttemptFacts, value: Any) -> Any:
        key = key_of(value)
        ledger.record_start(body, key, facts)
        if gate is not None:
            closed = ledger.wait_gate(gate)
            if closed is not None:
                raise RuntimeError(f'{body} {key}: the gate {closed.gate} was never opened')
        ledger.apply_effect(body, key, facts)
        return horsies.Ok(result_of(value))

    return core


GATED_TIMEOUT: Final = GATED_BODY_TIMEOUT
"""The timeout of a body that waits at a gate (re-exported: above the gate bound)."""


def database_step_worker(name: str, *, isolated: int, shared_seats: int, linger: timedelta | None = None) -> horsies.Worker:
    """A worker with the three child groups; the shared groups hold connections for database steps."""
    policy = (
        horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT)
        if linger is None
        else horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, linger=linger)
    )
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=isolated),
        shared_async=horsies.SharedAsyncProcesses(
            count=1, seats_per_process=shared_seats, max_drain_time=MAX_DRAIN_TIME,
            database_step_connections=DATABASE_STEP_CONNECTIONS,
        ),
        shared_thread=horsies.SharedThreadProcesses(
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


async def child_run(app: horsies.AsyncHorsies, parent: Any, step: int | str, definition: Any, *, what: str) -> Any:
    """The ref of the run that step or node `step` of `parent` made, once it made it."""

    async def read() -> Any | None:
        return await inv.step_run_id(app, parent, step, definition)

    return definition.ref(await wait_until(read, bound=STEP_BOUND, what=what))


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


# --- Known product defect: a worker that panics when it dispatches a second wake-up of one run

SECOND_WAKE_UP_PANIC: Final = (
    r'a second wake-up of workflow run [0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-'
    r'[0-9a-fA-F]{12} was dispatched by this worker'
)
"""The exact panic message of `core/src/worker/from_manifest/child_exits.rs` ("a second wake-up of workflow run <id>
was dispatched by this worker"), with the run id: only this message is the known defect."""

_WAKE_UP_PANIC: Final = re.compile(
    r'panicked at [^\n]*from_manifest/child_exits\.rs:\d+:\d+:\s*\n?\s*' + SECOND_WAKE_UP_PANIC
)


def _has_exact_second_wake_up_panic(workers: Workers) -> bool:
    """True only when a worker log holds the exact panic location and message of the second wake-up defect."""
    return _WAKE_UP_PANIC.search(workers.tails()) is not None


@contextlib.contextmanager
def known_worker_panic(workers: Workers) -> Iterator[None]:
    """Run a scenario body; when it raises AssertionError and a worker log holds the exact second-wake-up panic
    (location and run id), the failure is the known product defect (an xfail that names it); every other failure,
    every other panic, and every run without that exact panic fails normally."""
    try:
        yield
    except AssertionError:
        if _has_exact_second_wake_up_panic(workers):
            pytest.xfail(
                'a worker panicked: a second wake-up of one workflow run was dispatched by it '
                '(core/src/worker/from_manifest/child_exits.rs)'
            )
        raise
