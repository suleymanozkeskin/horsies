"""Scenario DUR-07: the wait_all load point.

Durable function `load_point` starts one queued step `member` per member (1,000), waits on all of them with
`wait_all_list`, and returns every member outcome in order. Each member body records its start, waits at the gate
`load_point_hold`, and applies its effect once. A member whose input sets `finish` also waits at the gate
`load_point_finish` after the hold gate: the two-worker kill variant holds all but one member at that second gate
after the first member ended, kills one worker while they wait, and then opens the gate.

The worker has one shared async process with one seat per member, so all 1,000 bodies run at once. Each worker child
polls the gates with one database connection and limits the ledger connections of its bodies with `DB_SLOTS`: the
scenario stays far below the server's 300 connections.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.load_point:app_shared_async`).
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import psycopg

import horsies
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    GATED_BODY_TIMEOUT,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

MEMBER_COUNT: Final = 1_000
"""The member count that the wait_all wake promise names."""
HOLD_GATE: Final = 'load_point_hold'
"""The gate that every member stands at once the run started all of them."""
FINISH_GATE: Final = 'load_point_finish'
"""The second gate of the kill variant: the members other than the first one wait here while the kill lands."""
WAKE_UP_LINGER: Final = timedelta(seconds=2)
"""How long a wake-up of the run keeps its claim after the last member end while members are in flight (the default)."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEGMENT_STEPS: Final = 2_000
"""Steps per segment: 1,000 member steps and the one wait_all step fit in one segment. The default 1,000 would roll
the segment at the wait and add wake-ups that belong to the segment roll, not to the wait."""
SEATS: Final = MEMBER_COUNT
"""Seats of the one shared async process: one per member, so every member runs at once."""
DB_SLOTS: Final = 16
"""Bodies of one worker process that may hold a ledger connection at once. Named after the measured peak connections
of the scenario (see the report); it keeps the load point below the server maximum of 300 connections."""
MEMBER_ATTEMPTS: Final = 3
"""Attempts of a member body: one, plus a retry for each of two possible worker losses."""


@dataclass(frozen=True)
class MemberIn:
    index: int
    finish: bool


@dataclass(frozen=True)
class Member:
    index: int


@dataclass(frozen=True)
class LoadIn:
    members: int
    finish: bool


@dataclass(frozen=True)
class LoadDone:
    count: int
    members: tuple[int, ...]


_gate_events: dict[str, asyncio.Event] = {}
_gate_tasks: dict[str, asyncio.Task[None]] = {}
_gate_errors: dict[str, str] = {}
_slots: asyncio.Semaphore | None = None


def _db_slots() -> asyncio.Semaphore:
    global _slots
    if _slots is None:
        _slots = asyncio.Semaphore(DB_SLOTS)
    return _slots


async def _poll_gate(gate: str, opened: asyncio.Event) -> None:
    url = environment.required_variable(ledger.DATABASE_URL_VARIABLE)
    deadline = time.monotonic() + ledger.GATE_BOUND.total_seconds()
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        while time.monotonic() < deadline:
            cursor = await connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,))
            if await cursor.fetchone() is not None:
                opened.set()
                return
            await asyncio.sleep(ledger.GATE_POLL.total_seconds())
    _gate_errors[gate] = f'the gate {gate} was never opened within {ledger.GATE_BOUND.total_seconds()} s'
    opened.set()


async def _wait_gate(gate: str) -> None:
    opened = _gate_events.get(gate)
    if opened is None:
        opened = asyncio.Event()
        _gate_events[gate] = opened
        # Keep the task referenced while it runs: a garbage-collected task would drop the poll.
        _gate_tasks[gate] = asyncio.create_task(_poll_gate(gate, opened))
    await opened.wait()
    error = _gate_errors.get(gate)
    if error is not None:
        raise RuntimeError(error)


async def _member_body(attempt: horsies.AsyncAttempt, value: MemberIn) -> horsies.TaskResult[Member]:
    facts = facts_of(attempt)
    key = str(value.index)
    async with _db_slots():
        await ledger.record_start_async('member', key, facts)
    await _wait_gate(HOLD_GATE)
    if value.finish:
        await _wait_gate(FINISH_GATE)
    async with _db_slots():
        await ledger.apply_effect_async('member', key, facts)
    return horsies.Ok(Member(index=value.index))


def _setup() -> tuple[horsies.Task[MemberIn, Member, Any], horsies.DurableFunction[LoadIn, LoadDone, Any]]:
    member = horsies.task(
        'dur07_member',
        execution=horsies.Execution.SHARED,
        timeout=GATED_BODY_TIMEOUT,
        retry=horsies.Retry.fixed(max_attempts=MEMBER_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES),
    )(_member_body)

    @horsies.durable_function(
        'dur07_load_point',
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=WORKFLOW_DEADLINE,
        max_steps_per_segment=SEGMENT_STEPS,
    )
    async def load_point(ctx: horsies.AsyncWorkflowContext, value: LoadIn) -> horsies.WorkflowResult[LoadDone]:
        pending = [
            await ctx.start_step(member, MemberIn(index=index, finish=value.finish and index != 0))
            for index in range(value.members)
        ]
        outcomes = await ctx.wait_all_list(pending)
        members: list[int] = []
        for outcome in outcomes:
            if not isinstance(outcome, horsies.Completed):
                return outcome
            found = outcome.value
            if not isinstance(found, Member):
                raise AssertionError(f'member outcome {found!r} is not a Member')
            members.append(found.index)
        return horsies.Ok(LoadDone(count=len(outcomes), members=tuple(members)))

    return member, load_point


_member_task, _load_point = _setup()


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    load_point: horsies.DurableFunction[LoadIn, LoadDone, Any]
    member: horsies.Task[MemberIn, Member, Any]


def program() -> Program:
    return Program(
        definitions=horsies.Definitions(tasks=(_member_task,), workflows=(_load_point,)),
        load_point=_load_point,
        member=_member_task,
    )


def _worker(name: str) -> horsies.Worker:
    return horsies.Worker(
        name,
        shared_async=horsies.SharedAsyncProcesses(
            count=1, seats_per_process=SEATS, max_drain_time=MAX_DRAIN_TIME
        ),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, linger=WAKE_UP_LINGER),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


@functools.cache
def _shared_app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, _worker('dur07-shared-async'))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_shared_async`: the async worker app of the scenario."""
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        return _shared_app()
    raise AttributeError(name)
