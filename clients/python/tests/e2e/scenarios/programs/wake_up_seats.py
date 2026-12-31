"""Scenario MOD-05, the seat of a wake-up: durable functions that tell where their code runs.

- `tell_seats_<mode>`, one for each seat mode, records the seat of its code, sleeps past its linger, and records the seat of
  the next wake-up.
- `block_a_seat` is a `def` durable function on shared seats. It records the seat of its code and runs the inline step
  `stand_still`, which blocks its thread at the gate `wake_up_seats_stand_still`.

The worker `app_mixed` has children of the three modes: `ISOLATED_CHILDREN` isolated ones, one shared async one and one shared
thread one, each shared one with `SHARED_SEATS` seats.
"""

from __future__ import annotations

import asyncio
import functools
import os
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final, Never

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    MAX_DRAIN_TIME,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    facts_of,
    worker_app,
)

ISOLATED_CHILDREN: Final = 2
SHARED_SEATS: Final = 2
CHILDREN: Final = ISOLATED_CHILDREN + 2
"""The child processes of the worker: the isolated ones, the shared async one and the shared thread one."""
STAND_STILL_GATE: Final = 'wake_up_seats_stand_still'
STAND_STILL_TIMEOUT: Final = timedelta(minutes=4)
"""Far above the time that a scenario keeps the threads blocked: the two scenarios of this program take 24 s together (Python
client, 16 cores, three test processes at once)."""
WAKE_UP_TIME_LIMIT: Final = timedelta(minutes=5)
"""Above `STAND_STILL_TIMEOUT`: the check asks it of every inline step (INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT)."""
SLEEP: Final = timedelta(seconds=1)
"""A sleep suspends the wake-up; the end of the sleep begins the next one."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)


@dataclass(frozen=True)
class SeatIn:
    key: str


class LoopOfThread(Enum):
    """Whether an asyncio event loop runs in a thread."""

    RUNS = 'RUNS'
    NO_LOOP = 'NO_LOOP'


@dataclass(frozen=True)
class Seat:
    """The process and the thread that ran code of a durable function."""

    pid: int
    thread: int
    """The identity of the thread in its process (`threading.get_ident`)."""
    loop: LoopOfThread


@dataclass(frozen=True)
class SeatsOfWakeUps:
    """The seat of each of the two wake-ups of a run."""

    first: Seat
    second: Seat


@dataclass(frozen=True)
class Stood:
    key: str


def loop_of_this_thread() -> LoopOfThread:
    """Whether an event loop runs in the thread of the caller. `asyncio.get_running_loop` answers a thread with no loop by a
    `RuntimeError`; asyncio has no other public question for it."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return LoopOfThread.NO_LOOP
    return LoopOfThread.RUNS


def seat_here() -> Seat:
    """The seat of the caller."""
    return Seat(pid=os.getpid(), thread=threading.get_ident(), loop=loop_of_this_thread())


def _recorded(outcome: perennial.Ok[Seat] | perennial.Err[perennial.InvalidCall[perennial.sets.RecordedValueInvalid]]) -> Seat:
    match outcome:
        case perennial.Ok(seat):
            return seat
        case perennial.Err() as refused:
            raise AssertionError(f'the seat was not recorded: {refused}')


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    tell_seats: Mapping[Mode, perennial.DurableFunction[SeatIn, SeatsOfWakeUps, Never]]
    block_a_seat: perennial.DurableFunction[SeatIn, Seat, Never]
    stand_still: perennial.Task[SeatIn, Stood, Never]


def _tell_seats(mode: Mode) -> perennial.DurableFunction[SeatIn, SeatsOfWakeUps, Never]:
    name = f'wake_up_seats_tell_{mode.value}'
    if mode.blocking:

        @perennial.durable_function(name, version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def tell_blocking(ctx: perennial.WorkflowContext, value: SeatIn) -> perennial.WorkflowResult[SeatsOfWakeUps]:
            first = _recorded(ctx.record(seat_here))
            ctx.sleep(SLEEP)
            return perennial.Ok(SeatsOfWakeUps(first=first, second=_recorded(ctx.record(seat_here))))

        return tell_blocking

    @perennial.durable_function(name, version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def tell_async(ctx: perennial.AsyncWorkflowContext, value: SeatIn) -> perennial.WorkflowResult[SeatsOfWakeUps]:
        first = _recorded(await ctx.record(seat_here))
        await ctx.sleep(SLEEP)
        return perennial.Ok(SeatsOfWakeUps(first=first, second=_recorded(await ctx.record(seat_here))))

    return tell_async


@functools.cache
def program() -> Program:
    tell_seats = {mode: _tell_seats(mode) for mode in Mode}

    @perennial.task('wake_up_seats_stand_still', execution=perennial.Execution.SHARED, timeout=STAND_STILL_TIMEOUT)
    def stand_still(attempt: perennial.Attempt, value: SeatIn) -> perennial.TaskResult[Stood]:
        ledger.record_start('stand_still', value.key, facts_of(attempt))
        closed = ledger.wait_gate(STAND_STILL_GATE)
        if closed is not None:
            raise RuntimeError(f'stand_still {value.key}: the gate {closed.gate} was never opened')
        ledger.apply_effect('stand_still', value.key, facts_of(attempt))
        return perennial.Ok(Stood(key=value.key))

    @perennial.durable_function(
        'wake_up_seats_block_a_seat', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    def block_a_seat(ctx: perennial.WorkflowContext, value: SeatIn) -> perennial.WorkflowResult[Seat]:
        seat = _recorded(ctx.record(seat_here))
        match ctx.run_inline_step(stand_still, value):
            case perennial.Completed():
                return perennial.Ok(seat)
            case perennial.NotCompleted() as failure:
                return failure

    return Program(
        definitions=perennial.Definitions(tasks=(stand_still,), workflows=(*tell_seats.values(), block_a_seat)),
        tell_seats=tell_seats, block_a_seat=block_a_seat, stand_still=stand_still,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_mixed':
            worker = perennial.Worker(
                'wake-up-seats-mixed',
                isolated=perennial.IsolatedProcesses(count=ISOLATED_CHILDREN),
                shared_async=perennial.SharedAsyncProcesses(
                    count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
                ),
                shared_thread=perennial.SharedThreadProcesses(
                    count=1, seats_per_process=SHARED_SEATS, max_drain_time=MAX_DRAIN_TIME
                ),
                workflows=perennial.WorkflowPolicy(
                    wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=WAKE_UP_TIME_LIMIT
                ),
                shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
            )
            return worker_app(program().definitions, worker)
        case _:
            raise AttributeError(name)
