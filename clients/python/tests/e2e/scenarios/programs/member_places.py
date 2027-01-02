"""Scenario DUR-03, the places of a per-creating-run limit: which waiting member gets a place, and what wakes the creating run.

The durable function `start_members` starts `MEMBERS` steps of the task `member`, in the order of their numbers, and waits for
all of them. The run limit `dur03_member_places` gives `PLACES` places to the members of one creating run; the others wait.
Each member stands at a gate of its own, `dur03_member:<number>`, so a scenario ends one member at a time.

The worker has a seat for every member, so only the limit holds a member back. The members run on isolated seats and the
wake-ups on shared async seats.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    MAX_DRAIN_TIME,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    facts_of,
    worker_app,
)

LIMIT_NAME: Final = 'dur03_member_places'
PLACES: Final = 3
MEMBERS: Final = 8
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)

LIMIT: Final = perennial.RunLimit(LIMIT_NAME, initial_max_open=PLACES, when_full=perennial.WhenFull.WAIT)


def member_gate(number: int) -> str:
    return f'dur03_member:{number}'


@dataclass(frozen=True)
class MemberIn:
    number: int


@dataclass(frozen=True)
class Member:
    number: int


@dataclass(frozen=True)
class StartIn:
    members: int


@dataclass(frozen=True)
class AllEnded:
    numbers: tuple[int, ...]


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    member: perennial.Task[MemberIn, Member, Never]
    start_members: perennial.DurableFunction[StartIn, AllEnded, Never]


@functools.cache
def program() -> Program:
    @perennial.task(
        'dur03_member', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT, run_limit=LIMIT.per_creating_run()
    )
    async def member(attempt: perennial.AsyncAttempt, value: MemberIn) -> perennial.TaskResult[Member]:
        await ledger.record_start_async('member', str(value.number), facts_of(attempt))
        closed = await ledger.wait_gate_async(member_gate(value.number))
        if closed is not None:
            raise RuntimeError(f'member {value.number}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('member', str(value.number), facts_of(attempt))
        return perennial.Ok(Member(number=value.number))

    @perennial.durable_function(
        'dur03_start_members', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE)
    )
    async def start_members(ctx: perennial.AsyncWorkflowContext, value: StartIn) -> perennial.WorkflowResult[AllEnded]:
        members = [await ctx.start_step(member, MemberIn(number=number)) for number in range(1, value.members + 1)]
        numbers: list[int] = []
        for outcome in await ctx.wait_all_list(members):
            match outcome:
                case perennial.Completed(done):
                    numbers.append(done.number)
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(AllEnded(numbers=tuple(numbers)))

    return Program(
        definitions=perennial.Definitions(tasks=(member,), workflows=(start_members,)),
        member=member, start_members=start_members,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_seat_for_every_member':
            worker = perennial.Worker(
                'dur03-seat-for-every-member',
                isolated=perennial.IsolatedProcesses(count=MEMBERS),
                shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=2, max_drain_time=MAX_DRAIN_TIME),
                workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
                shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
            )
            return worker_app(program().definitions, worker)
        case _:
            raise AttributeError(name)
