"""Scenario CMP-02: a wait whose members are runs that wait themselves.

The durable function `gather_crews` starts one child `gather_crew` for each crew and waits for all of them. `gather_crew`
starts one step `work` for each worker of its crew and waits for all of them. The body of `work` stands at the gate of
its crew, so the test decides when the members of each inner wait end.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.nested_waits:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKERS_PER_CREW: Final = 2
"""The members of the wait of a crew: the fewest with a first and a last end."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
"""Far above the scenario: no run ends at its deadline."""
ISOLATED_PROCESSES: Final = 1
"""The smallest count of the worker profile: no work of the program is isolated."""
SEATS_PER_SHARED_PROCESS: Final = 8
"""Room for the four `work` bodies at their gates and for the wake-ups of the parent and of its two child runs."""


@dataclass(frozen=True)
class Crews:
    names: tuple[str, ...]


@dataclass(frozen=True)
class Crew:
    name: str


@dataclass(frozen=True)
class Shift:
    crew: str
    number: int


@dataclass(frozen=True)
class Worked:
    crew: str
    number: int


@dataclass(frozen=True)
class CrewDone:
    name: str
    workers: tuple[int, ...]


@dataclass(frozen=True)
class CrewsDone:
    crews: tuple[CrewDone, ...]


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    work: perennial.Task[Shift, Worked, Any]
    gather_crew: perennial.DurableFunction[Crew, CrewDone, Any]
    gather_crews: perennial.DurableFunction[Crews, CrewsDone, Any]


def crew_gate(crew: str) -> str:
    return f'crew:{crew}'


def shift_key(crew: str, number: int) -> str:
    return f'{crew}:{number}'


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('cmp02_work', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def work(attempt: perennial.AsyncAttempt, value: Shift) -> perennial.TaskResult[Worked]:
        key = shift_key(value.crew, value.number)
        await ledger.record_start_async('work', key, facts_of(attempt))
        closed = await ledger.wait_gate_async(crew_gate(value.crew))
        if closed is not None:
            raise RuntimeError(f'work {key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('work', key, facts_of(attempt))
        return perennial.Ok(Worked(crew=value.crew, number=value.number))

    @perennial.durable_function('cmp02_gather_crew', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def gather_crew(ctx: perennial.AsyncWorkflowContext, value: Crew) -> perennial.WorkflowResult[CrewDone]:
        shifts = [await ctx.start_step(work, Shift(crew=value.name, number=number)) for number in range(WORKERS_PER_CREW)]
        workers: list[int] = []
        for outcome in await ctx.wait_all_list(shifts):
            match outcome:
                case perennial.Completed(worked):
                    workers.append(worked.number)
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(CrewDone(name=value.name, workers=tuple(workers)))

    @perennial.durable_function('cmp02_gather_crews', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def gather_crews(ctx: perennial.AsyncWorkflowContext, value: Crews) -> perennial.WorkflowResult[CrewsDone]:
        children = [
            await ctx.start_child(gather_crew, Crew(name=name), when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
            for name in value.names
        ]
        crews: list[CrewDone] = []
        for outcome in await ctx.wait_all_list(children):
            match outcome:
                case perennial.Completed(crew):
                    crews.append(crew)
                case perennial.NotCompleted() as failure:
                    return failure
        return perennial.Ok(CrewsDone(crews=tuple(crews)))

    definitions = perennial.Definitions(tasks=(work,), workflows=(gather_crew, gather_crews))
    return Program(definitions=definitions, work=work, gather_crew=gather_crew, gather_crews=gather_crews)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        worker = mixed_worker('cmp02-nested-waits', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
