# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MOD-05: worker topologies.

One program with a family per seat mode: a task, a durable function that runs the task as a step, and a graph with the
task as its only node. `Job.hold` makes a task body stand at the gate `topology-hold` until the harness opens it (so a
seat stays busy); without it the body returns at once.

Three workers serve the program, each with its own child groups (the worker apps below):
- `isolated_only`: isolated children only; it runs every family (isolated seats serve the shared routes);
- `shared_only`: shared async and shared thread children only, and the definitions of the two shared families only (a
  profile without a seat for a mode refuses the definitions that need it, so this worker is built from the shared
  definitions); the isolated family waits on a route that no live worker serves;
- `mixed`: one isolated child, one shared async child with one seat, one shared thread child with one seat; all families.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, Mode, facts_of, worker_app
from tests.e2e.scenarios.programs.seats import SharedSeats, build_worker

HOLD_GATE: Final = 'topology-hold'
WAKE_UP_CRASH_LIMIT: Final = 3
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_ONLY_CHILDREN: Final = 4
"""Isolated children of the isolated-only worker: a task, a wake-up and a node run at the same time at most."""
SHARED_ONLY_SEATS: Final = 4
MIXED_SEATS_OF_EACH_MODE: Final = 1
"""The mixed worker has one seat of each mode: its claims for a mode may not exceed this."""


@dataclass(frozen=True)
class Job:
    key: str
    hold: bool


@dataclass(frozen=True)
class Done:
    key: str


@dataclass(frozen=True)
class Family:
    """The definitions of one seat mode."""

    mode: Mode
    task: perennial.Task[Job, Done, None]
    durable: perennial.DurableFunction[Job, Done, None]
    graph: perennial.Graph[Job, Done]


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    shared_definitions: perennial.Definitions
    families: dict[Mode, Family]


def body_name(mode: Mode) -> str:
    """The ledger name of the bodies of one family."""
    return f'top_{mode.value}'


def _family(mode: Mode) -> Family:
    execution = mode.execution
    ledger_name = body_name(mode)
    if mode.blocking:

        @perennial.task(f'mod05_task_{mode.value}', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def task(attempt: perennial.Attempt, value: Job) -> perennial.TaskResult[Done]:
            ledger.record_start(ledger_name, value.key, facts_of(attempt))
            if value.hold:
                closed = ledger.wait_gate(HOLD_GATE)
                if closed is not None:
                    raise RuntimeError(f'{ledger_name} {value.key}: the gate {closed.gate} was never opened')
            ledger.apply_effect(ledger_name, value.key, facts_of(attempt))
            return perennial.Ok(Done(key=value.key))

        @perennial.durable_function(f'mod05_durable_{mode.value}', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def durable(ctx: perennial.WorkflowContext, value: Job) -> perennial.WorkflowResult[Done]:
            match ctx.run_step(task, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    else:

        @perennial.task(f'mod05_task_{mode.value}', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def task(attempt: perennial.AsyncAttempt, value: Job) -> perennial.TaskResult[Done]:
            await ledger.record_start_async(ledger_name, value.key, facts_of(attempt))
            if value.hold:
                closed = await ledger.wait_gate_async(HOLD_GATE)
                if closed is not None:
                    raise RuntimeError(f'{ledger_name} {value.key}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async(ledger_name, value.key, facts_of(attempt))
            return perennial.Ok(Done(key=value.key))

        @perennial.durable_function(f'mod05_durable_{mode.value}', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def durable(ctx: perennial.AsyncWorkflowContext, value: Job) -> perennial.WorkflowResult[Done]:
            match await ctx.run_step(task, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

    @perennial.graph(
        f'mod05_graph_{mode.value}', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Job(key='check', hold=False),),
    )
    def graph(g: perennial.GraphBuilder, value: Job) -> perennial.GraphEnd[Done]:
        node = g.task('only', task, value)
        return g.end(output=node, completes_when=perennial.AllOf(node))

    return Family(mode=mode, task=task, durable=durable, graph=graph)


@functools.cache
def program() -> Program:
    families = {mode: _family(mode) for mode in Mode}

    def definitions_of(modes: tuple[Mode, ...]) -> perennial.Definitions:
        return perennial.Definitions(
            tasks=tuple(families[m].task for m in modes),
            workflows=tuple(w for m in modes for w in (families[m].durable, families[m].graph)),
        )

    return Program(
        definitions=definitions_of(tuple(Mode)),
        shared_definitions=definitions_of((Mode.SHARED_ASYNC, Mode.SHARED_THREAD)),
        families=families,
    )


def _policy() -> perennial.WorkflowPolicy:
    return perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_isolated_only`, `app_shared_only`, `app_mixed`: the worker apps (locator `...programs.topologies:app_mixed`)."""
    prog = program()
    match name:
        case 'app_isolated_only':
            worker = build_worker(
                'mod05-isolated-only', isolated=ISOLATED_ONLY_CHILDREN, shared_async=None, shared_thread=None,
                workflows=_policy(),
            )
            return worker_app(prog.definitions, worker)
        case 'app_shared_only':
            worker = build_worker(
                'mod05-shared-only', isolated=None, shared_async=SharedSeats(processes=1, seats=SHARED_ONLY_SEATS),
                shared_thread=SharedSeats(processes=1, seats=SHARED_ONLY_SEATS), workflows=_policy(),
            )
            return worker_app(prog.shared_definitions, worker)
        case 'app_shared_only_every_mode':
            worker = build_worker(
                'mod05-shared-only-every-mode', isolated=None,
                shared_async=SharedSeats(processes=1, seats=SHARED_ONLY_SEATS),
                shared_thread=SharedSeats(processes=1, seats=SHARED_ONLY_SEATS), workflows=_policy(),
            )
            return worker_app(prog.definitions, worker)
        case 'app_mixed':
            worker = build_worker(
                'mod05-mixed', isolated=MIXED_SEATS_OF_EACH_MODE,
                shared_async=SharedSeats(processes=1, seats=MIXED_SEATS_OF_EACH_MODE),
                shared_thread=SharedSeats(processes=1, seats=MIXED_SEATS_OF_EACH_MODE), workflows=_policy(),
            )
            return worker_app(prog.definitions, worker)
        case _:
            raise AttributeError(name)


