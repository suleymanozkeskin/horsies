# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario QUE-01: shared infrastructure queues.

Queues: `que01_urgent` (priority 1), `que01_reports` (priority 5), `que01_bulk` (priority 9, `Cap.at_most(2)`); the
cluster cap is 3 (`Cluster(cluster_cap=...)`). The durable functions are `def` bodies on thread seats, the graph runs on the seat kind that the tasks do not use, and
the tasks are `async def` bodies on the seat kind of the mode, so a worker with one seat of that kind runs the steps one
at a time while the wake-ups still have seats.

- `sweep` starts six `bulk_step` steps with the step priorities 4, 2, 6, 1, 5 and 3, and waits for all of them.
- `rush` starts three `urgent_step` steps, runs the child graph `report_graph` (two `report_task` nodes on the reports
  queue), and waits.
- `pause_watch` runs one `bulk_step` with `Deadline.first_attempt(2 s)` and returns the text of its end.
- `capped_fan` (its wake-ups on the bulk queue) starts four gated `hold_bulk` steps; `cluster_fan` starts five gated
  `hold_urgent` and four gated `hold_bulk` steps. Their gates are named by the input (`que01_fan`, `que01_cluster`).
- `blocker` holds the only seat at the gate `que01_blocker`; a single `hold_bulk` run waits at `que01_single_hold`.

`app_<mode>` has many seats; `app_one_seat_<mode>` has one seat of the mode's kind (locator
`tests.e2e.scenarios.programs.queues:app_<mode>`; modes isolated and shared_async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    Mode,
    facts_of,
    mixed_worker,
)
from tests import environment

BULK_CAP: Final = 2
CLUSTER_CAP: Final = 3
SWEEP_PRIORITIES: Final = (4, 2, 6, 1, 5, 3)
"""The step priorities of `sweep`, in the order that the durable body starts its steps."""
URGENT_STEPS: Final = 3
REPORT_NODES: Final = 2
CAPPED_FAN_STEPS: Final = 4
CLUSTER_FAN_URGENT: Final = 5
CLUSTER_FAN_BULK: Final = 4
PAUSE_START_BY: Final = timedelta(seconds=2)
BLOCKER_GATE: Final = 'que01_blocker'
SINGLE_HOLD_GATE: Final = 'que01_single_hold'
FAN_GATE: Final = 'que01_fan'
CLUSTER_GATE: Final = 'que01_cluster'
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
MANY_ISOLATED: Final = 10
MANY_SEATS: Final = 10
THREAD_SEATS: Final = 12
"""Thread seats for the wake-ups of the durable functions and the graph, in every profile."""

URGENT: Final = horsies.Queue('que01_urgent', priority=1)
REPORTS: Final = horsies.Queue('que01_reports', priority=5)
BULK: Final = horsies.Queue('que01_bulk', priority=9, cap=horsies.Cap.at_most(BULK_CAP))


@dataclass(frozen=True)
class StepIn:
    key: str
    gate: str = ''
    """The gate that a gated task waits at (empty for a task that does not wait)."""


@dataclass(frozen=True)
class Stepped:
    key: str


@dataclass(frozen=True)
class RunIn:
    label: str


@dataclass(frozen=True)
class Ran:
    label: str
    detail: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    tasks: dict[str, Any]  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    sweep: horsies.DurableFunction[RunIn, Ran, Any]
    rush: horsies.DurableFunction[RunIn, Ran, Any]
    pause_watch: horsies.DurableFunction[RunIn, Ran, Any]
    capped_fan: horsies.DurableFunction[RunIn, Ran, Any]
    cluster_fan: horsies.DurableFunction[RunIn, Ran, Any]
    report_graph: horsies.Graph[RunIn, Stepped]


def _task(
    name: str, body: str, execution: horsies.Execution, queue: horsies.Queue | None, *, gated: bool
) -> horsies.Task[StepIn, Stepped, Never]:
    options: dict[str, Any] = {'queue': queue} if queue is not None else {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key

    @horsies.task(name, execution=execution, timeout=GATED_BODY_TIMEOUT if gated else BODY_TIMEOUT, **options)
    async def run(attempt: horsies.AsyncAttempt, value: StepIn) -> horsies.TaskResult[Stepped]:
        await ledger.record_start_async(body, value.key, facts_of(attempt))
        if gated:
            closed = await ledger.wait_gate_async(value.gate)
            if closed is not None:
                raise RuntimeError(f'{body} {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async(body, value.key, facts_of(attempt))
        return horsies.Ok(Stepped(key=value.key))

    return run


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    match outcome:
        case horsies.Completed():
            return 'COMPLETED'
        case horsies.NotCompleted(reason=reason):
            return str(reason.code.value)
        case _:
            return f'UNEXPECTED {type(outcome).__name__}'


@functools.cache
def program(mode: Mode) -> Program:
    assert not mode.blocking, 'QUE-01 runs on isolated and shared_async tasks'
    execution = mode.execution
    thread = horsies.Execution.SHARED
    tasks = {
        'blocker': _task('que01_blocker', 'blocker', execution, None, gated=True),
        'urgent_step': _task('que01_urgent_step', 'urgent', execution, URGENT, gated=False),
        'report_task': _task('que01_report_task', 'report', execution, REPORTS, gated=False),
        'bulk_step': _task('que01_bulk_step', 'bulk', execution, BULK, gated=False),
        'hold_urgent': _task('que01_hold_urgent', 'hold_urgent', execution, URGENT, gated=True),
        'hold_bulk': _task('que01_hold_bulk', 'hold_bulk', execution, BULK, gated=True),
    }
    urgent_step, report_task, bulk_step = tasks['urgent_step'], tasks['report_task'], tasks['bulk_step']
    hold_urgent, hold_bulk = tasks['hold_urgent'], tasks['hold_bulk']

    # A graph's wake-ups run on async seats (shared) or isolated seats: the kind that the tasks do not use, so that a held
    # task seat never holds the wake-up of the graph.
    graph_execution = horsies.Execution.SHARED if mode is Mode.ISOLATED else horsies.Execution.ISOLATED

    @horsies.graph(
        'que01_report_graph', version=1, execution=graph_execution, deadline=WORKFLOW_DEADLINE, check_inputs=(RunIn(label='check'),)
    )
    def report_graph(g: horsies.GraphBuilder, value: RunIn) -> horsies.GraphEnd[Stepped]:
        first = g.task('first', report_task, StepIn(key=f'{value.label}-1'))
        second = g.task('second', report_task, StepIn(key=f'{value.label}-2'))
        return g.end(output=second, completes_when=horsies.AllOf(first, second))

    @horsies.durable_function('que01_sweep', version=1, execution=thread, deadline=WORKFLOW_DEADLINE)
    def sweep(ctx: horsies.WorkflowContext, value: RunIn) -> horsies.WorkflowResult[Ran]:
        steps = [
            ctx.start_step(bulk_step, StepIn(key=f'p{priority}'), priority=priority) for priority in SWEEP_PRIORITIES
        ]
        ends = [describe(outcome) for outcome in ctx.wait_all_list(steps)]
        return horsies.Ok(Ran(label=value.label, detail=','.join(ends)))

    @horsies.durable_function(
        'que01_rush', version=1, execution=thread, deadline=WORKFLOW_DEADLINE, waits_on=(report_graph,)
    )
    def rush(ctx: horsies.WorkflowContext, value: RunIn) -> horsies.WorkflowResult[Ran]:
        steps = [ctx.start_step(urgent_step, StepIn(key=f'u{n}')) for n in range(1, URGENT_STEPS + 1)]
        child = ctx.start_child(report_graph, RunIn(label=value.label), when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
        ends = [describe(outcome) for outcome in ctx.wait_all_list([*steps, child])]
        return horsies.Ok(Ran(label=value.label, detail=','.join(ends)))

    @horsies.durable_function('que01_pause_watch', version=1, execution=thread, deadline=WORKFLOW_DEADLINE)
    def pause_watch(ctx: horsies.WorkflowContext, value: RunIn) -> horsies.WorkflowResult[Ran]:
        outcome = ctx.run_step(bulk_step, StepIn(key='paused'), deadline=horsies.Deadline.first_attempt(PAUSE_START_BY))
        return horsies.Ok(Ran(label=value.label, detail=describe(outcome)))

    @horsies.durable_function('que01_capped_fan', version=1, execution=thread, deadline=WORKFLOW_DEADLINE, queue=BULK)
    def capped_fan(ctx: horsies.WorkflowContext, value: RunIn) -> horsies.WorkflowResult[Ran]:
        steps = [ctx.start_step(hold_bulk, StepIn(key=f'c{n}', gate=FAN_GATE)) for n in range(1, CAPPED_FAN_STEPS + 1)]
        ends = [describe(outcome) for outcome in ctx.wait_all_list(steps)]
        return horsies.Ok(Ran(label=value.label, detail=','.join(ends)))

    @horsies.durable_function('que01_cluster_fan', version=1, execution=thread, deadline=WORKFLOW_DEADLINE)
    def cluster_fan(ctx: horsies.WorkflowContext, value: RunIn) -> horsies.WorkflowResult[Ran]:
        urgent = [ctx.start_step(hold_urgent, StepIn(key=f'h{n}', gate=CLUSTER_GATE)) for n in range(1, CLUSTER_FAN_URGENT + 1)]
        bulk = [ctx.start_step(hold_bulk, StepIn(key=f'b{n}', gate=CLUSTER_GATE)) for n in range(1, CLUSTER_FAN_BULK + 1)]
        ends = [describe(outcome) for outcome in ctx.wait_all_list([*urgent, *bulk])]
        return horsies.Ok(Ran(label=value.label, detail=','.join(ends)))

    definitions = horsies.Definitions(
        tasks=tuple(tasks.values()), workflows=(report_graph, sweep, rush, pause_watch, capped_fan, cluster_fan)
    )
    return Program(
        mode=mode, definitions=definitions, tasks=tasks, sweep=sweep, rush=rush, pause_watch=pause_watch,
        capped_fan=capped_fan, cluster_fan=cluster_fan, report_graph=report_graph,
    )


def _worker(name: str, mode: Mode, *, one_seat: bool) -> horsies.Worker:
    from tests.e2e.scenarios.programs.common import (
        BEAT_INTERVAL,
        CLAIM_LEASE,
        LIVENESS_MARGIN,
        MAX_DRAIN_TIME,
        SELF_STOP_AFTER,
        SHUTDOWN_WAIT_LIMIT,
        WAKE_UP_CRASH_LIMIT,
    )

    task_seats = 1 if one_seat else MANY_SEATS
    isolated = 1 if one_seat else MANY_ISOLATED
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=isolated),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=task_seats, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=THREAD_SEATS, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        cluster=horsies.Cluster(cluster_cap=horsies.Cap.at_most(CLUSTER_CAP)),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode, *, one_seat: bool) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        program(mode).definitions,
        database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=_worker(f'que01-{"one-" if one_seat else ""}{mode.value}', mode, one_seat=one_seat),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """`app_<mode>` and `app_one_seat_<mode>`: the async worker apps. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode, one_seat=False)
        if name == f'app_one_seat_{mode.value}':
            return _app(mode, one_seat=True)
    raise AttributeError(name)
