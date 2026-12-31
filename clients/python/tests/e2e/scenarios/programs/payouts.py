# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenarios CTL-02 and CTL-03: batch payouts, a durable function with every kind of child.

Durable `payout_batch(PlanIn)` starts two children without waiting (`cancel`: CANCEL at the end of the parent; `keep`:
KEEP_RUNNING at the end of the parent), runs a third child to its end (`waited`), then waits for the two started ones.
The children are all durable functions or all graphs (`PlanIn.child_form`). A child runs the task `payout` (it stands
at the gate `payout:<child label>`) and then the task `close` (no gate). The child label is `<parent>:<role>`.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app of that mode (locator
`tests.e2e.scenarios.programs.payouts:app_<mode>`; the `blocking_app_<mode>` of a thread mode serves `Perennial.serve()`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from enum import Enum
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
"""The definition deadline of every workflow here: far above the run time; a scenario that needs a deadline gives one
to `app.start`."""
ISOLATED_PROCESSES: Final = 10
"""Seats of the isolated group: the six gated bodies of two parents at once, and the wake-ups of their runs."""
SEATS_PER_SHARED_PROCESS: Final = 10

ROLES: Final = ('cancel', 'keep', 'waited')
"""The three children of a parent, in the order of their steps (step 1, 2 and 3 of the parent)."""
CHILD_STEP_NUMBER: Final = {'cancel': 1, 'keep': 2, 'waited': 3}


class ChildForm(Enum):
    DURABLE = 'durable'
    GRAPH = 'graph'


@dataclass(frozen=True)
class PlanIn:
    label: str
    child_form: ChildForm


@dataclass(frozen=True)
class Paid:
    label: str


def child_label(parent: str, role: str) -> str:
    return f'{parent}:{role}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    batch: perennial.DurableFunction[PlanIn, Paid, Any]
    child_durable: perennial.DurableFunction[Label, Done, Any]
    child_graph: perennial.Graph[Label, Done]
    payout: perennial.Task[Label, Done, Any]
    close: perennial.Task[Label, Done, Any]

    def child_definition(self, form: ChildForm) -> perennial.DurableFunction[Label, Done, object] | perennial.Graph[Label, Done]:
        match form:
            case ChildForm.DURABLE:
                return self.child_durable
            case ChildForm.GRAPH:
                return self.child_graph


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    payout = gated_task('ctl02_payout', 'payout', mode)

    if mode.blocking:

        @perennial.task('ctl02_close', execution=execution, timeout=BODY_TIMEOUT)
        def close(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            ledger.record_start('close', value.label, facts_of(attempt))
            ledger.apply_effect('close', value.label, facts_of(attempt))
            return perennial.Ok(Done(stage='close', label=value.label))

    else:

        @perennial.task('ctl02_close', execution=execution, timeout=BODY_TIMEOUT)
        async def close(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('close', value.label, facts_of(attempt))
            await ledger.apply_effect_async('close', value.label, facts_of(attempt))
            return perennial.Ok(Done(stage='close', label=value.label))

    @perennial.graph(
        'ctl02_child_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def child_graph(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        paid = g.task('payout', payout, value)
        closed = g.task('close', close, value, waits_for=perennial.AllOf(paid))
        return g.end(output=closed, completes_when=perennial.AllOf(closed))

    if mode.blocking:

        @perennial.durable_function('ctl02_child_durable', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def child_durable(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match ctx.run_step(payout, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match ctx.run_step(close, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('ctl02_batch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def batch(ctx: perennial.WorkflowContext, value: PlanIn) -> perennial.WorkflowResult[Paid, Any]:
            cancel_input = Label(label=child_label(value.label, 'cancel'))
            keep_input = Label(label=child_label(value.label, 'keep'))
            waited_input = Label(label=child_label(value.label, 'waited'))
            match value.child_form:
                case ChildForm.DURABLE:
                    started_cancel = ctx.start_child(
                        child_durable, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL
                    )
                    started_keep = ctx.start_child(
                        child_durable, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING
                    )
                    match ctx.run_child(child_durable, waited_input):
                        case perennial.Completed():
                            pass
                        case perennial.NotCompleted() as failure:
                            return failure
                        case _:
                            raise AssertionError(f'{value.label}: the waited durable child gave an unexpected outcome')
                    outcomes = ctx.wait_all(started_cancel, started_keep)
                    match outcomes:
                        case (first, second):
                            for outcome in (first, second):
                                if isinstance(outcome, perennial.NotCompleted):
                                    return outcome
                        case _:
                            raise AssertionError(f'{value.label}: wait_all of two pending members reached {outcomes!r}')
                case ChildForm.GRAPH:
                    started_cancel_graph = ctx.start_child(
                        child_graph, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL
                    )
                    started_keep_graph = ctx.start_child(
                        child_graph, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING
                    )
                    match ctx.run_child(child_graph, waited_input):
                        case perennial.Completed():
                            pass
                        case perennial.NotCompleted() as failure:
                            return failure
                        case _:
                            raise AssertionError(f'{value.label}: the waited graph child gave an unexpected outcome')
                    graph_outcomes = ctx.wait_all(started_cancel_graph, started_keep_graph)
                    match graph_outcomes:
                        case (first, second):
                            for graph_outcome in (first, second):
                                if isinstance(graph_outcome, perennial.NotCompleted):
                                    return graph_outcome
                        case _:
                            raise AssertionError(f'{value.label}: wait_all of two pending members reached {graph_outcomes!r}')
            return perennial.Ok(Paid(label=value.label))

    else:

        @perennial.durable_function('ctl02_child_durable', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def child_durable(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
            match await ctx.run_step(payout, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.run_step(close, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        @perennial.durable_function('ctl02_batch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def batch(ctx: perennial.AsyncWorkflowContext, value: PlanIn) -> perennial.WorkflowResult[Paid, Any]:
            cancel_input = Label(label=child_label(value.label, 'cancel'))
            keep_input = Label(label=child_label(value.label, 'keep'))
            waited_input = Label(label=child_label(value.label, 'waited'))
            match value.child_form:
                case ChildForm.DURABLE:
                    started_cancel = await ctx.start_child(
                        child_durable, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL
                    )
                    started_keep = await ctx.start_child(
                        child_durable, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING
                    )
                    match await ctx.run_child(child_durable, waited_input):
                        case perennial.Completed():
                            pass
                        case perennial.NotCompleted() as failure:
                            return failure
                        case _:
                            raise AssertionError(f'{value.label}: the waited durable child gave an unexpected outcome')
                    outcomes = await ctx.wait_all(started_cancel, started_keep)
                    match outcomes:
                        case (first, second):
                            for outcome in (first, second):
                                if isinstance(outcome, perennial.NotCompleted):
                                    return outcome
                        case _:
                            raise AssertionError(f'{value.label}: wait_all of two pending members reached {outcomes!r}')
                case ChildForm.GRAPH:
                    started_cancel_graph = await ctx.start_child(
                        child_graph, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL
                    )
                    started_keep_graph = await ctx.start_child(
                        child_graph, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING
                    )
                    match await ctx.run_child(child_graph, waited_input):
                        case perennial.Completed():
                            pass
                        case perennial.NotCompleted() as failure:
                            return failure
                        case _:
                            raise AssertionError(f'{value.label}: the waited graph child gave an unexpected outcome')
                    graph_outcomes = await ctx.wait_all(started_cancel_graph, started_keep_graph)
                    match graph_outcomes:
                        case (first, second):
                            for graph_outcome in (first, second):
                                if isinstance(graph_outcome, perennial.NotCompleted):
                                    return graph_outcome
                        case _:
                            raise AssertionError(f'{value.label}: wait_all of two pending members reached {graph_outcomes!r}')
            return perennial.Ok(Paid(label=value.label))

    definitions = perennial.Definitions(tasks=(payout, close), workflows=(batch, child_durable, child_graph))
    return Program(
        mode=mode, definitions=definitions, batch=batch, child_durable=child_durable, child_graph=child_graph,
        payout=payout, close=close,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ctl02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def _blocking_app(mode: Mode) -> perennial.Perennial:
    from tests.e2e.scenarios.programs.common import blocking_worker_app

    worker = mixed_worker(f'ctl02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
