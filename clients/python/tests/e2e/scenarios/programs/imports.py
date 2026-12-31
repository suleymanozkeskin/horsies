# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-05: graceful shutdown of import jobs, end requests to durable parents with every kind of open child.

Durable `import_job(ImportIn)` starts two children without waiting (`cancel`: CANCEL at the end of the parent; `keep`:
KEEP_RUNNING), and a third (`waited`). The children are all durable functions or all graphs (`child_form`); each runs one
task `child`, which stands at the gate `child:<child label>`. Without `accepting` the parent runs the third child to its
end: it never looks at an end request. With `accepting` the parent starts the third child and waits for the end request
or the child; at the request it runs the step `flush` and returns `end_run_cancelled()`.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (isolated or shared async).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ACCEPT_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the wait of an accepting job: far above the scenario; the end request ends the wait."""
ROLES: Final = ('cancel', 'keep', 'waited')
CHILD_STEP_NUMBER: Final = {'cancel': 1, 'keep': 2, 'waited': 3}


class ChildForm(Enum):
    DURABLE = 'durable'
    GRAPH = 'graph'


@dataclass(frozen=True)
class ImportIn:
    label: str
    child_form: ChildForm
    accepting: bool


@dataclass(frozen=True)
class Imported:
    label: str


@perennial.signal('sig05_nudge', buffer_limit=4)
@dataclass(frozen=True)
class Nudge(perennial.Signal):
    note: str


@dataclass(frozen=True)
class ChildSignalOut:
    note: str


def child_label(job: str, role: str) -> str:
    return f'{job}:{role}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    import_job: perennial.DurableFunction[ImportIn, Imported, Any]
    child_durable: perennial.DurableFunction[Label, Done, Any]
    child_graph: perennial.Graph[Label, Done]
    child_step: perennial.Task[Label, Done, Any]
    flush: perennial.Task[Label, Done, Any]
    signal_child: perennial.DurableFunction[Label, ChildSignalOut, Any]
    signal_parent: perennial.DurableFunction[Label, ChildSignalOut, Any]

    def child_definition(self, form: ChildForm) -> perennial.DurableFunction[Label, Done, object] | perennial.Graph[Label, Done]:
        match form:
            case ChildForm.DURABLE:
                return self.child_durable
            case ChildForm.GRAPH:
                return self.child_graph


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    child_step = gated_task('sig05_child_step', 'child', mode)

    @perennial.task('sig05_flush', execution=execution, timeout=BODY_TIMEOUT)
    async def flush(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('flush', value.label, facts_of(attempt))
        await ledger.apply_effect_async('flush', value.label, facts_of(attempt))
        return perennial.Ok(Done(stage='flush', label=value.label))

    @perennial.graph(
        'sig05_child_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Label(label='check'),),
    )
    def child_graph(g: perennial.GraphBuilder, value: Label) -> perennial.GraphEnd[Done]:
        step = g.task('child', child_step, value)
        return g.end(output=step, completes_when=perennial.AllOf(step))

    @perennial.durable_function('sig05_child_durable', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def child_durable(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
        match await ctx.run_step(child_step, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure
            case _:
                raise AssertionError(f'child durable {value.label}: the child step gave an unexpected outcome')

    @perennial.durable_function('sig05_import_job', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def import_job(ctx: perennial.AsyncWorkflowContext, value: ImportIn) -> perennial.WorkflowResult[Imported, Any]:
        cancel_input = Label(label=child_label(value.label, 'cancel'))
        keep_input = Label(label=child_label(value.label, 'keep'))
        waited_input = Label(label=child_label(value.label, 'waited'))
        match value.child_form:
            case ChildForm.DURABLE:
                await ctx.start_child(child_durable, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
                await ctx.start_child(child_durable, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING)
                if value.accepting:
                    waited = await ctx.start_child(
                        child_durable, waited_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL
                    )
                    match await ctx.wait_first(
                        perennial.Named('end_request', perennial.EndRequest.arrival()),
                        perennial.Named('child', waited),
                        until=ACCEPT_WINDOW,
                    ):
                        case perennial.First('end_request', requested):
                            match await ctx.run_step(flush, Label(label=value.label)):
                                case perennial.Completed():
                                    return requested.end_run_cancelled()
                                case perennial.NotCompleted() as failure:
                                    return failure
                        case perennial.First('child', perennial.Completed()):
                            return perennial.Ok(Imported(label=value.label))
                        case perennial.First('child', perennial.NotCompleted() as failure):
                            return failure
                        case perennial.TimeReached():
                            raise RuntimeError(f'{value.label}: neither an end request nor the child came')
                        case _:
                            raise AssertionError(f'{value.label}: wait_first gave an unexpected outcome')
                else:
                    match await ctx.run_child(child_durable, waited_input):
                        case perennial.Completed():
                            return perennial.Ok(Imported(label=value.label))
                        case perennial.NotCompleted() as failure:
                            return failure
                        case _:
                            raise AssertionError(f'{value.label}: the waited durable child gave an unexpected outcome')
            case ChildForm.GRAPH:
                await ctx.start_child(child_graph, cancel_input, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
                await ctx.start_child(child_graph, keep_input, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING)
                match await ctx.run_child(child_graph, waited_input):
                    case perennial.Completed():
                        return perennial.Ok(Imported(label=value.label))
                    case perennial.NotCompleted() as failure:
                        return failure
                    case _:
                        raise AssertionError(f'{value.label}: the waited graph child gave an unexpected outcome')
        return perennial.Ok(Imported(label=value.label))

    @perennial.durable_function(
        'sig05_signal_child', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Nudge,)
    )
    async def signal_child(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[ChildSignalOut, Any]:
        match await ctx.wait(Nudge.arrival(), until=ACCEPT_WINDOW):
            case perennial.SignalReceived(payload=Nudge(note=note)):
                return perennial.Ok(ChildSignalOut(note=note))
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no signal came to the child')
            case _:
                raise AssertionError(f'{value.label}: wait_first gave an unexpected outcome')

    @perennial.durable_function(
        'sig05_signal_parent', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Nudge,)
    )
    async def signal_parent(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[ChildSignalOut, Any]:
        pending = await ctx.start_child(signal_child, value, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
        match await ctx.wait(Nudge.arrival(), until=ACCEPT_WINDOW):
            case perennial.SignalReceived(payload=Nudge(note=note)):
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no signal came to the parent')
            case _:
                raise AssertionError(f'{value.label}: wait_first gave an unexpected outcome')
        match await ctx.signal(pending.run, Nudge(note=f'forwarded:{note}')):
            case perennial.Signaled():
                pass
            case perennial.NotSignaled() as failure:
                return failure
        match await ctx.wait_all(pending):
            case (perennial.Completed(child_out),):
                return perennial.Ok(child_out)
            case (perennial.NotCompleted() as failure,):
                return failure
            case _:
                raise AssertionError(f'{value.label}: wait_all gave an unexpected outcome')

    definitions = perennial.Definitions(
        tasks=(child_step, flush), workflows=(import_job, child_durable, child_graph, signal_child, signal_parent)
    )
    return Program(
        mode=mode, definitions=definitions, import_job=import_job, child_durable=child_durable,
        child_graph=child_graph, child_step=child_step, flush=flush, signal_child=signal_child,
        signal_parent=signal_parent,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'sig05-{mode.value}', isolated=10, shared_seats=10)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
