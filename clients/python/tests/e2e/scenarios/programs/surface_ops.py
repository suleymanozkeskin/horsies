"""Live feature surface program: batches, keyed reruns, caller waits, durable-context calls and task-body commands.

Tasks:
- `surface_echo(Label)` answers `Done`.
- `surface_decline(Label)` returns the declared error `Declined`.
- `surface_pub_task(Label)` waits at the gate `surface_pub_task:<label>`, publishes the value `PUB` and answers `Done`.
- `surface_origin_task(OriginIn)` answers its text fields as `OriginOut`.
- `surface_commands(CommandIn)` issues `attempt.app` commands and answers `CommandReport`.

Workflows:
- `surface_graph(Label)` builds one task node with the origin and root origin that the builder reads (`g.origin()`,
  `g.root_origin()`).
- `surface_quick(Label)` answers `Done`.
- `surface_versioned(Label)` versions 1 and 2 wait for the signal `Go` and answer `Versioned` with the code version.
- `surface_quarantine(Label)` raises on every wake-up, so the run quarantines with `WORKFLOW_CODE_RAISED`.
- `surface_publisher(Label)` publishes `PUB` one, waits for the signal `Go`, publishes `PUB` two and answers `Done`.
- `surface_flow(Label)` uses the durable context calls: keyed sends, a state read of a task run, its own origins,
  `ChangeOf.end` of a task run and of a graph run, a task cancel and a fail of a workflow run.
- `surface_admin_flow(Label)` uses `ctx.move_to_version` and `ctx.unblock`.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.surface_ops:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    Mode,
    mixed_worker,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SIGNAL_WINDOW: Final = timedelta(minutes=10)
"""The until bound of every wait in a durable body: far above the scenario; only a missing signal reaches it."""
END_REQUEST_WINDOW: Final = timedelta(seconds=5)
ISO_PROCESSES: Final = 1
SHARED_SEATS: Final = 8
PUB: Final = horsies.PublishedValue('surface_pub', str)


@horsies.signal('surface_go', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(horsies.Signal):
    note: str


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class FlowInput:
    label: str
    fail_run_id: str
    graph_run_id: str


@dataclass(frozen=True)
class AdminInput:
    label: str
    quarantine_run_id: str
    quarantine_id: str
    move_run_id: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class Versioned:
    label: str
    version: int


@dataclass(frozen=True)
class OriginIn:
    label: str
    origin: str
    root_origin: str


@dataclass(frozen=True)
class OriginOut:
    label: str
    origin: str
    root_origin: str


@dataclass(frozen=True)
class FlowOut:
    first_send: str
    second_send: str
    conflict_send: str
    first_run_id: str
    second_run_id: str
    conflict_run_id: str
    task_state: str
    origin: str
    root_origin: str
    task_end: str
    graph_end: str
    cancel_result: str
    cancelled_end: str
    fail_result: str
    fail_run_id: str


@dataclass(frozen=True)
class AdminOut:
    unblock_result: str
    cancel_after_unblock: str
    move_result: str
    move_run_id: str


@dataclass(frozen=True)
class CommandIn:
    quarantine_run_id: str
    quarantine_id: str


@dataclass(frozen=True)
class CommandReport:
    cancel_task: str
    cancel_workflow: str
    pause: str
    resume: str
    unblock: str
    fail: str
    request_end: str
    move_to_version: str
    moved_run_id: str


class Declined(horsies.Error, code='SURFACE_DECLINED'):
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    surface_echo: horsies.Task[Label, Done, Never]
    surface_decline: horsies.Task[Label, Done, Declined]
    surface_pub_task: horsies.Task[Label, Done, Never]
    surface_origin_task: horsies.Task[OriginIn, OriginOut, Never]
    surface_commands: horsies.Task[CommandIn, CommandReport, Never]
    surface_graph: horsies.Graph[Label, OriginOut]
    surface_quick: horsies.DurableFunction[Label, Done, Never]
    surface_versioned_1: horsies.DurableFunction[Label, Versioned, Never]
    surface_versioned_2: horsies.DurableFunction[Label, Versioned, Never]
    surface_quarantine: horsies.DurableFunction[Label, Done, Never]
    surface_publisher: horsies.DurableFunction[Label, Done, Never]
    surface_flow: horsies.DurableFunction[FlowInput, FlowOut, Never]
    surface_admin_flow: horsies.DurableFunction[AdminInput, AdminOut, Never]


def pub_gate(label: str) -> str:
    return f'surface_pub_task:{label}'


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @horsies.task('surface_echo', execution=execution, timeout=BODY_TIMEOUT)
    async def surface_echo(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        _ = attempt
        return horsies.Ok(Done(label=value.label))

    @horsies.task('surface_decline', execution=execution, timeout=BODY_TIMEOUT)
    async def surface_decline(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done, Declined]:
        _ = attempt
        return horsies.Err(Declined(label=value.label))

    @horsies.task('surface_pub_task', execution=execution, timeout=GATED_BODY_TIMEOUT, published=(PUB,))
    async def surface_pub_task(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        closed = await ledger.wait_gate_async(pub_gate(value.label))
        if closed is not None:
            raise RuntimeError(f'surface_pub_task {value.label}: the gate {closed.gate} was never opened')
        await attempt.publish(PUB, value.label)
        return horsies.Ok(Done(label=value.label))

    @horsies.task('surface_origin_task', execution=execution, timeout=BODY_TIMEOUT)
    async def surface_origin_task(attempt: horsies.AsyncAttempt, value: OriginIn) -> horsies.TaskResult[OriginOut]:
        _ = attempt
        return horsies.Ok(OriginOut(label=value.label, origin=value.origin, root_origin=value.root_origin))

    @horsies.graph(
        'surface_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, check_inputs=(Label(label='check'),)
    )
    def surface_graph(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[OriginOut]:
        node = g.task(
            'origin',
            surface_origin_task,
            OriginIn(label=value.label, origin=repr(g.origin()), root_origin=repr(g.root_origin())),
        )
        return g.end(output=node, completes_when=horsies.AllOf(node))

    @horsies.durable_function('surface_quick', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def surface_quick(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        _ = ctx
        return horsies.Ok(Done(label=value.label))

    @horsies.durable_function(
        'surface_versioned', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,)
    )
    async def surface_versioned_1(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Versioned]:
        match await ctx.wait_first(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case horsies.First():
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return horsies.Ok(Versioned(label=value.label, version=1))

    @horsies.durable_function(
        'surface_versioned', version=2, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,)
    )
    async def surface_versioned_2(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Versioned]:
        match await ctx.wait_first(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case horsies.First():
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        return horsies.Ok(Versioned(label=value.label, version=2))

    @horsies.durable_function('surface_quarantine', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def surface_quarantine(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        _ = ctx
        raise RuntimeError(f'surface_quarantine {value.label}: deliberate fault')

    @horsies.durable_function(
        'surface_publisher', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Go,), published=(PUB,)
    )
    async def surface_publisher(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        await ctx.publish(PUB, 'one')
        match await ctx.wait_first(Go.arrival(match_key=value.label), until=SIGNAL_WINDOW):
            case horsies.First():
                pass
            case horsies.TimeReached():
                raise RuntimeError(f'{value.label}: no Go within the window')
        await ctx.publish(PUB, 'two')
        return horsies.Ok(Done(label=value.label))

    @horsies.durable_function(
        'surface_flow',
        version=1,
        execution=execution,
        deadline=WORKFLOW_DEADLINE,
        other_targets=(surface_echo, surface_graph, surface_versioned_1, surface_versioned_2),
    )
    async def surface_flow(ctx: horsies.AsyncWorkflowContext, value: FlowInput) -> horsies.WorkflowResult[FlowOut]:
        origin = repr(ctx.origin())
        root_origin = repr(ctx.root_origin())
        key = horsies.Once.forever(f'surface-key-{value.label}')
        first = await ctx.send_keyed(surface_echo, Label(label=f'{value.label}:a'), key=key)
        match first:
            case horsies.Sent(run=first_run):
                pass
            case other:
                raise AssertionError(f'first keyed send answered {other!r}')
        second = await ctx.send_keyed(surface_echo, Label(label=f'{value.label}:a'), key=key)
        match second:
            case horsies.Sent(run=second_run):
                pass
            case other:
                raise AssertionError(f'replayed keyed send answered {other!r}')
        conflict = await ctx.send_keyed(surface_echo, Label(label=f'{value.label}:b'), key=key)
        match conflict:
            case horsies.KeyConflict(run=conflict_run):
                pass
            case other:
                raise AssertionError(f'conflicting keyed send answered {other!r}')
        state = await ctx.state(first_run)
        match state:
            case horsies.Found(value=task_state):
                task_state_text = f'{task_state.task_name}:{task_state.state}'
            case other:
                raise AssertionError(f'ctx.state of a task run answered {other!r}')
        ended_task = await ctx.wait_first(horsies.ChangeOf.end(first_run), until=SIGNAL_WINDOW)
        match ended_task:
            case horsies.First(value=horsies.Completed(value=Done(label=task_label))):
                task_end_text = f'Completed:{task_label}'
            case other:
                raise AssertionError(f'ChangeOf.end of a task run answered {other!r}')
        parsed_graph = horsies.WorkflowRunId.parse(value.graph_run_id)
        if not isinstance(parsed_graph, horsies.Ok):
            raise AssertionError(f'the graph target id did not parse: {parsed_graph!r}')
        graph_run = surface_graph.ref(parsed_graph.value)
        ended_graph = await ctx.wait_first(horsies.ChangeOf.end(graph_run), until=SIGNAL_WINDOW)
        match ended_graph:
            case horsies.First(value=horsies.Completed(value=OriginOut(label=graph_label))):
                graph_end_text = f'Completed:{graph_label}'
            case other:
                raise AssertionError(f'ChangeOf.end of a graph run answered {other!r}')
        slow = await ctx.send(surface_echo, Label(label=f'{value.label}:slow'), delay=timedelta(seconds=300))
        match slow:
            case horsies.Sent(run=slow_run):
                pass
            case other:
                raise AssertionError(f'ctx.send of the slow task answered {other!r}')
        cancelled = await ctx.cancel(slow_run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='surface: cancel')
        match cancelled:
            case horsies.Applied():
                cancel_text = 'Applied'
            case other:
                raise AssertionError(f'ctx.cancel of a task answered {other!r}')
        ended_slow = await ctx.wait_first(horsies.ChangeOf.end(slow_run), until=SIGNAL_WINDOW)
        match ended_slow:
            case horsies.First(value=horsies.NotCompleted(reason=horsies.Cancelled(code=code))):
                cancelled_text = f'Cancelled:{code.value}'
            case other:
                raise AssertionError(f'ChangeOf.end of the cancelled task answered {other!r}')
        parsed_fail = horsies.WorkflowRunId.parse(value.fail_run_id)
        if not isinstance(parsed_fail, horsies.Ok):
            raise AssertionError(f'the fail target id did not parse: {parsed_fail!r}')
        fail_run = surface_versioned_1.ref(parsed_fail.value)
        failed = await ctx.fail(
            fail_run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='surface: fail'
        )
        match failed:
            case horsies.Applied():
                fail_text = 'Applied'
            case other:
                raise AssertionError(f'ctx.fail answered {other!r}')
        return horsies.Ok(
            FlowOut(
                first_send=f'Sent:{first_run.id.to_text()}',
                second_send=f'Sent:{second_run.id.to_text()}',
                conflict_send=f'KeyConflict:{conflict_run.id.to_text()}',
                first_run_id=first_run.id.to_text(),
                second_run_id=second_run.id.to_text(),
                conflict_run_id=conflict_run.id.to_text(),
                task_state=task_state_text,
                origin=origin,
                root_origin=root_origin,
                task_end=task_end_text,
                graph_end=graph_end_text,
                cancel_result=cancel_text,
                cancelled_end=cancelled_text,
                fail_result=fail_text,
                fail_run_id=fail_run.id.to_text(),
            )
        )

    @horsies.durable_function(
        'surface_admin_flow',
        version=1,
        execution=execution,
        deadline=WORKFLOW_DEADLINE,
        other_targets=(surface_quarantine, surface_versioned_1, surface_versioned_2),
    )
    async def surface_admin_flow(ctx: horsies.AsyncWorkflowContext, value: AdminInput) -> horsies.WorkflowResult[AdminOut]:
        parsed_run = horsies.WorkflowRunId.parse(value.quarantine_run_id)
        if not isinstance(parsed_run, horsies.Ok):
            raise AssertionError(f'the quarantine target id did not parse: {parsed_run!r}')
        parsed_quarantine = horsies.QuarantineId.parse(value.quarantine_id)
        if not isinstance(parsed_quarantine, horsies.Ok):
            raise AssertionError(f'the quarantine id did not parse: {parsed_quarantine!r}')
        child = surface_quarantine.ref(parsed_run.value)
        unblocked = await ctx.unblock(child, quarantine=parsed_quarantine.value, reason='surface: unblock')
        match unblocked:
            case horsies.Applied():
                unblock_text = 'Applied'
            case other:
                raise AssertionError(f'ctx.unblock answered {other!r}')
        cancelled_after = await ctx.cancel(
            child, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='surface: end the child'
        )
        match cancelled_after:
            case horsies.Applied():
                cancel_text = 'Applied'
            case horsies.AlreadyInTargetState():
                cancel_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                cancel_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                raise AssertionError(f'ctx.cancel of the unblocked child answered {other!r}')
        parsed_move = horsies.WorkflowRunId.parse(value.move_run_id)
        if not isinstance(parsed_move, horsies.Ok):
            raise AssertionError(f'the move target id did not parse: {parsed_move!r}')
        move_run = surface_versioned_1.ref(parsed_move.value)
        moved = await ctx.move_to_version(move_run, version=2, reason='surface: move')
        match moved:
            case horsies.VersionMoveRecorded():
                move_text = 'VersionMoveRecorded'
            case other:
                raise AssertionError(f'ctx.move_to_version answered {other!r}')
        return horsies.Ok(
            AdminOut(
                unblock_result=unblock_text,
                cancel_after_unblock=cancel_text,
                move_result=move_text,
                move_run_id=move_run.id.to_text(),
            )
        )

    @horsies.task('surface_commands', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def surface_commands(attempt: horsies.AsyncAttempt, value: CommandIn) -> horsies.TaskResult[CommandReport]:
        slow = await attempt.app.send(surface_echo, Label(label=f'{value.quarantine_run_id}:slow'), delay=timedelta(seconds=300))
        match slow:
            case horsies.Sent(run=slow_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.send answered {other!r}')
        cancel_task = await attempt.app.cancel(slow_run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='surface')
        match cancel_task:
            case horsies.Applied():
                cancel_task_text = 'Applied'
            case horsies.AlreadyInTargetState():
                cancel_task_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                cancel_task_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                cancel_task_text = type(other).__name__

        cancel_target = await attempt.app.start(
            surface_versioned_1, Label(label=f'{value.quarantine_run_id}:cancel')
        )
        match cancel_target:
            case horsies.Started(run=cancel_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.start for the cancel target answered {other!r}')
        cancel_workflow = await attempt.app.cancel(
            cancel_run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='surface'
        )
        match cancel_workflow:
            case horsies.Applied():
                cancel_workflow_text = 'Applied'
            case horsies.AlreadyInTargetState():
                cancel_workflow_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                cancel_workflow_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                cancel_workflow_text = type(other).__name__

        pause_target = await attempt.app.start(surface_versioned_1, Label(label=f'{value.quarantine_run_id}:pause'))
        match pause_target:
            case horsies.Started(run=pause_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.start for the pause target answered {other!r}')
        paused = await attempt.app.pause(pause_run, reason='surface: pause')
        match paused:
            case horsies.Applied():
                pause_text = 'Applied'
            case horsies.AlreadyInTargetState():
                pause_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                pause_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                pause_text = type(other).__name__
        resumed = await attempt.app.resume(pause_run, reason='surface: resume')
        match resumed:
            case horsies.Applied():
                resume_text = 'Applied'
            case horsies.AlreadyInTargetState():
                resume_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                resume_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                resume_text = type(other).__name__
        await attempt.app.cancel(pause_run, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='cleanup')

        fail_target = await attempt.app.start(surface_versioned_1, Label(label=f'{value.quarantine_run_id}:fail'))
        match fail_target:
            case horsies.Started(run=fail_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.start for the fail target answered {other!r}')
        failed = await attempt.app.fail(
            fail_run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='surface: fail'
        )
        match failed:
            case horsies.Applied():
                fail_text = 'Applied'
            case horsies.AlreadyInTargetState():
                fail_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                fail_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                fail_text = type(other).__name__

        end_target = await attempt.app.start(surface_versioned_1, Label(label=f'{value.quarantine_run_id}:end'))
        match end_target:
            case horsies.Started(run=end_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.start for the end target answered {other!r}')
        requested = await attempt.app.request_end(end_run, window=END_REQUEST_WINDOW, reason='surface: end')
        match requested:
            case horsies.EndRequestRecorded():
                request_end_text = 'EndRequestRecorded'
            case horsies.EarlierEndRequestKept():
                request_end_text = 'EarlierEndRequestKept'
            case horsies.NotApplied(reason=refusal):
                request_end_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                request_end_text = type(other).__name__
        await attempt.app.cancel(end_run, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='cleanup')

        parsed_run = horsies.WorkflowRunId.parse(value.quarantine_run_id)
        if not isinstance(parsed_run, horsies.Ok):
            raise AssertionError(f'the quarantine run id did not parse: {parsed_run!r}')
        parsed_quarantine = horsies.QuarantineId.parse(value.quarantine_id)
        if not isinstance(parsed_quarantine, horsies.Ok):
            raise AssertionError(f'the quarantine id did not parse: {parsed_quarantine!r}')
        quarantine_ref = surface_quarantine.ref(parsed_run.value)
        unblocked = await attempt.app.unblock(
            quarantine_ref, quarantine=parsed_quarantine.value, reason='surface: unblock'
        )
        match unblocked:
            case horsies.Applied():
                unblock_text = 'Applied'
            case horsies.AlreadyInTargetState():
                unblock_text = 'AlreadyInTargetState'
            case horsies.NotApplied(reason=refusal):
                unblock_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                unblock_text = type(other).__name__

        move_target = await attempt.app.start(surface_versioned_1, Label(label=f'{value.quarantine_run_id}:move'))
        match move_target:
            case horsies.Started(run=move_run):
                pass
            case other:
                raise AssertionError(f'attempt.app.start for the move target answered {other!r}')
        moved = await attempt.app.move_to_version(move_run, version=2, reason='surface: move')
        match moved:
            case horsies.VersionMoveRecorded():
                move_text = 'VersionMoveRecorded'
            case horsies.NotApplied(reason=refusal):
                move_text = f'NotApplied:{type(refusal).__name__}'
            case other:
                move_text = type(other).__name__

        return horsies.Ok(
            CommandReport(
                cancel_task=cancel_task_text,
                cancel_workflow=cancel_workflow_text,
                pause=pause_text,
                resume=resume_text,
                unblock=unblock_text,
                fail=fail_text,
                request_end=request_end_text,
                move_to_version=move_text,
                moved_run_id=move_run.id.to_text(),
            )
        )

    definitions = horsies.Definitions(
        tasks=(surface_echo, surface_decline, surface_pub_task, surface_origin_task, surface_commands),
        workflows=(
            surface_graph,
            surface_quick,
            surface_versioned_1,
            surface_versioned_2,
            surface_quarantine,
            surface_publisher,
            surface_flow,
            surface_admin_flow,
        ),
    )
    return Program(
        definitions=definitions,
        surface_echo=surface_echo,
        surface_decline=surface_decline,
        surface_pub_task=surface_pub_task,
        surface_origin_task=surface_origin_task,
        surface_commands=surface_commands,
        surface_graph=surface_graph,
        surface_quick=surface_quick,
        surface_versioned_1=surface_versioned_1,
        surface_versioned_2=surface_versioned_2,
        surface_quarantine=surface_quarantine,
        surface_publisher=surface_publisher,
        surface_flow=surface_flow,
        surface_admin_flow=surface_admin_flow,
    )


def _worker() -> horsies.Worker:
    return mixed_worker('surface-ops', isolated=ISO_PROCESSES, shared_seats=SHARED_SEATS)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name == 'app_shared_async':
        return worker_app(program().definitions, _worker())
    raise AttributeError(name)
