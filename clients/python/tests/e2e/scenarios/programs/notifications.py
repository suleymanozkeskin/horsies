# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario HOK-01: order lifecycle notifications through end hooks.

Graph `shipment` (nodes `label` and `dispatch`) has a run end hook task `notify_graph_end` (its first attempt raises;
retry on UNHANDLED_EXCEPTION) and a node end hook task `notify_label` on `label` (it records its input and raises: a
hook failure). Durable function `order_flow` runs the step `charge` with a step end hook task `notify_charge`, waits
for a `Release` signal, and has two run end hooks: the durable function `audit_trail` and the task `slow_hook`.
`slow_hook` holds the one place of a `RunLimit(1, REFUSE)` and stands at the gate `hook` (retry on loss codes), so the
end hook of a second order is refused.

`order_flow` also starts the step `pack` (step end hook `notify_pack`); its body stands at a gate until a stop request
when `hold_pack` is set. Graph `late_graph` has one node with a first-attempt deadline on the queue `hok01_late`, and
graph `boom_graph` has one node whose body raises; each node has a node end hook.

Every hook body records the facts of its input in the ledger: the subject run, the subject's input and the end
(its kind, and the type of its outcome), so the scenario can compare them with the run it started.
`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app of that mode.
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
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

HOOK_GATE: Final = 'hook'
PACK_GATE: Final = 'hok01_pack_gate'
LATE_QUEUE: Final = horsies.Queue('hok01_late', priority=50)
RELEASE_WINDOW: Final = timedelta(minutes=5)
"""The bound of the Release wait: far above the scenario's run time, so only a signal or a cancel ends the wait."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 8


@dataclass(frozen=True)
class ShipIn:
    order_id: str
    label_fails: bool


@dataclass(frozen=True)
class Labelled:
    order_id: str


@dataclass(frozen=True)
class Dispatched:
    order_id: str


@dataclass(frozen=True)
class OrderIn:
    order_id: str
    hold_pack: bool = False


@dataclass(frozen=True)
class ChargeIn:
    order_id: str


@dataclass(frozen=True)
class Charged:
    order_id: str


@dataclass(frozen=True)
class Receipt:
    order_id: str


@dataclass(frozen=True)
class AuditIn:
    order_id: str
    end_kind: str
    outcome_tag: str
    cause: str


@dataclass(frozen=True)
class Audited:
    order_id: str


@dataclass(frozen=True)
class HookDone:
    hook: str


class LabelRefused(horsies.Error, code='LABEL_REFUSED'):
    order_id: str


@horsies.signal('release', buffer_limit=2, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Release(horsies.Signal):
    reason: str


def outcome_tag(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The type of an end, as a word: what a hook input says about how its subject ended."""
    match outcome:
        case horsies.Completed():
            return 'completed'
        case horsies.NotCompleted(reason=horsies.EndJoinNotMet()):
            return 'join_not_met'
        case horsies.NotCompleted(reason=horsies.Cancelled()):
            return 'cancelled'
        case horsies.NotCompleted(reason=horsies.DeadlinePassed()):
            return 'deadline_passed'
        case horsies.NotCompleted(reason=horsies.BuiltInFailure(code=code)):
            return code.value
        case horsies.NotCompleted():
            return 'not_completed'
        case LabelRefused():
            return 'label_refused'
        case _:
            return type(outcome).__name__


def outcome_cause(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type; the function inspects its type before reading its reason
    """The cause code of a non-completed end, or `outcome_tag` for other ends."""
    match outcome:
        case horsies.NotCompleted(reason=horsies.Cancelled(code=code)):
            return code.value
        case horsies.NotCompleted(reason=horsies.DeadlinePassed(code=code)):
            return code.value
        case horsies.NotCompleted(reason=horsies.BuiltInFailure(code=code)):
            return code.value
        case _:
            return outcome_tag(outcome)


def hook_key(run: horsies.WorkflowRunId, order_id: str, end_kind: str, tag: str) -> str:
    """The ledger key of a hook's input: the subject run, its input, the end kind and the type of the end."""
    return f'{run.to_text()}|{order_id}|{end_kind}|{tag}'


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    shipment: horsies.Graph[ShipIn, Dispatched]
    late_graph: horsies.Graph[ShipIn, Labelled]
    boom_graph: horsies.Graph[ShipIn, Labelled]
    order_flow: horsies.DurableFunction[OrderIn, Receipt, Any]
    audit_trail: horsies.DurableFunction[Any, Audited, Any]
    label_task: horsies.Task[ShipIn, Labelled, LabelRefused]
    dispatch_task: horsies.Task[ShipIn, Dispatched, Any]
    charge_task: horsies.Task[ChargeIn, Charged, Any]
    pack_task: horsies.Task[OrderIn, Charged, Any]
    late_label_task: horsies.Task[ShipIn, Labelled, Any]
    boom_label_task: horsies.Task[ShipIn, Labelled, Any]
    notify_graph_end: horsies.Task[Any, HookDone, Any]
    notify_label: horsies.Task[Any, HookDone, Any]
    notify_charge: horsies.Task[Any, HookDone, Any]
    notify_pack: horsies.Task[Any, HookDone, Any]
    notify_late: horsies.Task[Any, HookDone, Any]
    notify_boom: horsies.Task[Any, HookDone, Any]
    slow_hook: horsies.Task[Any, HookDone, Any]
    audit_step: horsies.Task[AuditIn, Audited, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution

    @horsies.task('hok01_label', execution=execution, timeout=BODY_TIMEOUT)
    async def label_task(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Labelled, LabelRefused]:
        await ledger.record_start_async('label', value.order_id, facts_of(attempt))
        if value.label_fails:
            return horsies.Err(LabelRefused(order_id=value.order_id))
        await ledger.apply_effect_async('label', value.order_id, facts_of(attempt))
        return horsies.Ok(Labelled(order_id=value.order_id))

    @horsies.task('hok01_dispatch', execution=execution, timeout=BODY_TIMEOUT)
    async def dispatch_task(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Dispatched]:
        await ledger.record_start_async('dispatch', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('dispatch', value.order_id, facts_of(attempt))
        return horsies.Ok(Dispatched(order_id=value.order_id))

    @horsies.task('hok01_charge', execution=execution, timeout=BODY_TIMEOUT)
    async def charge_task(attempt: horsies.AsyncAttempt, value: ChargeIn) -> horsies.TaskResult[Charged]:
        await ledger.record_start_async('charge', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('charge', value.order_id, facts_of(attempt))
        return horsies.Ok(Charged(order_id=value.order_id))

    @horsies.task(
        'hok01_notify_graph_end', execution=execution, timeout=BODY_TIMEOUT,
        retry=horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(horsies.BuiltInCode.UNHANDLED_EXCEPTION,)),
    )
    async def notify_graph_end(
        attempt: horsies.AsyncAttempt, value: horsies.RunEndHookInput[ShipIn, Dispatched, Never]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('graph_hook', value.input.order_id, facts_of(attempt))
        if attempt.number == 1:
            raise RuntimeError('the first attempt of the graph end hook fails')
        key = hook_key(value.run.id, value.input.order_id, value.end_kind.value, outcome_tag(value.end))
        await ledger.apply_effect_async('graph_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='graph_end'))

    @horsies.task('hok01_notify_label', execution=execution, timeout=BODY_TIMEOUT)
    async def notify_label(
        attempt: horsies.AsyncAttempt, value: horsies.StepEndHookInput[ShipIn, Labelled, LabelRefused]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('label_hook', value.input.order_id, facts_of(attempt))
        key = f'{value.run_id.to_text()}|{value.step}|{value.input.order_id}|{value.end_kind.value}|{outcome_tag(value.end)}'
        await ledger.apply_effect_async('label_hook', key, facts_of(attempt))
        raise RuntimeError('the label hook always fails')

    @horsies.task('hok01_notify_charge', execution=execution, timeout=BODY_TIMEOUT)
    async def notify_charge(
        attempt: horsies.AsyncAttempt, value: horsies.StepEndHookInput[ChargeIn, Charged, Never]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('charge_hook', value.input.order_id, facts_of(attempt))
        key = f'{value.run_id.to_text()}|{value.step}|{value.input.order_id}|{value.end_kind.value}|{outcome_tag(value.end)}'
        await ledger.apply_effect_async('charge_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='charge'))

    @horsies.task(
        'hok01_slow_hook', execution=execution, timeout=GATED_BODY_TIMEOUT,
        retry=horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES),
        run_limit=horsies.RunLimit('hok01_hook_place', initial_max_open=1, when_full=horsies.WhenFull.REFUSE),
    )
    async def slow_hook(
        attempt: horsies.AsyncAttempt, value: horsies.RunEndHookInput[OrderIn, Receipt, Any]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('slow_hook', value.input.order_id, facts_of(attempt))
        closed = await ledger.wait_gate_async(HOOK_GATE)
        if closed is not None:
            raise RuntimeError(f'slow_hook: the gate {closed.gate} was never opened')
        key = hook_key(value.run.id, value.input.order_id, value.end_kind.value, outcome_tag(value.end))
        await ledger.apply_effect_async('slow_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='slow'))

    @horsies.task('hok01_pack', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def pack_task(attempt: horsies.AsyncAttempt, value: OrderIn) -> horsies.TaskResult[Charged]:
        await ledger.record_start_async('pack', value.order_id, facts_of(attempt))
        if value.hold_pack:
            closed = await ledger.wait_gate_or_stop_async(
                f'{PACK_GATE}:{value.order_id}', lambda: isinstance(attempt.stop_request(), horsies.StopRequested)
            )
            match closed:
                case ledger.GateStopped():
                    request = attempt.stop_request()
                    if isinstance(request, horsies.StopRequested):
                        return request
                    raise RuntimeError('pack stopped with no stop request')
                case ledger.GateTimedOut():
                    raise RuntimeError(f'pack {value.order_id}: gate timed out')
                case None:
                    pass  # The test opened the gate.
        await ledger.apply_effect_async('pack', value.order_id, facts_of(attempt))
        return horsies.Ok(Charged(order_id=value.order_id))

    @horsies.task('hok01_late_label', execution=execution, timeout=BODY_TIMEOUT, queue=LATE_QUEUE)
    async def late_label_task(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Labelled]:
        await ledger.record_start_async('late_label', value.order_id, facts_of(attempt))
        return horsies.Ok(Labelled(order_id=value.order_id))

    @horsies.task('hok01_boom_label', execution=execution, timeout=BODY_TIMEOUT)
    async def boom_label_task(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Labelled]:
        await ledger.record_start_async('boom_label', value.order_id, facts_of(attempt))
        raise RuntimeError('boom_label always fails')

    @horsies.task('hok01_notify_pack', execution=execution, timeout=BODY_TIMEOUT)
    async def notify_pack(
        attempt: horsies.AsyncAttempt, value: horsies.StepEndHookInput[OrderIn, Charged, Never]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('pack_hook', value.input.order_id, facts_of(attempt))
        key = f'{value.input.order_id}|{value.end_kind.value}|{outcome_tag(value.end)}'
        await ledger.apply_effect_async('pack_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='pack'))

    @horsies.task('hok01_notify_late', execution=execution, timeout=BODY_TIMEOUT)
    async def notify_late(
        attempt: horsies.AsyncAttempt, value: horsies.StepEndHookInput[ShipIn, Labelled, Never]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('late_hook', value.input.order_id, facts_of(attempt))
        key = f'{value.input.order_id}|{value.end_kind.value}|{outcome_tag(value.end)}'
        await ledger.apply_effect_async('late_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='late'))

    @horsies.task('hok01_notify_boom', execution=execution, timeout=BODY_TIMEOUT)
    async def notify_boom(
        attempt: horsies.AsyncAttempt, value: horsies.StepEndHookInput[ShipIn, Labelled, Never]
    ) -> horsies.TaskResult[HookDone]:
        await ledger.record_start_async('boom_hook', value.input.order_id, facts_of(attempt))
        key = f'{value.input.order_id}|{value.end_kind.value}|{outcome_tag(value.end)}'
        await ledger.apply_effect_async('boom_hook', key, facts_of(attempt))
        return horsies.Ok(HookDone(hook='boom'))

    @horsies.task('hok01_audit_step', execution=execution, timeout=BODY_TIMEOUT)
    async def audit_step(attempt: horsies.AsyncAttempt, value: AuditIn) -> horsies.TaskResult[Audited]:
        await ledger.record_start_async('audit', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async(
            'audit', f'{value.order_id}:{value.end_kind}:{value.outcome_tag}:{value.cause}', facts_of(attempt)
        )
        return horsies.Ok(Audited(order_id=value.order_id))

    @horsies.durable_function('hok01_audit_trail', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def audit_trail(
        ctx: horsies.AsyncWorkflowContext, value: horsies.RunEndHookInput[OrderIn, Receipt, Any]
    ) -> horsies.WorkflowResult[Audited, Any]:
        audit = AuditIn(
            order_id=value.input.order_id,
            end_kind=value.end_kind.value,
            outcome_tag=outcome_tag(value.end),
            cause=outcome_cause(value.end),
        )
        match await ctx.run_step(audit_step, audit):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function(
        'hok01_order_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Release,),
        end_hooks=(horsies.EndHook.workflow(audit_trail), horsies.EndHook.task(slow_hook)),
        other_targets=(charge_task, pack_task),
    )
    async def order_flow(ctx: horsies.AsyncWorkflowContext, value: OrderIn) -> horsies.WorkflowResult[Receipt, Any]:
        charge = ChargeIn(order_id=value.order_id)
        match await ctx.run_step(charge_task, charge, end_hooks=(horsies.EndHook.task(notify_charge),)):
            case horsies.Completed():
                pass
            case horsies.NotCompleted() as failure:
                return failure
        _ = await ctx.start_step(pack_task, value, end_hooks=(horsies.EndHook.task(notify_pack),))
        match await ctx.wait_first(Release.arrival(match_key=value.order_id), until=RELEASE_WINDOW):
            case horsies.First(horsies.SignalReceived()):
                return horsies.Ok(Receipt(order_id=value.order_id))
            case horsies.TimeReached():
                raise RuntimeError(f'{value.order_id}: no Release within the bound')

    @horsies.graph(
        'hok01_shipment', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(ShipIn(order_id='check', label_fails=False), ShipIn(order_id='check', label_fails=True)),
        end_hooks=(horsies.EndHook.task(notify_graph_end),),
    )
    def shipment(g: horsies.GraphBuilder, value: ShipIn) -> horsies.GraphEnd[Dispatched]:
        label = g.task('label', label_task, value, end_hooks=(horsies.EndHook.task(notify_label),))
        dispatch = g.task('dispatch', dispatch_task, value, waits_for=horsies.AllOf(label))
        return g.end(output=dispatch, completes_when=horsies.AllOf(dispatch))

    @horsies.graph(
        'hok01_late_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(ShipIn(order_id='check', label_fails=False),),
    )
    def late_graph(g: horsies.GraphBuilder, value: ShipIn) -> horsies.GraphEnd[Labelled]:
        late = g.task(
            'late_label', late_label_task, value,
            deadline=horsies.Deadline.first_attempt(timedelta(seconds=1)),
            end_hooks=(horsies.EndHook.task(notify_late),),
        )
        return g.end(output=late, completes_when=horsies.AllOf(late))

    @horsies.graph(
        'hok01_boom_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(ShipIn(order_id='check', label_fails=False),),
    )
    def boom_graph(g: horsies.GraphBuilder, value: ShipIn) -> horsies.GraphEnd[Labelled]:
        boom = g.task('boom_label', boom_label_task, value, end_hooks=(horsies.EndHook.task(notify_boom),))
        return g.end(output=boom, completes_when=horsies.AllOf(boom))

    definitions = horsies.Definitions(
        tasks=(
            label_task, dispatch_task, charge_task, pack_task, late_label_task, boom_label_task,
            notify_graph_end, notify_label, notify_charge, notify_pack, notify_late, notify_boom, slow_hook,
            audit_step,
        ),
        workflows=(shipment, late_graph, boom_graph, order_flow, audit_trail),
    )
    return Program(
        mode=mode, definitions=definitions, shipment=shipment, late_graph=late_graph, boom_graph=boom_graph,
        order_flow=order_flow,
        audit_trail=audit_trail, label_task=label_task, dispatch_task=dispatch_task, charge_task=charge_task,
        pack_task=pack_task, late_label_task=late_label_task, boom_label_task=boom_label_task,
        notify_graph_end=notify_graph_end, notify_label=notify_label, notify_charge=notify_charge,
        notify_pack=notify_pack, notify_late=notify_late, notify_boom=notify_boom, slow_hook=slow_hook,
        audit_step=audit_step,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'hok01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
