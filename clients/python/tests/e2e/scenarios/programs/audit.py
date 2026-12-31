# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-03: supplier audit.

Graph audit_suppliers runs eight child workflow runs, five child graphs and three child durable functions, each
built to end one way, then a node `tally` that waits for every child to end and reports how each one ended:
- g_ok (graph): completes.
- g_join (graph): a node fails with a declared error, so the end join cannot hold: EndJoinNotMet.
- g_failed (graph): waits for a signal; the operator fails it: FAILED_BY_OPERATOR.
- g_cancel (graph): waits for a signal; the operator cancels it: CANCELLED_BY_OPERATOR.
- g_late (graph): a sleep node of 30 s under a child deadline of 3 s: WORKFLOW_RUN_DEADLINE_PASSED.
- d_failed (durable): returns the failed outcome of a step that raised: FAILED_OUTCOME_RETURNED.
- d_cancel (durable): waits for a signal; the operator cancels it: CANCELLED_BY_OPERATOR.
- d_late (durable): waits for a signal under a child deadline of 3 s: WORKFLOW_RUN_DEADLINE_PASSED.

`program(mode)` builds the definitions with every part on one seat mode (async bodies: isolated or shared_async);
`app_<mode>` is the worker app (locator `tests.e2e.scenarios.programs.audit:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

HOLD_WINDOW: Final = timedelta(minutes=5)
"""The wait of a child that holds for an operator: far above the run time of the scenario."""
CHILD_DEADLINE: Final = timedelta(seconds=3)
NAP: Final = timedelta(seconds=30)
"""The sleep node of g_late: far above `CHILD_DEADLINE`, so only the deadline ends the child."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 2
AUDIT_ID: Final = 'audit'
"""The business key of the tally effect."""

GRAPH_CHILDREN: Final = ('g_ok', 'g_join', 'g_failed', 'g_cancel', 'g_late')
DURABLE_CHILDREN: Final = ('d_failed', 'd_cancel', 'd_late')


@dataclass(frozen=True)
class AuditIn:
    audit_id: str


@dataclass(frozen=True)
class ChildIn:
    name: str


@dataclass(frozen=True)
class WorkDone:
    name: str


@dataclass(frozen=True)
class TallyIn:
    audit_id: str
    graph_names: tuple[str, ...]
    graph_outcomes: tuple[perennial.sets.GraphChildNodeOutcome[WorkDone], ...]
    durable_names: tuple[str, ...]
    durable_outcomes: tuple[perennial.sets.NodeOutcome[WorkDone, Never], ...]


@dataclass(frozen=True)
class Tally:
    """How each child ended: (child, end text) in the order of the nodes (graph children, then durable children)."""

    audit_id: str
    ends: tuple[tuple[str, str], ...]


class BadWork(perennial.Error, code='BAD_WORK'):
    name: str


@perennial.signal('cmp03_hold', buffer_limit=1)
@dataclass(frozen=True)
class Hold(perennial.Signal[Never]):
    reason: str


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The end text that `Tally` carries: the end kind and its exact code (`COMPLETED` has none)."""
    match outcome:
        case perennial.Completed():
            return 'COMPLETED'
        case perennial.NotCompleted(perennial.EndJoinNotMet()):
            return 'FAILED EndJoinNotMet'
        case perennial.NotCompleted(perennial.BuiltInFailure(code=code)):
            return f'FAILED {code.value}'
        case perennial.NotCompleted(perennial.FailedOutcomeReturned() as returned):
            return f'FAILED {returned.code.value}'
        case perennial.NotCompleted(perennial.Cancelled(code=code)):
            return f'CANCELLED {code.value}'
        case perennial.NotCompleted(perennial.DeadlinePassed(code=code)):
            return f'DEADLINE_PASSED {code.value}'
        case _:
            return f'OTHER {outcome!r}'


def tally_of(value: TallyIn) -> Tally:
    ends = [(name, describe(outcome)) for name, outcome in zip(value.graph_names, value.graph_outcomes, strict=True)]
    ends += [(name, describe(outcome)) for name, outcome in zip(value.durable_names, value.durable_outcomes, strict=True)]
    return Tally(audit_id=value.audit_id, ends=tuple(ends))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    audit_suppliers: perennial.Graph[AuditIn, Tally]
    ok_graph: perennial.Graph[ChildIn, WorkDone]
    join_graph: perennial.Graph[ChildIn, WorkDone]
    hold_graph: perennial.Graph[ChildIn, WorkDone]
    nap_graph: perennial.Graph[ChildIn, WorkDone]
    fail_durable: perennial.DurableFunction[ChildIn, WorkDone, Never]
    hold_durable: perennial.DurableFunction[ChildIn, WorkDone, Never]
    ok_work: perennial.Task[ChildIn, WorkDone, Any]
    bad_work: perennial.Task[ChildIn, WorkDone, BadWork]
    explode: perennial.Task[ChildIn, WorkDone, Any]
    tally_task: perennial.Task[TallyIn, Tally, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    assert not mode.blocking, 'CMP-03 runs on async bodies (isolated and shared_async)'

    @perennial.task('cmp03_ok_work', execution=execution, timeout=BODY_TIMEOUT)
    async def ok_work(attempt: perennial.AsyncAttempt, value: ChildIn) -> perennial.TaskResult[WorkDone]:
        return perennial.Ok(WorkDone(name=value.name))

    @perennial.task('cmp03_bad_work', execution=execution, timeout=BODY_TIMEOUT)
    async def bad_work(attempt: perennial.AsyncAttempt, value: ChildIn) -> perennial.TaskResult[WorkDone, BadWork]:
        return perennial.Err(BadWork(name=value.name))

    @perennial.task('cmp03_explode', execution=execution, timeout=BODY_TIMEOUT)
    async def explode(attempt: perennial.AsyncAttempt, value: ChildIn) -> perennial.TaskResult[WorkDone]:
        raise RuntimeError(f'explode {value.name} on purpose')

    @perennial.task('cmp03_tally', execution=execution, timeout=BODY_TIMEOUT)
    async def tally_task(attempt: perennial.AsyncAttempt, value: TallyIn) -> perennial.TaskResult[Tally]:
        await ledger.record_start_async('tally', value.audit_id, facts_of(attempt))
        await ledger.apply_effect_async('tally', value.audit_id, facts_of(attempt))
        return perennial.Ok(tally_of(value))

    check_inputs = (ChildIn(name='check'),)

    @perennial.graph('cmp03_ok_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check_inputs)
    def ok_graph(g: perennial.GraphBuilder, value: ChildIn) -> perennial.GraphEnd[WorkDone]:
        work = g.task('work', ok_work, value)
        return g.end(output=work, completes_when=perennial.AllOf(work))

    @perennial.graph('cmp03_join_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check_inputs)
    def join_graph(g: perennial.GraphBuilder, value: ChildIn) -> perennial.GraphEnd[WorkDone]:
        bad = g.task('bad', bad_work, value)
        seal = g.task('seal', ok_work, value, waits_for=perennial.AllOf(bad))
        return g.end(output=seal, completes_when=perennial.AllOf(seal))

    @perennial.graph(
        'cmp03_hold_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check_inputs,
        signals=(Hold,),
    )
    def hold_graph(g: perennial.GraphBuilder, value: ChildIn) -> perennial.GraphEnd[WorkDone]:
        hold = g.signal_wait('hold', Hold, until=HOLD_WINDOW)
        finish = g.task('finish', ok_work, value, waits_for=perennial.AllOf(hold))
        return g.end(output=finish, completes_when=perennial.AllOf(finish))

    @perennial.graph('cmp03_nap_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), check_inputs=check_inputs)
    def nap_graph(g: perennial.GraphBuilder, value: ChildIn) -> perennial.GraphEnd[WorkDone]:
        nap = g.sleep('nap', NAP)
        finish = g.task('finish', ok_work, value, waits_for=perennial.AllOf(nap))
        return g.end(output=finish, completes_when=perennial.AllOf(finish))

    @perennial.durable_function('cmp03_fail_durable', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def fail_durable(ctx: perennial.AsyncWorkflowContext, value: ChildIn) -> perennial.WorkflowResult[WorkDone]:
        match await ctx.run_step(explode, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function(
        'cmp03_hold_durable', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Hold,)
    )
    async def hold_durable(ctx: perennial.AsyncWorkflowContext, value: ChildIn) -> perennial.WorkflowResult[WorkDone]:
        match await ctx.wait(Hold.arrival(), until=HOLD_WINDOW):
            case perennial.SignalReceived():
                return perennial.Ok(WorkDone(name=value.name))
            case perennial.TimeReached():
                return perennial.Ok(WorkDone(name=f'{value.name} expired'))

    @perennial.graph(
        'cmp03_audit_suppliers', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(AuditIn(audit_id='check'),),
    )
    def audit_suppliers(g: perennial.GraphBuilder, value: AuditIn) -> perennial.GraphEnd[Tally]:
        g_ok = g.child('g_ok', ok_graph, ChildIn(name='g_ok'))
        g_join = g.child('g_join', join_graph, ChildIn(name='g_join'))
        g_failed = g.child('g_failed', hold_graph, ChildIn(name='g_failed'))
        g_cancel = g.child('g_cancel', hold_graph, ChildIn(name='g_cancel'))
        g_late = g.child('g_late', nap_graph, ChildIn(name='g_late'), deadline=CHILD_DEADLINE)
        d_failed = g.child('d_failed', fail_durable, ChildIn(name='d_failed'))
        d_cancel = g.child('d_cancel', hold_durable, ChildIn(name='d_cancel'))
        d_late = g.child('d_late', hold_durable, ChildIn(name='d_late'), deadline=CHILD_DEADLINE)
        graph_nodes = (g_ok, g_join, g_failed, g_cancel, g_late)
        durable_nodes = (d_failed, d_cancel, d_late)
        tally = g.task(
            'tally', tally_task,
            TallyIn(
                audit_id=value.audit_id, graph_names=GRAPH_CHILDREN,
                graph_outcomes=perennial.outcomes_of(graph_nodes),
                durable_names=DURABLE_CHILDREN, durable_outcomes=perennial.outcomes_of(durable_nodes),
            ),
            waits_for=perennial.AllOf(*[node.ended() for node in (*graph_nodes, *durable_nodes)]),
        )
        return g.end(output=tally, completes_when=perennial.AllOf(tally))

    definitions = perennial.Definitions(
        tasks=(ok_work, bad_work, explode, tally_task),
        workflows=(audit_suppliers, ok_graph, join_graph, hold_graph, nap_graph, fail_durable, hold_durable),
    )
    return Program(
        mode=mode, definitions=definitions, audit_suppliers=audit_suppliers, ok_graph=ok_graph, join_graph=join_graph,
        hold_graph=hold_graph, nap_graph=nap_graph, fail_durable=fail_durable, hold_durable=hold_durable,
        ok_work=ok_work, bad_work=bad_work, explode=explode, tally_task=tally_task,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'cmp03-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async)."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
