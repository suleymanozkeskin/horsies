"""Scenario RET-01: retention under a running worker.

The short task and workflow classes keep one day, the keyed workflow class two days and the forever task class
forever. The workflow `ret01_parent` starts `ret01_hold` with `ChildAtParentEnd.KEEP_RUNNING` and ends while its
child waits for the signal `ret01_go`. The workflow `ret01_lone` of the short class has no child: it ends in the
same range as the parent. The task `ret01_keyed_task` records its start in the ledger.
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
    facts_of,
    mixed_worker,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(days=60)
HOLD_WINDOW: Final = timedelta(days=30)
SHORT = horsies.Retention.days(1)
KEYED_CLASS = horsies.Retention.days(2)
PROBE_CLASS = horsies.Retention.days(3)
FOREVER = horsies.Retention.forever()
KEY_KEEP = timedelta(days=20)
SIGNAL_NAME: Final = 'ret01_go'


@horsies.signal(SIGNAL_NAME, buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(horsies.Signal):
    label: str


@dataclass(frozen=True)
class RetIn:
    label: str


@dataclass(frozen=True)
class RetOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    short_task: horsies.Task[RetIn, RetOut, Never]
    forever_task: horsies.Task[RetIn, RetOut, Never]
    probe_task: horsies.Task[RetIn, RetOut, Never]
    keyed_task: horsies.Task[RetIn, RetOut, Never]
    quick_task: horsies.Task[RetIn, RetOut, Never]
    lone_flow: horsies.DurableFunction[RetIn, RetOut, Never]
    keyed_flow: horsies.DurableFunction[RetIn, RetOut, Never]
    hold: horsies.DurableFunction[RetIn, RetOut, Never]
    parent: horsies.DurableFunction[RetIn, RetOut, Never]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    async def task_body(attempt: horsies.AsyncAttempt, value: RetIn) -> horsies.TaskResult[RetOut]:
        _ = attempt
        return horsies.Ok(RetOut(label=value.label))

    async def flow_body(ctx: horsies.AsyncWorkflowContext, value: RetIn) -> horsies.WorkflowResult[RetOut]:
        _ = ctx
        return horsies.Ok(RetOut(label=value.label))

    task_body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': RetIn, 'return': horsies.TaskResult[RetOut]}
    flow_body.__annotations__ = {
        'ctx': horsies.AsyncWorkflowContext,
        'value': RetIn,
        'return': horsies.WorkflowResult[RetOut],
    }
    short_task = horsies.task(
        'ret01_short_task', execution=execution, timeout=BODY_TIMEOUT, retention=SHORT
    )(task_body)
    forever_task = horsies.task(
        'ret01_forever_task', execution=execution, timeout=BODY_TIMEOUT, retention=FOREVER
    )(task_body)

    async def probe_body(attempt: horsies.AsyncAttempt, value: RetIn) -> horsies.TaskResult[RetOut]:
        await ledger.record_start_async('ret01_probe', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async('ret01_probe')
        if closed is not None:
            raise RuntimeError(f'ret01_probe {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('ret01_probe', value.label, facts_of(attempt))
        return horsies.Ok(RetOut(label=value.label))

    probe_body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': RetIn, 'return': horsies.TaskResult[RetOut]}
    probe_task = horsies.task(
        'ret01_probe', execution=execution, timeout=GATED_BODY_TIMEOUT, retention=PROBE_CLASS
    )(probe_body)

    async def keyed_body(attempt: horsies.AsyncAttempt, value: RetIn) -> horsies.TaskResult[RetOut]:
        await ledger.record_start_async('ret01_keyed_task', value.label, facts_of(attempt))
        return horsies.Ok(RetOut(label=value.label))

    keyed_body.__annotations__ = {'attempt': horsies.AsyncAttempt, 'value': RetIn, 'return': horsies.TaskResult[RetOut]}
    keyed_task = horsies.task(
        'ret01_keyed_task', execution=execution, timeout=BODY_TIMEOUT, retention=SHORT
    )(keyed_body)
    quick_task = horsies.task(
        'ret01_quick_task', execution=execution, timeout=BODY_TIMEOUT, retention=PROBE_CLASS
    )(task_body)
    lone_flow = horsies.durable_function(
        'ret01_lone', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, retention=SHORT
    )(flow_body)
    keyed_flow = horsies.durable_function(
        'ret01_keyed_flow', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, retention=KEYED_CLASS
    )(flow_body)

    async def hold_body(ctx: horsies.AsyncWorkflowContext, value: RetIn) -> horsies.WorkflowResult[RetOut]:
        match await ctx.wait_first(Go.arrival(match_key=value.label), until=HOLD_WINDOW):
            case horsies.First(horsies.SignalReceived()):
                return horsies.Ok(RetOut(label=value.label))
            case horsies.TimeReached():
                raise RuntimeError(f'ret01_hold {value.label}: no signal within {HOLD_WINDOW}')
            case other:
                raise AssertionError(f'ret01_hold {value.label}: wait_first gave {other}')

    hold_body.__annotations__ = {
        'ctx': horsies.AsyncWorkflowContext,
        'value': RetIn,
        'return': horsies.WorkflowResult[RetOut],
    }
    hold = horsies.durable_function(
        'ret01_hold', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, retention=SHORT,
        signals=(Go,),
    )(hold_body)

    async def parent_body(ctx: horsies.AsyncWorkflowContext, value: RetIn) -> horsies.WorkflowResult[RetOut]:
        await ctx.start_child(hold, value, when_parent_ends=horsies.ChildAtParentEnd.KEEP_RUNNING)
        return horsies.Ok(RetOut(label=value.label))

    parent_body.__annotations__ = {
        'ctx': horsies.AsyncWorkflowContext,
        'value': RetIn,
        'return': horsies.WorkflowResult[RetOut],
    }
    parent = horsies.durable_function(
        'ret01_parent', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, retention=SHORT,
        other_targets=(hold,),
    )(parent_body)

    definitions = horsies.Definitions(
        tasks=(short_task, forever_task, probe_task, keyed_task, quick_task),
        workflows=(keyed_flow, hold, parent, lone_flow),
    )
    return Program(
        definitions=definitions,
        short_task=short_task,
        forever_task=forever_task,
        probe_task=probe_task,
        keyed_task=keyed_task,
        quick_task=quick_task,
        lone_flow=lone_flow,
        keyed_flow=keyed_flow,
        hold=hold,
        parent=parent,
    )


def _app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, mixed_worker('ret01-worker', isolated=1, shared_seats=4))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
