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

import perennial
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
SHORT = perennial.Retention.days(1)
KEYED_CLASS = perennial.Retention.days(2)
PROBE_CLASS = perennial.Retention.days(3)
FOREVER = perennial.Retention.forever()
KEY_KEEP = timedelta(days=20)
SIGNAL_NAME: Final = 'ret01_go'


@perennial.signal(SIGNAL_NAME, buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(perennial.Signal):
    label: str


@dataclass(frozen=True)
class RetIn:
    label: str


@dataclass(frozen=True)
class RetOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    short_task: perennial.Task[RetIn, RetOut, Never]
    forever_task: perennial.Task[RetIn, RetOut, Never]
    probe_task: perennial.Task[RetIn, RetOut, Never]
    keyed_task: perennial.Task[RetIn, RetOut, Never]
    quick_task: perennial.Task[RetIn, RetOut, Never]
    lone_flow: perennial.DurableFunction[RetIn, RetOut, Never]
    keyed_flow: perennial.DurableFunction[RetIn, RetOut, Never]
    hold: perennial.DurableFunction[RetIn, RetOut, Never]
    parent: perennial.DurableFunction[RetIn, RetOut, Never]


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    async def task_body(attempt: perennial.AsyncAttempt, value: RetIn) -> perennial.TaskResult[RetOut]:
        _ = attempt
        return perennial.Ok(RetOut(label=value.label))

    async def flow_body(ctx: perennial.AsyncWorkflowContext, value: RetIn) -> perennial.WorkflowResult[RetOut]:
        _ = ctx
        return perennial.Ok(RetOut(label=value.label))

    task_body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': RetIn, 'return': perennial.TaskResult[RetOut]}
    flow_body.__annotations__ = {
        'ctx': perennial.AsyncWorkflowContext,
        'value': RetIn,
        'return': perennial.WorkflowResult[RetOut],
    }
    short_task = perennial.task(
        'ret01_short_task', execution=execution, timeout=BODY_TIMEOUT, retention=SHORT
    )(task_body)
    forever_task = perennial.task(
        'ret01_forever_task', execution=execution, timeout=BODY_TIMEOUT, retention=FOREVER
    )(task_body)

    async def probe_body(attempt: perennial.AsyncAttempt, value: RetIn) -> perennial.TaskResult[RetOut]:
        await ledger.record_start_async('ret01_probe', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async('ret01_probe')
        if closed is not None:
            raise RuntimeError(f'ret01_probe {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('ret01_probe', value.label, facts_of(attempt))
        return perennial.Ok(RetOut(label=value.label))

    probe_body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': RetIn, 'return': perennial.TaskResult[RetOut]}
    probe_task = perennial.task(
        'ret01_probe', execution=execution, timeout=GATED_BODY_TIMEOUT, retention=PROBE_CLASS
    )(probe_body)

    async def keyed_body(attempt: perennial.AsyncAttempt, value: RetIn) -> perennial.TaskResult[RetOut]:
        await ledger.record_start_async('ret01_keyed_task', value.label, facts_of(attempt))
        return perennial.Ok(RetOut(label=value.label))

    keyed_body.__annotations__ = {'attempt': perennial.AsyncAttempt, 'value': RetIn, 'return': perennial.TaskResult[RetOut]}
    keyed_task = perennial.task(
        'ret01_keyed_task', execution=execution, timeout=BODY_TIMEOUT, retention=SHORT
    )(keyed_body)
    quick_task = perennial.task(
        'ret01_quick_task', execution=execution, timeout=BODY_TIMEOUT, retention=PROBE_CLASS
    )(task_body)
    lone_flow = perennial.durable_function(
        'ret01_lone', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), retention=SHORT
    )(flow_body)
    keyed_flow = perennial.durable_function(
        'ret01_keyed_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), retention=KEYED_CLASS
    )(flow_body)

    async def hold_body(ctx: perennial.AsyncWorkflowContext, value: RetIn) -> perennial.WorkflowResult[RetOut]:
        match await ctx.wait(Go.arrival(match_key=value.label), until=HOLD_WINDOW):
            case perennial.SignalReceived():
                return perennial.Ok(RetOut(label=value.label))
            case perennial.TimeReached():
                raise RuntimeError(f'ret01_hold {value.label}: no signal within {HOLD_WINDOW}')

    hold_body.__annotations__ = {
        'ctx': perennial.AsyncWorkflowContext,
        'value': RetIn,
        'return': perennial.WorkflowResult[RetOut],
    }
    hold = perennial.durable_function(
        'ret01_hold', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), retention=SHORT,
        signals=(Go,),
    )(hold_body)

    async def parent_body(ctx: perennial.AsyncWorkflowContext, value: RetIn) -> perennial.WorkflowResult[RetOut]:
        await ctx.start_child(hold, value, when_parent_ends=perennial.ChildAtParentEnd.KEEP_RUNNING)
        return perennial.Ok(RetOut(label=value.label))

    parent_body.__annotations__ = {
        'ctx': perennial.AsyncWorkflowContext,
        'value': RetIn,
        'return': perennial.WorkflowResult[RetOut],
    }
    parent = perennial.durable_function(
        'ret01_parent', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), retention=SHORT,
        other_targets=(hold,),
    )(parent_body)

    definitions = perennial.Definitions(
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


def _app() -> perennial.AsyncPerennial:
    return worker_app(program().definitions, mixed_worker('ret01-worker', isolated=1, shared_seats=4))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_shared_async':
            return _app()
        case _:
            raise AttributeError(name)
