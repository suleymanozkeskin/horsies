# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-08: lost replies of write calls, on the test runtime.

- task `echo`: records its start and applies the effect `echo` under the label of its input;
- durable `quick`: returns its label at once;
- durable `collector` (signal `Nudge`): waits for two signals one after the other and returns its label;
- graph `one_node`: one node that runs `echo`.
The test process runs the bodies and records them in the ledger: it sets DATABASE_URL to the scenario database.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, facts_of

WORKFLOW_DEADLINE: Final = timedelta(hours=3)
NUDGE_WINDOW: Final = timedelta(hours=1)
"""The wait of `collector` for each signal: far above the time that the test clock advances."""


@horsies.signal('flt08_nudge', buffer_limit=4)
@dataclass(frozen=True)
class Nudge(horsies.Signal[Never]):
    note: str


@dataclass(frozen=True)
class Label:
    label: str


@dataclass(frozen=True)
class Done:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    echo: horsies.Task[Label, Done, Any]
    quick: horsies.DurableFunction[Label, Done, Any]
    collector: horsies.DurableFunction[Label, Done, Any]
    one_node: horsies.Graph[Label, Done]


@functools.cache
def program() -> Program:
    @horsies.task('flt08_echo', execution=horsies.Execution.ISOLATED, timeout=BODY_TIMEOUT)
    async def echo(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        await ledger.record_start_async('echo', value.label, facts_of(attempt))
        await ledger.apply_effect_async('echo', value.label, facts_of(attempt))
        return horsies.Ok(Done(label=value.label))

    @horsies.durable_function(
        'flt08_quick', version=1, execution=horsies.Execution.ISOLATED, deadline=WORKFLOW_DEADLINE
    )
    async def quick(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        return horsies.Ok(Done(label=value.label))

    @horsies.durable_function(
        'flt08_collector', version=1, execution=horsies.Execution.ISOLATED, deadline=WORKFLOW_DEADLINE,
        signals=(Nudge,),
    )
    async def collector(ctx: horsies.AsyncWorkflowContext, value: Label) -> horsies.WorkflowResult[Done]:
        for _ in range(2):
            match await ctx.wait(Nudge.arrival(), until=NUDGE_WINDOW):
                case horsies.SignalReceived():
                    pass
                case horsies.TimeReached():
                    return horsies.Ok(Done(label=f'{value.label} expired'))
        return horsies.Ok(Done(label=value.label))

    @horsies.graph(
        'flt08_one_node', version=1, execution=horsies.Execution.ISOLATED, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Label(label='check'),),
    )
    def one_node(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        node = g.task('echo', echo, value)
        return g.end(output=node, completes_when=horsies.AllOf(node))

    definitions = horsies.Definitions(tasks=(echo,), workflows=(quick, collector, one_node))
    return Program(definitions=definitions, echo=echo, quick=quick, collector=collector, one_node=one_node)
