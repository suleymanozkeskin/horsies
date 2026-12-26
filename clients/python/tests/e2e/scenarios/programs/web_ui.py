"""Scenario OBS-04: a small graph and durable program read through the web UI JSON routes.

Graph `obs04_graph(label)` waits for the signal `obs04_go` at node `approval` (until 30 s), sleeps 1 s at node `nap`,
runs the child durable function `obs04_child` at node `child`, and runs the task `obs04_step` at node `finish`.
`obs04_child` runs one step of the same task. `obs04_bad` raises at once and quarantines with `WORKFLOW_CODE_RAISED`.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
APPROVAL_WINDOW: Final = timedelta(seconds=30)
NAP: Final = timedelta(seconds=1)
SIGNAL_NAME: Final = 'obs04_go'
HELD_GATE: Final = 'obs04_held'
HELD_STEP_TIMEOUT: Final = timedelta(seconds=45)
"""An inline step needs a timeout below the wake-up time limit (60 s by default). The test holds the step only while it
reads the state of the three wake-ups."""
SLEEPER_SLEEP: Final = timedelta(minutes=10)
"""Far above the scenario: the sleeper is read while it sleeps, and cancelled at the end."""
LIMIT_NAME: Final = 'obs04_limit'
CUT_CHUNK: Final = b'x' * 250
CUT_CHUNKS_WRITTEN: Final = 4
CUT_CHUNKS_STORED: Final = 2
CUT_LIMIT: Final = horsies.OutputLimit.at_most(1_000)
"""A stored chunk of 250 bytes takes 363: its header byte and its row count too. Two chunks take 726, a third would pass
1,000."""
BAD_LIMIT: Final = horsies.RunLimit(LIMIT_NAME, initial_max_open=1, when_full=horsies.WhenFull.WAIT)


@horsies.signal(SIGNAL_NAME, buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(horsies.Signal):
    label: str


@dataclass(frozen=True)
class WorkIn:
    label: str


@dataclass(frozen=True)
class WorkOut:
    label: str


@dataclass(frozen=True)
class Program:
    definitions: horsies.Definitions
    graph: horsies.Graph[WorkIn, WorkOut]
    wait_bad: horsies.Graph[WorkIn, WorkOut]
    child: horsies.DurableFunction[WorkIn, WorkOut, Never]
    bad: horsies.DurableFunction[WorkIn, WorkOut, Never]
    segment: horsies.DurableFunction[WorkIn, WorkOut, Never]
    segment_below: horsies.DurableFunction[WorkIn, WorkOut, Never]
    """3 recorded steps of a segment limit of 5: below the warning level of 4/5."""
    segment_at: horsies.DurableFunction[WorkIn, WorkOut, Never]
    """4 recorded steps of a segment limit of 5: at the warning level of 4/5."""
    held: horsies.DurableFunction[WorkIn, WorkOut, Never]
    """Its inline step stands at the gate `HELD_GATE`, so its wake-up keeps its seat."""
    sleeper: horsies.DurableFunction[WorkIn, WorkOut, Never]
    step: horsies.Task[WorkIn, WorkOut, Never]
    cut_output: horsies.Task[WorkIn, WorkOut, Never]
    """Writes `CUT_CHUNKS_WRITTEN` chunks of output; its output limit takes `CUT_CHUNKS_STORED` of them."""


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @horsies.task('obs04_step', execution=execution, timeout=BODY_TIMEOUT)
    async def step(attempt: horsies.AsyncAttempt, value: WorkIn) -> horsies.TaskResult[WorkOut]:
        _ = attempt
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.task('obs04_cut_output', execution=execution, timeout=BODY_TIMEOUT, output_limit=CUT_LIMIT)
    async def cut_output(attempt: horsies.AsyncAttempt, value: WorkIn) -> horsies.TaskResult[WorkOut]:
        for _ in range(CUT_CHUNKS_WRITTEN):
            await attempt.output.write(CUT_CHUNK)
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.durable_function('obs04_child', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def child(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        match await ctx.run_step(step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function(
        'obs04_bad', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, run_limit=BAD_LIMIT
    )
    async def bad(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        _ = ctx
        raise RuntimeError(f'obs04 failure for {value.label}')

    @horsies.durable_function(
        'obs04_segment', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, max_steps_per_segment=4
    )
    async def segment(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        for _ in range(4):
            await ctx.now()
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.durable_function(
        'obs04_segment_below', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, max_steps_per_segment=5
    )
    async def segment_below(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        for _ in range(3):
            await ctx.now()
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.durable_function(
        'obs04_segment_at', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, max_steps_per_segment=5
    )
    async def segment_at(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        for _ in range(4):
            await ctx.now()
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.task('obs04_held_step', execution=execution, timeout=HELD_STEP_TIMEOUT)
    async def held_step(attempt: horsies.AsyncAttempt, value: WorkIn) -> horsies.TaskResult[WorkOut]:
        await ledger.record_start_async('obs04_held', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(HELD_GATE)
        if closed is not None:
            raise RuntimeError(f'obs04_held {value.label}: the gate {closed.gate} was never opened')
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.durable_function('obs04_held', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def held(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        match await ctx.run_inline_step(held_step, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure

    @horsies.durable_function('obs04_sleeper', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def sleeper(ctx: horsies.AsyncWorkflowContext, value: WorkIn) -> horsies.WorkflowResult[WorkOut]:
        await ctx.sleep(SLEEPER_SLEEP)
        return horsies.Ok(WorkOut(label=value.label))

    @horsies.graph(
        'obs04_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(WorkIn(label='check'),), signals=(Go,),
    )
    def graph(g: horsies.GraphBuilder, value: WorkIn) -> horsies.GraphEnd[WorkOut]:
        approval = g.signal_wait('approval', Go, until=APPROVAL_WINDOW, match_key=value.label)
        nap = g.sleep('nap', NAP, waits_for=horsies.AllOf(approval))
        child_node = g.child('child', child, WorkIn(label=value.label), waits_for=horsies.AllOf(nap))
        finish = g.task(
            'finish', step, WorkIn(label=value.label), waits_for=horsies.AllOf(child_node)
        )
        return g.end(output=finish, completes_when=horsies.AllOf(finish))

    @horsies.graph(
        'obs04_wait_bad', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(WorkIn(label='check'),),
    )
    def wait_bad(g: horsies.GraphBuilder, value: WorkIn) -> horsies.GraphEnd[WorkOut]:
        bad_node = g.child('bad', bad, WorkIn(label=value.label))
        finish = g.task(
            'finish', step, WorkIn(label=value.label), waits_for=horsies.AllOf(bad_node)
        )
        return g.end(output=finish, completes_when=horsies.AllOf(finish))

    definitions = horsies.Definitions(
        tasks=(step, held_step, cut_output),
        workflows=(graph, wait_bad, child, bad, segment, segment_below, segment_at, held, sleeper),
    )
    return Program(
        definitions=definitions, graph=graph, wait_bad=wait_bad, child=child, bad=bad, segment=segment,
        segment_below=segment_below, segment_at=segment_at, held=held, sleeper=sleeper, step=step,
        cut_output=cut_output,
    )


def _app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, mixed_worker('obs04-worker', isolated=1, shared_seats=4))


def _one_seat_app() -> horsies.AsyncHorsies:
    return worker_app(program().definitions, mixed_worker('obs04-one-seat', isolated=1, shared_seats=1))


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'app_shared_async':
            return _app()
        case 'app_one_seat':
            return _one_seat_app()
        case _:
            raise AttributeError(name)
