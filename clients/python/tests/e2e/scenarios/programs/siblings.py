"""Scenario GRF-02: sibling nodes of every kind that one wake-up makes ready.

Every node of the graph `siblings` after the task node `gate` waits for that node, so the wake-up that takes the end of
`gate` makes them all ready. Tasks, child runs, a join, a timer and a signal wait are declared in turn: no order by kind
is the order of their declaration (`DECLARED`).

Each task and each child run asks for the one place of the run limit `grf02_turns` when it is dispatched, so the line of
the limit is the order of the dispatch. The first holder stands at the gate `turns` in a step: nothing moves while the
test reads the line.

`app_shared_async` is the worker app (locator `tests.e2e.scenarios.programs.siblings:app_shared_async`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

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

READY_GATE: Final = 'ready'
"""The gate of the node that every sibling waits for."""
TURNS_GATE: Final = 'turns'
"""The gate of the step or node that a child run of `siblings` holds its place with."""
TIMER: Final = timedelta(seconds=1)
"""The length of the timer node. Nothing depends on it: the run waits longer for its signal."""
SIGNAL_WINDOW: Final = timedelta(minutes=5)
"""The bound of the signal wait: far above the scenario, so only the signal ends it."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
"""Far above the scenario: no run ends at its deadline."""
ISOLATED_PROCESSES: Final = 1
"""The smallest count of the worker profile: no work of the program is isolated."""
SEATS_PER_SHARED_PROCESS: Final = 8
"""Room for the step that holds the turn at its gate and for the wake-ups of the graph and of its three child runs."""
TURNS_LIMIT_NAME: Final = 'grf02_turns'
TURNS: Final = perennial.RunLimit(TURNS_LIMIT_NAME, initial_max_open=1, when_full=perennial.WhenFull.WAIT)

DECLARED: Final = (
    'flow_first', 'task_first', 'joined', 'timer', 'graph_middle', 'signal', 'task_last', 'flow_last',
)
"""The siblings in the order of their declaration."""
LIMITED: Final = ('flow_first', 'task_first', 'graph_middle', 'task_last', 'flow_last')
"""The siblings that make a run, in the order of their declaration: each asks for the place of `grf02_turns`."""


@perennial.signal('grf02_go', buffer_limit=1)
@dataclass(frozen=True)
class Go(perennial.Signal):
    note: str


@dataclass(frozen=True)
class SiblingsIn:
    label: str


@dataclass(frozen=True)
class Turn:
    node: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    open_gate: perennial.Task[SiblingsIn, SiblingsIn, Any]
    take_turn: perennial.Task[Turn, Turn, Any]
    hold_turn: perennial.Task[Turn, Turn, Any]
    turn_flow: perennial.DurableFunction[Turn, Turn, Any]
    turn_graph: perennial.Graph[Turn, Turn]
    siblings: perennial.Graph[SiblingsIn, Turn]

    def definition_of(
        self, node: str
    ) -> perennial.Task[Turn, Turn, Any] | perennial.DurableFunction[Turn, Turn, Any] | perennial.Graph[Turn, Turn]:
        """The definition of the run that the sibling `node` makes."""
        match node:
            case 'task_first' | 'task_last':
                return self.take_turn
            case 'flow_first' | 'flow_last':
                return self.turn_flow
            case 'graph_middle':
                return self.turn_graph
            case _:
                raise AssertionError(f'the sibling {node} makes no run')


@functools.cache
def program() -> Program:
    execution = Mode.SHARED_ASYNC.execution

    @perennial.task('grf02_open_gate', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def open_gate(attempt: perennial.AsyncAttempt, value: SiblingsIn) -> perennial.TaskResult[SiblingsIn]:
        await ledger.record_start_async('gate', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(READY_GATE)
        if closed is not None:
            raise RuntimeError(f'the gate {closed.gate} was never opened')
        return perennial.Ok(value)

    @perennial.task('grf02_take_turn', execution=execution, timeout=BODY_TIMEOUT, run_limit=TURNS)
    async def take_turn(attempt: perennial.AsyncAttempt, value: Turn) -> perennial.TaskResult[Turn]:
        await ledger.record_start_async('turn', value.node, facts_of(attempt))
        await ledger.apply_effect_async('turn', value.node, facts_of(attempt))
        return perennial.Ok(value)

    @perennial.task('grf02_hold_turn', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def hold_turn(attempt: perennial.AsyncAttempt, value: Turn) -> perennial.TaskResult[Turn]:
        await ledger.record_start_async('turn', value.node, facts_of(attempt))
        closed = await ledger.wait_gate_async(TURNS_GATE)
        if closed is not None:
            raise RuntimeError(f'{value.node}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('turn', value.node, facts_of(attempt))
        return perennial.Ok(value)

    @perennial.durable_function(
        'grf02_turn_flow', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), run_limit=TURNS
    )
    async def turn_flow(ctx: perennial.AsyncWorkflowContext, value: Turn) -> perennial.WorkflowResult[Turn]:
        match await ctx.run_step(hold_turn, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.graph(
        'grf02_turn_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), run_limit=TURNS,
        check_inputs=(Turn(node='check'),),
    )
    def turn_graph(g: perennial.GraphBuilder, value: Turn) -> perennial.GraphEnd[Turn]:
        held = g.task('held', hold_turn, value)
        return g.end(output=held, completes_when=perennial.AllOf(held))

    @perennial.graph(
        'grf02_siblings', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Go,),
        check_inputs=(SiblingsIn(label='check'),),
    )
    def siblings(g: perennial.GraphBuilder, value: SiblingsIn) -> perennial.GraphEnd[Turn]:
        ready = perennial.AllOf(g.task('gate', open_gate, value))
        flow_first = g.child('flow_first', turn_flow, Turn(node='flow_first'), waits_for=ready)
        task_first = g.task('task_first', take_turn, Turn(node='task_first'), waits_for=ready)
        joined = g.join('joined', ready)
        timer = g.sleep('timer', TIMER, waits_for=ready)
        graph_middle = g.child('graph_middle', turn_graph, Turn(node='graph_middle'), waits_for=ready)
        signal = g.signal_wait('signal', Go, until=SIGNAL_WINDOW, waits_for=ready)
        task_last = g.task('task_last', take_turn, Turn(node='task_last'), waits_for=ready)
        flow_last = g.child('flow_last', turn_flow, Turn(node='flow_last'), waits_for=ready)
        return g.end(
            output=flow_last,
            completes_when=perennial.AllOf(
                flow_first, task_first, joined, timer, graph_middle, signal, task_last, flow_last
            ),
        )

    definitions = perennial.Definitions(
        tasks=(open_gate, take_turn, hold_turn), workflows=(turn_flow, turn_graph, siblings)
    )
    return Program(
        definitions=definitions, open_gate=open_gate, take_turn=take_turn, hold_turn=hold_turn, turn_flow=turn_flow,
        turn_graph=turn_graph, siblings=siblings,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name == f'app_{Mode.SHARED_ASYNC.value}':
        worker = mixed_worker('grf02-siblings', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
