# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario GRF-02: join edge cases.

Graphs of tasks, each built from a label (every effect is keyed `<label>:<node>`):
- `quorum_graph`: p1 and p2 raise, p3 waits at the gate `slow:<label>`; `after` waits for QuorumOf(3, p1, p2, p3): it is
  skipped when two parents have failed, before p3 ends. The graph ends FAILED (its end join needs `after`) after p3 finished.
- `any_graph`: a1, a2 and a3 raise; `after` waits for AnyOf(a1, a2, a3) and is skipped. The graph ends FAILED.
- `end_any_graph`: a raises, b and `out` complete; the graph completes when AllOf(out, AnyOf(a, b)) holds (the output node
  must be required by the end join, so the AnyOf stands beside it).
- `end_quorum_graph`: a raises, b, c and `out` complete; the graph completes when AllOf(out, QuorumOf(2, a, b, c)) holds.
- `late_graph`: `blocker` (queue `grf02_first`, priority 1) holds the only seat for `BLOCKER_HOLD`; `late` has
  `FirstAttempt(LATE_START_BY)`: its deadline passes before a seat is free. The graph ends FAILED.
- `retry_graph`: `flaky` returns the declared error `Late` and retries after `RETRY_AFTER`, but its
  `EveryAttempt(RETRY_START_BY)` ends before the retry would begin; `after` is skipped.
- `fan_graph`: 50 parents into one join node `fan`, then `final`. The graph completes.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.joins:app_<mode>`); `app_one_seat_<mode>`
has one seat of the mode's kind.
"""

from __future__ import annotations

import asyncio
import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app

FAN_WIDTH: Final = 50
BLOCKER_HOLD: Final = timedelta(seconds=3)
"""How long `blocker` holds the only seat."""
LATE_START_BY: Final = timedelta(seconds=1)
"""The start-by time of `late`: below `BLOCKER_HOLD`, so the deadline passes while the seat is busy."""
RETRY_AFTER: Final = timedelta(seconds=4)
"""The retry delay of `flaky`: above `RETRY_START_BY`, so the retry would begin after its deadline."""
RETRY_START_BY: Final = timedelta(seconds=2)
WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 4
SEATS_PER_SHARED_PROCESS: Final = 6
FIRST_QUEUE: Final = perennial.Queue('grf02_first', priority=1)
"""The queue of `blocker`: a higher priority than the default queue, so `blocker` takes the seat before `late`."""


def slow_gate(label: str) -> str:
    return f'slow:{label}'


class Late(perennial.Error, code='GRF02_LATE'):
    node: str


@dataclass(frozen=True)
class GraphIn:
    label: str


@dataclass(frozen=True)
class NodeIn:
    label: str
    node: str


@dataclass(frozen=True)
class NodeOut:
    node: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    ok_node: perennial.Task[NodeIn, NodeOut, Any]
    boom_node: perennial.Task[NodeIn, NodeOut, Any]
    slow_node: perennial.Task[NodeIn, NodeOut, Any]
    blocker_node: perennial.Task[NodeIn, NodeOut, Any]
    late_node: perennial.Task[NodeIn, NodeOut, Any]
    flaky_node: perennial.Task[NodeIn, NodeOut, Any]
    quorum_graph: perennial.Graph[GraphIn, NodeOut]
    any_graph: perennial.Graph[GraphIn, NodeOut]
    end_any_graph: perennial.Graph[GraphIn, NodeOut]
    end_quorum_graph: perennial.Graph[GraphIn, NodeOut]
    late_graph: perennial.Graph[GraphIn, NodeOut]
    retry_graph: perennial.Graph[GraphIn, NodeOut]
    fan_graph: perennial.Graph[GraphIn, NodeOut]


def key_of(value: NodeIn) -> str:
    return f'{value.label}:{value.node}'


def _ok(facts: ledger.AttemptFacts, value: NodeIn) -> perennial.TaskResult[NodeOut]:
    ledger.record_start('ok', key_of(value), facts)
    ledger.apply_effect('ok', key_of(value), facts)
    return perennial.Ok(NodeOut(node=value.node))


def _boom(facts: ledger.AttemptFacts, value: NodeIn) -> perennial.TaskResult[NodeOut]:
    ledger.record_start('boom', key_of(value), facts)
    raise ValueError(f'{key_of(value)} raised')


def _blocker(facts: ledger.AttemptFacts, value: NodeIn) -> perennial.TaskResult[NodeOut]:
    ledger.record_start('blocker', key_of(value), facts)
    time.sleep(BLOCKER_HOLD.total_seconds())
    ledger.apply_effect('blocker', key_of(value), facts)
    return perennial.Ok(NodeOut(node=value.node))


def _late(facts: ledger.AttemptFacts, value: NodeIn) -> perennial.TaskResult[NodeOut]:
    ledger.record_start('late', key_of(value), facts)
    ledger.apply_effect('late', key_of(value), facts)
    return perennial.Ok(NodeOut(node=value.node))


def _flaky(facts: ledger.AttemptFacts, value: NodeIn) -> perennial.TaskResult[NodeOut, Late]:
    ledger.record_start('flaky', key_of(value), facts)
    return perennial.Err(Late(node=value.node))


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    flaky_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_AFTER, on=(Late,))
    assert not mode.blocking, 'GRF-02 runs on async seats only (isolated and shared_async)'

    @perennial.task('grf02_ok', execution=execution, timeout=BODY_TIMEOUT)
    async def ok_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut]:
        return await asyncio.to_thread(_ok, facts_of(attempt), value)

    @perennial.task('grf02_boom', execution=execution, timeout=BODY_TIMEOUT)
    async def boom_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut]:
        return await asyncio.to_thread(_boom, facts_of(attempt), value)

    @perennial.task('grf02_slow', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def slow_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut]:
        """Waits at its gate; a stop request ends it at once with no effect."""
        await ledger.record_start_async('slow', key_of(value), facts_of(attempt))
        closed = await ledger.wait_gate_or_stop_async(
            slow_gate(value.label), lambda: isinstance(attempt.stop_request(), perennial.StopRequested)
        )
        match closed:
            case ledger.GateStopped():
                return perennial.Ok(NodeOut(node=value.node))
            case ledger.GateTimedOut():
                raise RuntimeError(f'{key_of(value)}: the gate {closed.gate} was never opened')
            case None:
                pass
        await ledger.apply_effect_async('slow', key_of(value), facts_of(attempt))
        return perennial.Ok(NodeOut(node=value.node))

    @perennial.task('grf02_blocker', execution=execution, timeout=GATED_BODY_TIMEOUT, queue=FIRST_QUEUE)
    async def blocker_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut]:
        return await asyncio.to_thread(_blocker, facts_of(attempt), value)

    @perennial.task('grf02_late', execution=execution, timeout=BODY_TIMEOUT)
    async def late_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut]:
        return await asyncio.to_thread(_late, facts_of(attempt), value)

    @perennial.task('grf02_flaky', execution=execution, timeout=BODY_TIMEOUT, retry=flaky_retry)
    async def flaky_node(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[NodeOut, Late]:
        return await asyncio.to_thread(_flaky, facts_of(attempt), value)

    def node_in(value: GraphIn, node: str) -> NodeIn:
        return NodeIn(label=value.label, node=node)

    graph_options: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        'version': 1, 'execution': execution, 'deadline': perennial.RunDeadline.after(WORKFLOW_DEADLINE), 'check_inputs': (GraphIn(label='check'),),
    }

    @perennial.graph('grf02_quorum_graph', **graph_options)
    def quorum_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        p1 = g.task('p1', boom_node, node_in(value, 'p1'))
        p2 = g.task('p2', boom_node, node_in(value, 'p2'))
        p3 = g.task('p3', slow_node, node_in(value, 'p3'))
        after = g.task('after', ok_node, node_in(value, 'after'), waits_for=perennial.QuorumOf(3, p1, p2, p3))
        return g.end(output=after, completes_when=perennial.AllOf(after))

    @perennial.graph('grf02_any_graph', **graph_options)
    def any_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        a1 = g.task('a1', boom_node, node_in(value, 'a1'))
        a2 = g.task('a2', boom_node, node_in(value, 'a2'))
        a3 = g.task('a3', boom_node, node_in(value, 'a3'))
        after = g.task('after', ok_node, node_in(value, 'after'), waits_for=perennial.AnyOf(a1, a2, a3))
        return g.end(output=after, completes_when=perennial.AllOf(after))

    @perennial.graph('grf02_end_any_graph', **graph_options)
    def end_any_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        a = g.task('a', boom_node, node_in(value, 'a'))
        b = g.task('b', ok_node, node_in(value, 'b'))
        out = g.task('out', ok_node, node_in(value, 'out'))
        return g.end(output=out, completes_when=perennial.AllOf(out, perennial.AnyOf(a, b)))

    @perennial.graph('grf02_end_quorum_graph', **graph_options)
    def end_quorum_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        a = g.task('a', boom_node, node_in(value, 'a'))
        b = g.task('b', ok_node, node_in(value, 'b'))
        c = g.task('c', ok_node, node_in(value, 'c'))
        out = g.task('out', ok_node, node_in(value, 'out'))
        return g.end(output=out, completes_when=perennial.AllOf(out, perennial.QuorumOf(2, a, b, c)))

    @perennial.graph('grf02_late_graph', **graph_options)
    def late_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        blocker = g.task('blocker', blocker_node, node_in(value, 'blocker'))
        late = g.task(
            'late', late_node, node_in(value, 'late'), start_by=perennial.FirstAttempt(LATE_START_BY)
        )
        return g.end(output=blocker, completes_when=perennial.AllOf(blocker, late))

    @perennial.graph('grf02_retry_graph', **graph_options)
    def retry_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        flaky = g.task(
            'flaky', flaky_node, node_in(value, 'flaky'), start_by=perennial.EveryAttempt(RETRY_START_BY)
        )
        after = g.task('after', ok_node, node_in(value, 'after'), waits_for=perennial.AllOf(flaky))
        return g.end(output=after, completes_when=perennial.AllOf(after))

    @perennial.graph('grf02_fan_graph', **graph_options)
    def fan_graph(g: perennial.GraphBuilder, value: GraphIn) -> perennial.GraphEnd[NodeOut]:
        parents = [g.task(f'p{n}', ok_node, node_in(value, f'p{n}')) for n in range(FAN_WIDTH)]
        fan = g.join('fan', perennial.AllOf(*parents))
        final = g.task('final', ok_node, node_in(value, 'final'), waits_for=perennial.AllOf(fan))
        return g.end(output=final, completes_when=perennial.AllOf(final))

    definitions = perennial.Definitions(
        tasks=(ok_node, boom_node, slow_node, blocker_node, late_node, flaky_node),
        workflows=(quorum_graph, any_graph, end_any_graph, end_quorum_graph, late_graph, retry_graph, fan_graph),
    )
    return Program(
        mode=mode, definitions=definitions, ok_node=ok_node, boom_node=boom_node, slow_node=slow_node,
        blocker_node=blocker_node, late_node=late_node, flaky_node=flaky_node, quorum_graph=quorum_graph,
        any_graph=any_graph, end_any_graph=end_any_graph, end_quorum_graph=end_quorum_graph, late_graph=late_graph,
        retry_graph=retry_graph, fan_graph=fan_graph,
    )


def _app(mode: Mode, *, one_seat: bool) -> perennial.AsyncPerennial:
    isolated = 1 if one_seat else ISOLATED_PROCESSES
    seats = 1 if one_seat else SEATS_PER_SHARED_PROCESS
    name = f'grf02-{"one-seat-" if one_seat else ""}{mode.value}'
    return worker_app(program(mode).definitions, mixed_worker(name, isolated=isolated, shared_seats=seats))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>` and `app_one_seat_<mode>`: the async worker apps. Modes: isolated, shared_async."""
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode, one_seat=False)
        if name == f'app_one_seat_{mode.value}':
            return _app(mode, one_seat=True)
    raise AttributeError(name)
