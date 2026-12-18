# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-03: region sync, a composed program that lives through database outages.

Graph `region_sync` has three nodes that start together:
- `root_sync`: a task step `sync` (key `root`);
- `g_child`: a child graph `leaf_graph` whose one node runs the step `sync` (key `g-leaf`): graph > graph;
- `d_child`: a child durable function `region_durable` (graph > durable). It starts the step `sync` (key `region-a`),
  a child durable function `leaf_durable` (key `d-leaf`: durable > durable) and a child graph `leaf_graph` (key
  `g-in-d`: durable > graph), waits for the three, and then runs the step `sync` once more (key `region-b`).
Every step `sync` waits at the gate `sync` and retries once on the process-loss codes. The body waits through a
database outage (a read that failed on a lost connection is made again). The end of `region_sync` is the value of
`d_child`: the keys of the region, in order.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.region_sync:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.helpers_i import wait_gate_through_outages
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

SYNC_GATE: Final = 'sync'
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
ISOLATED_PROCESSES: Final = 6
SEATS_PER_SHARED_PROCESS: Final = 8
SYNC_ATTEMPTS: Final = 2
"""The attempts of a step: the one that a long outage loses, and its retry."""

ROOT_KEY: Final = 'root'
GRAPH_LEAF_KEY: Final = 'g-leaf'
REGION_A_KEY: Final = 'region-a'
DURABLE_LEAF_KEY: Final = 'd-leaf'
GRAPH_IN_DURABLE_KEY: Final = 'g-in-d'
REGION_B_KEY: Final = 'region-b'
STEP_KEYS: Final = (
    ROOT_KEY, GRAPH_LEAF_KEY, REGION_A_KEY, DURABLE_LEAF_KEY, GRAPH_IN_DURABLE_KEY, REGION_B_KEY,
)
"""The six steps that wait at the gate, in the order in which `region_sync` makes them."""
FIRST_WAVE_KEYS: Final = STEP_KEYS[:5]
"""The five steps that stand at the gate together; `region-b` starts after the region's children end."""


@dataclass(frozen=True)
class RegionIn:
    region_id: str


@dataclass(frozen=True)
class SyncIn:
    key: str


@dataclass(frozen=True)
class Synced:
    key: str


@dataclass(frozen=True)
class RegionDone:
    """The keys that the region synced, in the order of its code: its step, its two children, its last step."""

    region_id: str
    keys: tuple[str, ...]


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    region_sync: horsies.Graph[RegionIn, RegionDone]
    leaf_graph: horsies.Graph[SyncIn, Synced]
    leaf_durable: horsies.DurableFunction[SyncIn, Synced, Never]
    region_durable: horsies.DurableFunction[RegionIn, RegionDone, Never]
    sync: horsies.Task[SyncIn, Synced, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    assert not mode.blocking, 'FLT-03 runs on async bodies (isolated and shared_async)'
    retry = horsies.Retry.fixed(max_attempts=SYNC_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)

    @horsies.task('flt03_sync', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=retry)
    async def sync(attempt: horsies.AsyncAttempt, value: SyncIn) -> horsies.TaskResult[Synced]:
        await ledger.record_start_async('sync', value.key, facts_of(attempt))
        closed = await wait_gate_through_outages(SYNC_GATE)
        if closed is not None:
            raise RuntimeError(f'sync {value.key}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('sync', value.key, facts_of(attempt))
        return horsies.Ok(Synced(key=value.key))

    check_sync = (SyncIn(key='check'),)

    @horsies.graph('flt03_leaf_graph', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, check_inputs=check_sync)
    def leaf_graph(g: horsies.GraphBuilder, value: SyncIn) -> horsies.GraphEnd[Synced]:
        node = g.task('sync', sync, value)
        return g.end(output=node, completes_when=horsies.AllOf(node))

    @horsies.durable_function('flt03_leaf_durable', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def leaf_durable(ctx: horsies.AsyncWorkflowContext, value: SyncIn) -> horsies.WorkflowResult[Synced]:
        match await ctx.run_step(sync, value):
            case horsies.Completed(done):
                return horsies.Ok(done)
            case horsies.NotCompleted() as failure:
                return failure
            case other:
                raise RuntimeError(f'leaf_durable: a step end that the step does not have: {other!r}')

    @horsies.durable_function('flt03_region_durable', version=1, execution=execution, deadline=WORKFLOW_DEADLINE)
    async def region_durable(ctx: horsies.AsyncWorkflowContext, value: RegionIn) -> horsies.WorkflowResult[RegionDone]:
        cancel = horsies.ChildAtParentEnd.CANCEL
        step = await ctx.start_step(sync, SyncIn(key=REGION_A_KEY))
        durable_child = await ctx.start_child(leaf_durable, SyncIn(key=DURABLE_LEAF_KEY), when_parent_ends=cancel)
        graph_child = await ctx.start_child(leaf_graph, SyncIn(key=GRAPH_IN_DURABLE_KEY), when_parent_ends=cancel)
        match await ctx.wait_all(step, durable_child, graph_child):
            case (horsies.Completed(first), horsies.Completed(second), horsies.Completed(third)):
                match await ctx.run_step(sync, SyncIn(key=REGION_B_KEY)):
                    case horsies.Completed(last):
                        return horsies.Ok(
                            RegionDone(region_id=value.region_id, keys=(first.key, second.key, third.key, last.key))
                        )
                    case horsies.NotCompleted() as failure:
                        return failure
                    case other:
                        raise RuntimeError(f'region_durable: a step end that the step does not have: {other!r}')
            case (horsies.NotCompleted() as failure, _, _) | (_, horsies.NotCompleted() as failure, _) | (
                _, _, horsies.NotCompleted() as failure
            ):
                return failure
            case other:
                raise RuntimeError(f'region_durable: an end that no member has: {other!r}')

    @horsies.graph(
        'flt03_region_sync', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(RegionIn(region_id='check'),),
    )
    def region_sync(g: horsies.GraphBuilder, value: RegionIn) -> horsies.GraphEnd[RegionDone]:
        root = g.task('root_sync', sync, SyncIn(key=ROOT_KEY))
        graph_child = g.child('g_child', leaf_graph, SyncIn(key=GRAPH_LEAF_KEY))
        durable_child = g.child('d_child', region_durable, value)
        return g.end(output=durable_child, completes_when=horsies.AllOf(root, graph_child, durable_child))

    definitions = horsies.Definitions(
        tasks=(sync,), workflows=(region_sync, leaf_graph, leaf_durable, region_durable)
    )
    return Program(
        mode=mode, definitions=definitions, region_sync=region_sync, leaf_graph=leaf_graph,
        leaf_durable=leaf_durable, region_durable=region_durable, sync=sync,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'flt03-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
