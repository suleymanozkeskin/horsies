"""Scenario GRF-01 publish_as: a graph node publishes its output value with its node completion."""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4
PUBLISHED_VALUE: Final = 42
PUBLISH_GATE: Final = 'grf01_publish'
AFTER_GATE: Final = 'grf01_after'
NODE_VALUE: Final = perennial.PublishedValue('grf01_published_node_value', int)


@dataclass(frozen=True)
class NodeIn:
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    publish_graph: perennial.Graph[NodeIn, int]
    produce: perennial.Task[NodeIn, int, Any]
    after_task: perennial.Task[NodeIn, int, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    after_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)

    @perennial.task('grf01_publish_produce', execution=execution, timeout=GATED_BODY_TIMEOUT)
    async def produce(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[int]:
        await ledger.record_start_async('publish_produce', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(PUBLISH_GATE)
        if closed is not None:
            raise RuntimeError(f'produce {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('publish_produce', value.label, facts_of(attempt))
        return perennial.Ok(PUBLISHED_VALUE)

    @perennial.task('grf01_publish_after', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=after_retry)
    async def after_task(attempt: perennial.AsyncAttempt, value: NodeIn) -> perennial.TaskResult[int]:
        await ledger.record_start_async('publish_after', value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async(AFTER_GATE)
        if closed is not None:
            raise RuntimeError(f'after {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('publish_after', value.label, facts_of(attempt))
        return perennial.Ok(0)

    @perennial.graph(
        'grf01_publish_graph', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(NodeIn(label='check'),), published=(NODE_VALUE,),
    )
    def publish_graph(g: perennial.GraphBuilder, value: NodeIn) -> perennial.GraphEnd[int]:
        published = g.task('publish', produce, value, publish_as=NODE_VALUE)
        after = g.task('after', after_task, value, waits_for=perennial.AllOf(published))
        return g.end(output=after, completes_when=perennial.AllOf(after))

    definitions = perennial.Definitions(tasks=(produce, after_task), workflows=(publish_graph,))
    return Program(mode=mode, definitions=definitions, publish_graph=publish_graph, produce=produce, after_task=after_task)


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'grf01-publish-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_isolated':
            return _app(Mode.ISOLATED)
        case 'app_shared_async':
            return _app(Mode.SHARED_ASYNC)
        case _:
            raise AttributeError(name)
