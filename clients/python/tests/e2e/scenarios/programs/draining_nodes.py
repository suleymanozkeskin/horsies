# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-02: draining nodes.

Two graphs of one node each; the node's body stands at the gate `drain:<label>` and does not look at stop requests.
- `drain_retried`: the node retries on the process-loss codes (two attempts).
- `drain_default`: the node has no retry policy.
Each graph's end join is its node. The label of the graph run (`R` or `D`) names the gate and the effect key.

`app_<mode>` is the worker app of the mode (locator `tests.e2e.scenarios.programs.draining_nodes:app_<mode>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios.programs.common import LOSS_CODES, RETRY_DELAY, Mode, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=10)
ISOLATED_PROCESSES: Final = 3
SEATS_PER_SHARED_PROCESS: Final = 4
DRAIN_STAGE: Final = 'drain'
RETRIED_LABEL: Final = 'R'
DEFAULT_LABEL: Final = 'D'
RETRIED_ATTEMPTS: Final = 2
"""The attempts that the retry policy of `drain_retried` allows."""


def drain_gate(label: str) -> str:
    return gate_name(DRAIN_STAGE, label)


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: horsies.Definitions
    drain_retried: horsies.Graph[Label, Done]
    drain_default: horsies.Graph[Label, Done]
    retried_node: horsies.Task[Label, Done, Any]
    default_node: horsies.Task[Label, Done, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    retried_node = gated_task(
        'flt02_retried_node', DRAIN_STAGE, mode, cooperative=False,
        retry=horsies.Retry.fixed(max_attempts=RETRIED_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES),
    )
    default_node = gated_task('flt02_default_node', DRAIN_STAGE, mode, cooperative=False)

    @horsies.graph(
        'flt02_drain_retried', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Label(label=RETRIED_LABEL),),
    )
    def drain_retried(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        node = g.task('node', retried_node, value)
        return g.end(output=node, completes_when=horsies.AllOf(node))

    @horsies.graph(
        'flt02_drain_default', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(Label(label=DEFAULT_LABEL),),
    )
    def drain_default(g: horsies.GraphBuilder, value: Label) -> horsies.GraphEnd[Done]:
        node = g.task('node', default_node, value)
        return g.end(output=node, completes_when=horsies.AllOf(node))

    definitions = horsies.Definitions(tasks=(retried_node, default_node), workflows=(drain_retried, drain_default))
    return Program(
        mode=mode, definitions=definitions, drain_retried=drain_retried, drain_default=drain_default,
        retried_node=retried_node, default_node=default_node,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'flt02-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
