"""The palette: the fixed definitions of generated programs (design 1.2).

`palette(mode)` gives the definitions for one case mode: the eight tasks, `gen_durable` in versions 1 and 2 and
`gen_graph`. `definitions_<mode>` (a module attribute for each mode) is the locator that `horsies check` reads:
`horsies check tests.e2e.generated.palette:definitions_mixed`.

The palette holds no module state beyond its cache of one palette per mode: the interpreters keep their state in the
body that runs them.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Final, get_args

import horsies
from tests.e2e.generated import workflows_async, workflows_blocking
from tests.e2e.generated.case import Mode
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.palette_types import RunIn
from tests.e2e.generated.palette_plan import inline_allowed, plan_of
from tests.e2e.generated.tasks import TaskSet, build_tasks
from tests.e2e.generated.interpreter_support import WorkflowSet

MODES: Final[tuple[str, ...]] = get_args(Mode)


@dataclass(frozen=True, slots=True)
class Palette:
    """The definitions of one mode and the objects that the driver and the observer use by name."""

    mode: Mode
    definitions: horsies.Definitions
    tasks: TaskSet
    workflows: WorkflowSet


@functools.cache
def palette(mode: Mode) -> Palette:
    """The palette of a case mode (one object per mode in a process)."""
    return palette_with(mode, CHECK_INPUTS, frozenset())


def palette_with(mode: Mode, check_inputs: tuple[RunIn, *tuple[RunIn, ...]], graph_waits_on_without: frozenset[str]) -> Palette:
    """A new palette whose graph builds from `check_inputs` in `horsies check`, and lists no task of
    `graph_waits_on_without` in its `waits_on`. `palette(mode)` is this with the valid defaults; the invalid programs
    (`invalid.py`) call it with a mutated graph."""
    plan = plan_of(mode)
    tasks = build_tasks(plan)
    build = workflows_blocking.build_workflows if plan.durable.blocking else workflows_async.build_workflows
    workflows = build(tasks, plan.durable, plan.graph, inline_allowed(plan), check_inputs, graph_waits_on_without)
    definitions = horsies.Definitions(
        tasks=(
            tasks.gen_task_none,
            tasks.gen_task_declared,
            tasks.gen_task_loss,
            tasks.gen_task_exponential,
            tasks.gen_task_slow,
            tasks.gen_task_fanout,
            tasks.gen_db_step,
            tasks.gen_db_step_retry,
        ),
        workflows=(workflows.durable_v1, workflows.durable_v2, workflows.graph),
    )
    return Palette(mode=mode, definitions=definitions, tasks=tasks, workflows=workflows)


def __getattr__(name: str) -> horsies.Definitions:
    """`definitions_<mode>`: the definitions of a mode, for `horsies check`."""
    for mode in get_args(Mode):
        if name == f'definitions_{mode}':
            return palette(mode).definitions
    raise AttributeError(name)
