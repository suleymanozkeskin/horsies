"""The palette: the fixed definitions of generated programs (design 1.2).

`palette(mode)` gives the definitions for one case mode: the eight tasks, `gen_durable` in versions 1 and 2 and
`gen_graph`. `definitions_<mode>` (a module attribute for each mode) is the locator that `perennial check` reads:
`perennial check tests.e2e.generated.palette:definitions_mixed`.

The palette holds no module state beyond its cache of one palette per mode and the read log of that palette (one per mode):
the interpreters keep their state in the body that runs them; the runner clears the read log before each case.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Final, get_args

import perennial
from tests.e2e.generated import workflows_async, workflows_blocking
from tests.e2e.generated.case import Mode
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.palette_types import RunIn
from tests.e2e.generated.palette_plan import inline_allowed, plan_of
from tests.e2e.generated.tasks import TaskSet, build_tasks
from tests.e2e.generated.interpreter_support import HookLog, ReadLog, SendLog, StartLog, WorkflowSet

MODES: Final[tuple[str, ...]] = get_args(Mode)


@dataclass(frozen=True, slots=True)
class Palette:
    """The definitions of one mode and the objects that the driver and the observer use by name."""

    mode: Mode
    definitions: perennial.Definitions
    tasks: TaskSet
    workflows: WorkflowSet
    read_log: ReadLog
    send_log: SendLog
    start_log: StartLog
    hook_log: HookLog


@functools.cache
def palette(mode: Mode) -> Palette:
    """The palette of a case mode (one object per mode in a process)."""
    return palette_with(mode, CHECK_INPUTS, frozenset())


def palette_with(mode: Mode, check_inputs: tuple[RunIn, *tuple[RunIn, ...]], graph_other_targets_without: frozenset[str]) -> Palette:
    """A new palette whose graph builds from `check_inputs` in `perennial check`, and lists no task of
    `graph_other_targets_without` in its `other_targets`. `palette(mode)` is this with the valid defaults; the invalid programs
    (`invalid.py`) call it with a mutated graph."""
    plan = plan_of(mode)
    read_log = ReadLog()
    send_log = SendLog()
    start_log = StartLog()
    hook_log = HookLog()
    tasks = build_tasks(plan, hook_log)
    build = workflows_blocking.build_workflows if plan.durable.blocking else workflows_async.build_workflows
    workflows = build(
        tasks, plan.durable, plan.graph, inline_allowed(plan), read_log, send_log, start_log, check_inputs, graph_other_targets_without
    )
    definitions = perennial.Definitions(
        tasks=(
            tasks.gen_task_none,
            tasks.gen_task_declared,
            tasks.gen_task_loss,
            tasks.gen_task_exponential,
            tasks.gen_task_slow,
            tasks.gen_task_fanout,
            tasks.gen_task_refuse,
            tasks.gen_task_wait,
            tasks.gen_db_step,
            tasks.gen_db_step_retry,
            tasks.gen_hook_task,
        ),
        workflows=(workflows.durable_v1, workflows.durable_v2, workflows.graph),
    )
    return Palette(mode=mode, definitions=definitions, tasks=tasks, workflows=workflows, read_log=read_log, send_log=send_log, start_log=start_log, hook_log=hook_log)


def __getattr__(name: str) -> perennial.Definitions:
    """`definitions_<mode>`: the definitions of a mode, for `perennial check`."""
    for mode in get_args(Mode):
        if name == f'definitions_{mode}':
            return palette(mode).definitions
    raise AttributeError(name)
