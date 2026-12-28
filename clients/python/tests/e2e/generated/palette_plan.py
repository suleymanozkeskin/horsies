"""Where each palette definition runs: the mode plans (design 1.2, 1.5 step 5).

`Placement` is the execution word and the body form of one definition. A `mixed` plan spreads the definitions over every
seat kind. The table `MIXED_TASK_PLACEMENTS` holds the spread of the tasks; its only source is this design rule: every
seat kind and both body forms must appear.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from tests.e2e.generated.case import Mode
from tests.e2e.generated.palette_spec import ALL_PALETTE_TASKS, QUEUED_TASKS


@dataclass(frozen=True, slots=True)
class Placement:
    """The execution word of a definition and the form of its body: `blocking` is a `def` body (a thread seat when the
    execution is `SHARED`); otherwise an `async def` body."""

    execution: perennial.Execution
    blocking: bool


ISOLATED_ASYNC: Final = Placement(perennial.Execution.ISOLATED, False)
ISOLATED_BLOCKING: Final = Placement(perennial.Execution.ISOLATED, True)
SHARED_ASYNC: Final = Placement(perennial.Execution.SHARED, False)
SHARED_THREAD: Final = Placement(perennial.Execution.SHARED, True)

MIXED_TASK_PLACEMENTS: Final[dict[str, Placement]] = {
    'gen_task_none': ISOLATED_ASYNC,
    'gen_task_declared': SHARED_ASYNC,
    'gen_task_loss': SHARED_THREAD,
    'gen_task_exponential': ISOLATED_BLOCKING,
    'gen_task_slow': SHARED_ASYNC,
    'gen_task_fanout': SHARED_THREAD,
    'gen_task_refuse': SHARED_ASYNC,
    'gen_task_wait': ISOLATED_BLOCKING,
    'gen_db_step': SHARED_ASYNC,
    'gen_db_step_retry': SHARED_THREAD,
    'gen_hook_task': ISOLATED_ASYNC,
}


@dataclass(frozen=True, slots=True)
class ModePlan:
    """The placement of every definition for one case mode."""

    mode: Mode
    tasks: dict[str, Placement]
    durable: Placement
    graph: Placement


def plan_of(mode: Mode) -> ModePlan:
    """The plan of a case mode."""
    match mode:
        case 'isolated':
            return ModePlan(mode, _all(ISOLATED_ASYNC), ISOLATED_ASYNC, ISOLATED_ASYNC)
        case 'shared_async':
            return ModePlan(mode, _all(SHARED_ASYNC), SHARED_ASYNC, SHARED_ASYNC)
        case 'shared_thread':
            return ModePlan(mode, _all(SHARED_THREAD), SHARED_THREAD, SHARED_THREAD)
        case 'mixed':
            return ModePlan(mode, dict(MIXED_TASK_PLACEMENTS), SHARED_ASYNC, ISOLATED_ASYNC)


def _all(placement: Placement) -> dict[str, Placement]:
    return {name: placement for name in ALL_PALETTE_TASKS}


def inline_allowed(plan: ModePlan) -> bool:
    """True when every task that a step may call inline runs in the seat kind of the durable wake-up (the check refuses
    an inline step of any other kind). `gen_task_fanout` names a run limit and is never inline."""
    if plan.durable.execution is not perennial.Execution.SHARED:
        return False  # an isolated wake-up runs no inline step at all
    return all(plan.tasks[name] == plan.durable for name in QUEUED_TASKS)
