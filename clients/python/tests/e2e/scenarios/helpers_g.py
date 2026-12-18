# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads of the scenarios of group g (DUR-03 to DUR-06, GRF-02, LIM-02, LIM-03, QUE-01, SCH-01, SCH-02, TSK-01).

These helpers add to `harness.py`, `invariants.py` and `helpers_a.py` without changing them.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from typing import Any, Final

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import WorkerProcess


def max_overlap(intervals: list[tuple[datetime, datetime]]) -> int:
    """The largest number of intervals that hold one instant. An interval that ends at an instant frees it for one
    that begins at that instant."""
    points: list[tuple[datetime, int]] = []
    for begin, end in intervals:
        points.append((begin, 1))
        points.append((end, -1))
    points.sort(key=lambda point: (point[0], point[1]))
    held = 0
    most = 0
    for _, change in points:
        held += change
        most = max(most, held)
    return most


def pids_of(worker: WorkerProcess) -> set[int]:
    """The pids of the worker process and of every process of its tree that is alive now."""
    return {worker.pid} | {p.pid for p in worker.descendants()}


async def task_run_refs(app: horsies.AsyncHorsies, run: Any, definition: Any, numbers: list[int]) -> list[Any]:
    """The task run refs that the steps `numbers` of a durable run made, as `definition` refs, in the given order."""
    refs: list[Any] = []
    for number in numbers:
        made = await inv.step_run_id(app, run, number, definition)
        assert made is not None, f'{run.id} step {number} made no run'
        refs.append(definition.ref(made))
    return refs


async def ended_steps_of_kind(app: horsies.AsyncHorsies, run: Any, kind: horsies.StepKind) -> int:
    """How many steps of `kind` of a workflow run have ended."""
    return sum(1 for step in await inv.steps(app, run) if isinstance(step, horsies.StepEnded) and step.kind is kind)


async def kinds_of_steps(app: horsies.AsyncHorsies, run: Any) -> dict[horsies.StepKind, int]:
    """The number of steps of each kind that a workflow run recorded."""
    counted: dict[horsies.StepKind, int] = {}
    for step in await inv.steps(app, run):
        counted[step.kind] = counted.get(step.kind, 0) + 1
    return counted


SCHEDULER_CHECK_INTERVAL: Final = timedelta(seconds=1)
"""How often the scheduler of a scenario worker looks for due fire times: below the 1 s interval of the shortest
schedule, so a fire time is made within about a second of its due time."""


def worker_app_with_scheduler(definitions: horsies.Definitions, worker: horsies.Worker) -> horsies.AsyncHorsies:
    """The async worker app of a scenario that also runs the scheduler (`Scheduler`), on the database of the scenario."""
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=os.environ[ledger.DATABASE_URL_VARIABLE]),
        worker=worker,
        scheduler=horsies.Scheduler(check_interval=SCHEDULER_CHECK_INTERVAL),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value
