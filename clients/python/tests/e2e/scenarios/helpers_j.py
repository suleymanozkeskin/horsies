# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared helpers of the scenarios MOD-01 to MOD-06 (a file of its own: the other scenario groups do not meet in it)."""

from __future__ import annotations

import contextlib
import pathlib
from datetime import timedelta
from typing import Final, Literal

import psutil
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import WORKER_BOOT_BOUND, WorkerProcess, wait_until
from tests.e2e.scenarios.mix import STEP_BOUND
from tests.e2e.scenarios.programs.common import Mode

type OpenTaskState = Literal[
    perennial.TaskRunStateCode.WAITING, perennial.TaskRunStateCode.WAITS_FOR_WORKFLOW_RUN,
    perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING,
]
"""The states of a task run that has not ended (the states that `RunFilter.task_runs` takes)."""

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
"""One test case per seat mode of the scenario (the catalog's `modes`, in this order)."""

DEATH_BOUND: Final = timedelta(seconds=60)
"""How long a child process death takes to show in the history of a run: the worker sees the death of its own child at
once (no death span is involved: only a worker kill needs the death span); 60 s covers the retry delay (1 s) and a loaded
machine."""


def starts_of(url: str, body: str, key: str) -> list[ledger.BodyStart]:
    """The starts of `body` for `key`, oldest first."""
    return [s for s in ledger.body_starts(url, body) if s.key == key]


def process_alive(pid: int) -> bool:
    """True while the process `pid` exists and is not a zombie."""
    with contextlib.suppress(psutil.NoSuchProcess):
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    return False


async def wait_process_gone(pid: int, *, what: str) -> None:
    async def read() -> bool | None:
        return None if process_alive(pid) else True

    await wait_until(read, bound=STEP_BOUND, what=what)


def helper_pids(folder: pathlib.Path) -> list[int]:
    """The pids of the helper processes that bodies left a marker file for, oldest name first."""
    return sorted(int(path.name) for path in folder.iterdir())


async def attempts_of_run(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> tuple[perennial.AttemptEnded, ...]:
    """The attempts of a task run, every one ended (a scenario reads them after the end of its workflow run)."""
    found = await inv.attempts(app, run)
    for attempt in found:
        assert isinstance(attempt, perennial.AttemptEnded), f'{run.id}: an attempt is not ended: {attempt}'
    return tuple(a for a in found if isinstance(a, perennial.AttemptEnded))


SNAPSHOT_BOUND: Final = WORKER_BOOT_BOUND * 2
"""How long a worker may take to write its first snapshot (children listed): the worker writes it at its boot and then
about every 30 s; twice the boot bound covers a loaded machine."""


async def wait_child_modes(
    app: perennial.AsyncPerennial, worker_pid: int, pids: set[int], mode: perennial.ExecutionKind, *, what: str
) -> None:
    """Wait until the worker snapshot lists every pid in `pids` as a child process of the seat kind `mode`."""
    wanted = set(pids)

    async def read() -> bool | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if not isinstance(facts, perennial.WorkerFacts) or facts.pid != worker_pid or not facts.child_processes:
                continue
            modes = {child.pid: child.execution for child in facts.child_processes}
            return True if all(modes.get(pid) is mode for pid in wanted) else None
        return None

    await wait_until(read, bound=SNAPSHOT_BOUND, what=what)


async def children_modes(app: perennial.AsyncPerennial, pid: int) -> frozenset[perennial.ExecutionKind]:
    """The seat kinds of the child processes that the snapshot of the worker `pid` lists, once it lists any."""

    async def read() -> frozenset[perennial.ExecutionKind] | None:
        health = await app.ops.health()
        assert isinstance(health, perennial.Found), health
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid and facts.child_processes:
                return frozenset(child.execution for child in facts.child_processes)
        return None

    return await wait_until(read, bound=SNAPSHOT_BOUND, what=f'the snapshot of worker {pid} with its child processes')


def drain_worker(worker: WorkerProcess) -> None:
    """Stop the worker with a drain (SIGTERM); it must exit with code 0."""
    assert worker.terminate() == 0, f'{worker.name} did not stop cleanly: {worker.log_tail()}'


async def stop_worker(app: perennial.AsyncPerennial, worker: WorkerProcess) -> None:
    """Drain the worker and wait until no worker is live: the next topology starts alone. Use `drain_worker` when a worker
    that crashed earlier is still listed live (only a live worker's reaper declares it dead)."""
    drain_worker(worker)

    async def none_live() -> bool | None:
        health = await app.ops.health()
        assert isinstance(health, perennial.Found), health
        return True if not any(getattr(w, 'state', None) is perennial.WorkerStateCode.LIVE for w in health.value.workers) else None

    await wait_until(none_live, bound=WORKER_BOOT_BOUND, what=f'{worker.name} no longer live')


async def run_states(app: perennial.AsyncPerennial, state: OpenTaskState) -> list[str]:
    """The task names of the task runs that are in `state` now."""
    found = await app.ops.list_runs(perennial.RunFilter.open_task_runs(states=frozenset({state})), page_size=inv.PAGE_SIZE)
    assert isinstance(found, perennial.Found), found
    return sorted(item.name for item in found.value.items)
