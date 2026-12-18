# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared helpers of the scenarios MOD-01 to MOD-06 (a file of its own: the other scenario groups do not meet in it)."""

from __future__ import annotations

import contextlib
import pathlib
from datetime import timedelta
from typing import Any, Final

import psutil
import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.mix import STEP_BOUND
from tests.e2e.scenarios.programs.common import Mode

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


async def attempts_of_run(app: horsies.AsyncHorsies, run: Any) -> tuple[horsies.AttemptEnded, ...]:
    """The attempts of a task run, every one ended (a scenario reads them after the end of its workflow run)."""
    found = await inv.attempts(app, run)
    for attempt in found:
        assert isinstance(attempt, horsies.AttemptEnded), f'{run.id}: an attempt is not ended: {attempt}'
    return tuple(a for a in found if isinstance(a, horsies.AttemptEnded))
