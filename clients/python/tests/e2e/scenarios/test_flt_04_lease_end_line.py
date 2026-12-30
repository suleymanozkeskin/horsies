# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: a child whose body holds the GIL says why it ends when its run lease ends.

SIGSTOP the worker process alone: its child gets no lease any more. The child must end by itself before a peer may retry the run,
and it must leave the cause in the log. No Python code of the child can run at that time, so the cause cannot go through the
logging of Python.
"""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import signal
from datetime import timedelta
from typing import Final

import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, live_worker_id, open_app, process_runs, wait_until
from tests.e2e.scenarios.programs import gil_hold
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, LIVENESS_MARGIN, SELF_STOP_AFTER

CHILD_KILL_WAIT: Final = timedelta(seconds=5)
"""`CHILD_KILL_WAIT_MICROS` of `core/model/src/core/defaults.rs`."""
DEATH_SPAN: Final = SELF_STOP_AFTER + BEAT_INTERVAL + CHILD_KILL_WAIT + LIVENESS_MARGIN
"""`WorkerLivenessTiming::death_span`: no peer retries the run earlier, so the child must be gone within it."""
START_BOUND: Final = timedelta(seconds=30)
QUIET: Final = 25 * gil_hold.TICK
"""The second thread writes each `TICK`. No byte in 25 of them: the GIL is held."""
CAUSE: Final = 'the run lease ended'


def causes(log: str, child: int, logs: perennial.LogFormat) -> list[str]:
    """The messages of the child `child` in the log of its worker that name the end of the lease."""
    match logs:
        case perennial.LogFormat.TEXT:
            return [line for line in log.splitlines() if line.startswith(f'Perennial child {child}: {CAUSE}')]
        case perennial.LogFormat.JSON:
            records = [json.loads(line) for line in log.splitlines() if line.startswith('{')]
            return [record['message'] for record in records if record['process'] == child and CAUSE in record['message']]


async def held(ticks: pathlib.Path) -> int:
    """Waits until the second thread writes no more, and gives the count of its bytes."""

    async def read() -> int | None:
        if not ticks.exists() or (before := ticks.stat().st_size) == 0:
            return None
        await asyncio.sleep(QUIET.total_seconds())
        return before if ticks.stat().st_size == before else None

    return await wait_until(read, bound=START_BOUND, what='the hold of the GIL')


async def exit_of(worker: WorkerProcess) -> int:
    async def read() -> int | None:
        return worker.process.poll()

    return await wait_until(read, bound=WORKER_STOP_BOUND, what='the exit of the worker')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('logs', [perennial.LogFormat.TEXT, perennial.LogFormat.JSON], ids=['text', 'json'])
async def test_flt_04_a_child_that_holds_the_gil_leaves_the_cause_of_its_lease_end(
    scenario: Scenario, tmp_path: pathlib.Path, logs: perennial.LogFormat
) -> None:
    ticks = tmp_path / 'ticks'
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.gil_hold:app_{logs.name.lower()}', name='w1')
    async with open_app(gil_hold.DEFINITIONS, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        sent = await app.send(gil_hold.hold_the_gil, gil_hold.HoldIn(key='k1', ticks=str(ticks)))
        assert isinstance(sent, perennial.Sent), sent
        written = await held(ticks)
        (start,) = ledger.body_starts(scenario.url, 'hold')
        assert start.pid != worker.pid and process_runs(start.pid), start

        os.kill(worker.pid, signal.SIGSTOP)

        async def gone() -> bool | None:
            return None if process_runs(start.pid) else True

        # guarantee: L3
        await wait_until(gone, bound=DEATH_SPAN, what='the exit of the child of the frozen worker')
        log = worker.log_path.read_text(encoding='utf-8', errors='replace')
        assert ticks.stat().st_size == written, 'Python code of the child ran after the hold began, so the GIL was not held'
        assert len(causes(log, start.pid, logs)) == 1, log[-3000:]

        worker.stop_signal(signal.SIGCONT)
        exit_code = await exit_of(worker)
        assert exit_code == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.SELF_STOPPED_BY_LIVENESS], (exit_code, worker.log_tail())
