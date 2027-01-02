# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-04: one isolated task whose body holds the GIL in a C call.

The body starts a second Python thread, which adds one byte to the file `ticks` every `TICK`. It records its body start and then
calls `sleep` of the C library through `ctypes.PyDLL`, which keeps the GIL during the call. From then on no Python code of the
process runs, and the file stops growing: a test sees by it that the GIL is held.

`app_text` and `app_json` are the worker apps with the two log formats.
"""

from __future__ import annotations

import ctypes
import threading
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests import environment
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    facts_of,
)
from tests.e2e.scenarios.topology import scenario_database

TICK: Final = timedelta(milliseconds=20)
HOLD: Final = timedelta(seconds=120)
"""Far above the lease of the run, so only the end of the process ends the call."""


@dataclass(frozen=True)
class HoldIn:
    key: str
    ticks: str
    """The path of the file that the second thread writes."""


def _tick(path: str) -> None:
    with open(path, 'ab', buffering=0) as ticks:
        while True:
            ticks.write(b'.')
            time.sleep(TICK.total_seconds())


@perennial.task('flt04_hold_the_gil', execution=perennial.Execution.ISOLATED, timeout=2 * HOLD)
def hold_the_gil(attempt: perennial.Attempt, value: HoldIn) -> perennial.TaskResult[int]:
    threading.Thread(target=_tick, args=(value.ticks,), daemon=True).start()
    ledger.record_start('hold', value.key, facts_of(attempt))
    return perennial.Ok(ctypes.PyDLL(None).sleep(int(HOLD.total_seconds())))


DEFINITIONS: Final = perennial.Definitions(tasks=(hold_the_gil,))


def _app(logs: perennial.LogFormat) -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        DEFINITIONS,
        database=scenario_database(environment.required_variable(ledger.DATABASE_URL_VARIABLE)),
        worker=perennial.Worker(
            'flt04-gil',
            isolated=perennial.IsolatedProcesses(count=1),
            claim_lease=CLAIM_LEASE,
            beat_interval=BEAT_INTERVAL,
            self_stop_after=SELF_STOP_AFTER,
            liveness_margin=LIVENESS_MARGIN,
            shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
        ),
        telemetry=perennial.Telemetry(logs=logs),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.AsyncPerennial:
    match name:
        case 'app_text':
            return _app(perennial.LogFormat.TEXT)
        case 'app_json':
            return _app(perennial.LogFormat.JSON)
        case _:
            raise AttributeError(name)
