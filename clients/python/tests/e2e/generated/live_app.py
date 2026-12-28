"""The apps that live workers serve: one per case mode (`tests.e2e.generated.live_app:app_<mode>`).

Each app has the definitions of `palette(mode)` and a worker with all three seat kinds, so every definition of every mode plan
finds seats. The database comes from `DATABASE_URL`, which the harness sets for the worker process.
"""

from __future__ import annotations

import functools
from datetime import timedelta
from typing import Final, get_args

import perennial
from tests.e2e.generated.case import Mode
from tests.e2e.generated.palette import palette
from tests.e2e.generated.live_hold import body_timeout
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    worker_app,
)

ISOLATED_PROCESSES: Final[int] = 3
"""Isolated children of a live worker. Generator tuning: a case holds up to `MAX_FANOUT` steps; fewer children make them wait
for a place and change the time of a case, not its verdict."""
SHARED_SEATS_PER_PROCESS: Final[int] = 4
"""Seats of each shared child (generator tuning, same reason)."""


WAKE_UP_LIMIT_MARGIN: Final[timedelta] = timedelta(seconds=60)
"""The wake-up time limit is this much above the body timeout. Source: the check of the definitions refuses a task timeout that
is not below the wake-up time limit (an inline step runs inside a wake-up of a shared seat)."""


def live_worker(name: str) -> perennial.Worker:
    """A worker with all three child groups and the short liveness of the scenario workers (`common`), whose wake-up time
    limit is above the body timeout of the palette."""
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=SHARED_SEATS_PER_PROCESS, max_drain_time=MAX_DRAIN_TIME
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=SHARED_SEATS_PER_PROCESS, max_drain_time=MAX_DRAIN_TIME
        ),
        workflows=perennial.WorkflowPolicy(
            wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, wake_up_time_limit=body_timeout() + WAKE_UP_LIMIT_MARGIN
        ),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


@functools.cache
def live_app(mode: Mode) -> perennial.AsyncPerennial:
    """The app that a live worker of `mode` serves."""
    return worker_app(palette(mode).definitions, live_worker(f'gen-{mode}'))


def locator_of(mode: Mode) -> str:
    """The locator text of the app of `mode`, for `perennial worker`."""
    return f'tests.e2e.generated.live_app:app_{mode}'


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the app of a mode, for the worker command."""
    for mode in get_args(Mode):
        if name == f'app_{mode}':
            return live_app(mode)
    raise AttributeError(name)
