"""Pure specification constants and worker profiles of the parity runs.

Kept separate from `crossclient/parity/app.py` so the parity runner, scenario
table, and compare unit tests can inspect profile names, schedule constants,
and worker profile shapes without instantiating `Horsies` or reading
`HORSIES_PARITY_DATABASE_URL`.
"""

from __future__ import annotations

from datetime import timedelta
from enum import Enum
from typing import Final

from horsies.core.models.tasks import RetryPolicy
from horsies.core.models.worker_profile import (
    IsolatedChildren,
    NoIsolatedChildren,
    SharedAsyncChildren,
    SharedThreadChildren,
    WorkerProfile,
)
from horsies.core.worker.config import ChildPreload

DATABASE_URL_ENV: Final = 'HORSIES_PARITY_DATABASE_URL'
"""The database of this side of the run."""

ISOLATED: Final = 'isolated-1'
SHARED_ASYNC: Final = 'shared-async-1x4'
SHARED_THREAD: Final = 'shared-thread-1x4'

SHORT_TIMEOUT_MS: Final = 1_000
"""The deadline of the tasks that run past it."""

PAST_THE_DEADLINE_S: Final = 30.0
"""How long a task that must time out sleeps: far past `SHORT_TIMEOUT_MS`."""

SHARED_TIMEOUT_MS: Final = 30_000
"""The deadline of a shared task that ends in time."""

DRAIN_TIMEOUT: Final = timedelta(seconds=5)

TASK_KEY_HORIZON: Final = timedelta(days=3)
"""The key horizon of `parity.add_task_horizon` (Rust: `TASK_KEY_HORIZON_DAYS`):
not the app's 1 day, so a send that takes the task's horizon shows its level."""

SEND_KEY_HORIZON: Final = timedelta(hours=36, microseconds=500)
"""The key horizon that a send of the key-level scenario names (Rust:
`SEND_KEY_HORIZON_MICROS`): not the app's or the task's, and not a whole
second, so the stored window shows the microsecond."""


class ParityCode(str, Enum):
    """The codes of the parity tasks' own errors (Rust `ParityCode`,
    `clients/rust/tests/parity/src/lib.rs`)."""

    REFUSED = 'REFUSED'
    TRANSIENT = 'TRANSIENT'
    UPSTREAM_FAILED = 'UPSTREAM_FAILED'


RETRY_POLICY: Final = RetryPolicy.fixed([1, 1], retry_for=[ParityCode.TRANSIENT])
"""Two retries one second apart for the code `TRANSIENT`. A task with this
policy declares `error_codes=ParityCode`."""

CHAIN_NAME: Final = 'parity_chain'
CHAIN_DEFINITION_KEY: Final = 'crossclient.parity.chain.v1'
CHILD_NAME: Final = 'parity_child'
CHILD_DEFINITION_KEY: Final = 'crossclient.parity.child.v1'
PARENT_NAME: Final = 'parity_parent'
PARENT_DEFINITION_KEY: Final = 'crossclient.parity.parent.v1'

SCHEDULE_NAME: Final = 'parity_slots'
SLOT_TASK_NAME: Final = 'parity.add'
"""The task of each slot of the schedule."""
SCHEDULE_INTERVAL: Final = timedelta(hours=1)
"""Longer than any run: a slot is due only after the runner moves the
schedule back."""
SCHEDULE_MAX_CATCH_UP_RUNS: Final = 2
SCHEDULE_CHECK_INTERVAL_S: Final = 1

WORKER_PROFILES: Final[dict[str, WorkerProfile]] = {
    ISOLATED: WorkerProfile(
        isolated=IsolatedChildren(count=1),
        preload=ChildPreload.NO_PRELOAD,
        drain_timeout=DRAIN_TIMEOUT,
    ),
    SHARED_ASYNC: WorkerProfile(
        isolated=NoIsolatedChildren(),
        shared_async=SharedAsyncChildren(count=1, seats=4),
        preload=ChildPreload.NO_PRELOAD,
        drain_timeout=DRAIN_TIMEOUT,
    ),
    SHARED_THREAD: WorkerProfile(
        isolated=NoIsolatedChildren(),
        shared_thread=SharedThreadChildren(count=1, seats=4),
        preload=ChildPreload.NO_PRELOAD,
        drain_timeout=DRAIN_TIMEOUT,
    ),
}
