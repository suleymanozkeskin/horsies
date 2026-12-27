"""What every scenario program shares: the seat modes, the worker profile, and the ledger facts of an attempt."""

from __future__ import annotations

from datetime import timedelta
from enum import Enum
from typing import Final

import horsies
from tests.e2e.scenarios import ledger
from tests import environment


class Mode(Enum):
    """The seat kind of the work under test (catalog dimension `mode`)."""

    ISOLATED = 'isolated'
    SHARED_ASYNC = 'shared_async'
    SHARED_THREAD = 'shared_thread'

    @property
    def execution(self) -> horsies.Execution:
        match self:
            case Mode.ISOLATED:
                return horsies.Execution.ISOLATED
            case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                return horsies.Execution.SHARED

    @property
    def blocking(self) -> bool:
        """True when the bodies of the program are `def` bodies (thread seats)."""
        match self:
            case Mode.SHARED_THREAD:
                return True
            case Mode.ISOLATED | Mode.SHARED_ASYNC:
                return False


LOSS_CODES: Final[tuple[horsies.BuiltInCode, ...]] = (
    horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
    horsies.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    horsies.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
    horsies.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    horsies.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_START_TIMED_OUT,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_START_FAILED,
    horsies.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
    horsies.BuiltInCode.NEIGHBOUR_STUCK,
)
"""The process-loss codes that a step retries when the scenario says it retries a loss: the whole family, as
`horsies check` requires of a policy that retries a crash (CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES)."""

RETRY_DELAY: Final = timedelta(seconds=1)
"""The delay before a retry (the floor of a fixed retry is 1 s)."""

GATED_BODY_TIMEOUT: Final = ledger.GATE_BOUND + timedelta(seconds=60)
"""The timeout of a body that waits at a gate: above the gate bound, so only a closed gate ends it."""

BODY_TIMEOUT: Final = timedelta(seconds=60)
"""The timeout of a body that does no waiting: far above its work (a few database writes)."""

# The liveness of every scenario worker: short, so that a killed worker is declared dead after
# self_stop_after + liveness_margin = 4 s (the death span) and its work is recovered soon after.
CLAIM_LEASE: Final = timedelta(seconds=3)
BEAT_INTERVAL: Final = timedelta(seconds=1)
SELF_STOP_AFTER: Final = timedelta(seconds=3)
LIVENESS_MARGIN: Final = timedelta(seconds=1)
DEATH_SPAN: Final = SELF_STOP_AFTER + LIVENESS_MARGIN
"""The time after its last beat at which a worker is declared dead."""
SHUTDOWN_WAIT_LIMIT: Final = timedelta(seconds=10)
MAX_DRAIN_TIME: Final = timedelta(seconds=5)
WAKE_UP_CRASH_LIMIT: Final = 3


def mixed_worker(name: str, *, isolated: int, shared_seats: int) -> horsies.Worker:
    """A worker with all three child groups, so every mode's work and a SHARED graph's wake-ups have seats."""
    return horsies.Worker(
        name,
        isolated=horsies.IsolatedProcesses(count=isolated),
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=shared_seats, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=shared_seats, max_drain_time=MAX_DRAIN_TIME),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def worker_app(definitions: horsies.Definitions, worker: horsies.Worker) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        definitions, database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def blocking_worker_app(definitions: horsies.Definitions, worker: horsies.Worker) -> horsies.Horsies:
    """The blocking app of a worker, for the `serve_blocking` entry (Horsies.serve())."""
    created = horsies.Horsies.create(
        definitions, database=horsies.Database(url=environment.required_variable(ledger.DATABASE_URL_VARIABLE)), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def facts_of(attempt: horsies.AsyncAttempt | horsies.Attempt) -> ledger.AttemptFacts:
    return ledger.AttemptFacts(
        operation_key=attempt.operation_key, attempt=attempt.number, fencing_token=attempt.fencing_token
    )
