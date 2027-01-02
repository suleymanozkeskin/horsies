"""The bounds of a long run and their sources.

The caller of the command chooses the time of the faulted phase, the most runs, and the callers, observers and
workers (`RunChoice`). The other bounds come from the worker settings of the scenario programs, from the program, or are
engine tuning: each such bound says what changes when it changes, and why no rule of the checker does.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Final

from tests.e2e.history.form import FaultKind
from tests.e2e.history.long_run.program import RETRIED_ATTEMPTS, WAIT_WINDOW
from tests.e2e.scenarios.helpers_a import RECOVERY_BOUND
from tests.e2e.scenarios.programs.common import RETRY_DELAY, SELF_STOP_AFTER


@dataclass(frozen=True, slots=True)
class RunChoice:
    """What the caller of a long run chooses. The first run of the lead's decision (2 January 2027): 15 minutes of
    faults, at most 20,000 runs, 8 callers, 2 observers, 4 workers."""

    seed: int
    faulted_phase: timedelta
    max_runs: int
    callers: int
    observers: int
    workers: int
    fault_kinds: frozenset[FaultKind]
    """The kinds of fault that the injector draws from; every kind unless the caller names fewer (a focused run)."""


FAULT_PAUSE_LOW: Final = timedelta(seconds=2)
FAULT_PAUSE_HIGH: Final = timedelta(seconds=8)
"""The pause between two faults, drawn by the seed between these. Engine tuning: it sets how many faults the history
holds (about one in 5 s); each allowance of the checker counts the faults that fired, so no rule changes with it."""

HOLD_LOW: Final = timedelta(milliseconds=500)
HOLD_HIGH: Final = 2 * SELF_STOP_AFTER
"""A hold of a worker's connections lasts between these. The high end is twice `self_stop_after` of the scenario
workers: a hold past `self_stop_after` ends in a self-stop (exit code 5), a shorter one is lived through, so both are in
the history."""

WORK_LOW_MS: Final = 50
WORK_HIGH_MS: Final = 1_500
"""The work of a body, drawn by the seed. Engine tuning: longer work puts more attempts inside a fault; the settle bound
counts the high end."""

CALLER_PAUSE_LOW: Final = timedelta(milliseconds=50)
CALLER_PAUSE_HIGH: Final = timedelta(milliseconds=600)
"""The pause of a caller between two calls. Engine tuning: it sets the call rate, not what a call may answer."""

OBSERVER_PAUSE: Final = timedelta(milliseconds=200)
"""The pause of an observer between two sightings. Engine tuning: more sightings give `one_end_per_run` more to compare."""

FLOW_STEPS_HIGH: Final = 3
FLOW_SIGNALS_HIGH: Final = 3
"""The most steps and the most signals of one flow, drawn by the seed from 0 (signals) and 1 (steps). Engine tuning: they
set the size of a flow, not what a rule allows."""

CALLER_POOL: Final = 4
"""The pool of each caller app. Engine tuning: callers wait for a connection when it is short; no answer changes."""

CONNECTIONS_SHARE: Final = 4
"""A long run may take at most 1/4 of `max_connections` of the server, which other test processes share. Engine
tuning for a shared server: it decides only whether a run may start."""

CONNECTIONS_PER_WORKER: Final = 24
"""The connections that one worker may hold at most: its parent pool, the session connection, and one pool for each of
its child groups, counted from the program (`PARENT_POOL`) with margin. It serves the check against `CONNECTIONS_SHARE`
only; the driver also counts the backends of the database after the workers start and records the count."""

WORKER_BOOT_BOUND: Final = timedelta(seconds=60)
"""How long a worker process may take until the engine lists it as live, as `scenarios.harness.live_worker_id` waits."""


def settle_bound() -> timedelta:
    """The longest time after the faults stop until every accepted run has ended: each attempt of a run lost at worst and
    recovered within `RECOVERY_BOUND`, each with the longest work and a retry delay, and the wait window of a flow for
    each of its signals."""
    per_attempt = RECOVERY_BOUND + timedelta(milliseconds=WORK_HIGH_MS) + RETRY_DELAY
    return RETRIED_ATTEMPTS * per_attempt + FLOW_SIGNALS_HIGH * WAIT_WINDOW
