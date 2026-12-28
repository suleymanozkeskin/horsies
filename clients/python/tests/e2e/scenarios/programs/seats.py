"""The worker of a scenario with an exact set of seats (the scenarios MOD-03 to MOD-06 set seats and policy one by one).

`mixed_worker` of `common.py` gives every scenario the same three child groups; a topology scenario needs a worker that
has some groups and not others, or one seat of a kind, or its own wake-up policy. The liveness settings are those of every
scenario worker (`common.py`)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import perennial
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    MAX_DRAIN_TIME,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
)


@dataclass(frozen=True)
class SharedSeats:
    """One shared child group: `processes` children with `seats` seats each."""

    processes: int
    seats: int


def build_worker(
    name: str,
    *,
    isolated: int | None,
    shared_async: SharedSeats | None,
    shared_thread: SharedSeats | None,
    workflows: perennial.WorkflowPolicy,
    max_drain_time: timedelta = MAX_DRAIN_TIME,
    child_process_start: perennial.ChildProcessStart | None = None,
) -> perennial.Worker:
    """A worker with the child groups that are not None (`isolated` is the number of isolated children)."""
    groups: dict[str, object] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if isolated is not None:
        groups['isolated'] = perennial.IsolatedProcesses(count=isolated)
    if shared_async is not None:
        groups['shared_async'] = perennial.SharedAsyncProcesses(
            count=shared_async.processes, seats_per_process=shared_async.seats, max_drain_time=max_drain_time
        )
    if shared_thread is not None:
        groups['shared_thread'] = perennial.SharedThreadProcesses(
            count=shared_thread.processes, seats_per_process=shared_thread.seats, max_drain_time=max_drain_time
        )
    return perennial.Worker(
        name,
        workflows=workflows,
        child_process_start=child_process_start,
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
        **groups,  # type: ignore[arg-type]  # SAFETY: the keyword arguments of the program are built by name at run time: one entry for each group
    )
