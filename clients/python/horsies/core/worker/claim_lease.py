"""The claim lease of a task child (protocol version 6).

- The control thread records each lease when it reads its frame
  (``ClaimLeaseWatch.receive``): the lease of a run frame before the run goes
  to the inbox, and a ``core.ClaimLeaseFrame``, which goes to no inbox. The
  lease ends at the receipt plus its ``remaining_ms``, on the monotonic
  clock.
- The serve loop names how the watch reads the runs that the child holds
  (``ClaimLeaseWatch.read_runs_from``), once, before its first run: a run
  counts from the moment the serve loop takes its frame until its end is
  sent (a shared seat), or until its report is sent (an isolated run).
- The watch thread reads both every ``LEASE_WATCH_TICK_S``. When the lease
  ended while the child holds a run, it calls the end of the child
  (``child_main`` logs the cause and leaves with
  ``CLAIM_LEASE_ENDED_EXIT_CODE``). A child with no run, a lease that is not
  enforced, and a child that has received no lease yet never end here.
- The watch thread holds no lock while the end runs, and it does not need
  the main thread or the task loop: a task that holds either cannot keep it
  from acting.

This module is never the program of a process; ``child_main`` and the
shared children import it under its package name.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final, Literal, assert_never

from horsies import _core as core
from horsies.core.models.boot_failure import ThreadStartRefused
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker.child_frames import (
    PROTOCOL_NUMBERS,
    BootFailedFrame,
    boot_failed_frame,
)

CLAIM_LEASE_ENDED_EXIT_CODE: Final = PROTOCOL_NUMBERS.claim_lease_ended_exit_code
"""The exit code of a child whose claim lease ended while it held a run."""

LEASE_WATCH_TICK_S: Final = 0.1
"""How often the watch thread reads the lease.

Time budget: the child exits at most one tick, plus the delivery of its lease
frame (the receipt follows the send), plus its own exit, after the worker's
fail-closed window ends. In the common case the reaper may act about half of
the stale threshold after that end. When the last beat write was slow, the
window ends only 500 ms (the kill margin of the worker) before the reaper may
act, so tick + delivery + exit must stay under 500 ms; this tick takes 100 ms
of it."""

_MS_PER_S: Final = 1000.0

type ClaimLeaseValue = core.ClaimLeaseUntil | Literal['NOT_ENFORCED']
"""A claim lease as a run frame or a ``core.ClaimLeaseFrame`` carries it."""


@dataclass(frozen=True, slots=True)
class NoLeaseReceived:
    """No run frame and no claim lease frame came yet."""


@dataclass(frozen=True, slots=True)
class LeaseNotEnforced:
    """The worker enforces no lease (``fail_stale_running`` off)."""


@dataclass(frozen=True, slots=True)
class LeaseEndsAt:
    """The lease ends at ``monotonic_s`` on ``time.monotonic``."""

    monotonic_s: float


type LeaseState = NoLeaseReceived | LeaseNotEnforced | LeaseEndsAt


@dataclass(frozen=True, slots=True)
class NoRunHeld:
    """The child holds no run: the lease does not apply."""


@dataclass(frozen=True, slots=True)
class NoLeaseYet:
    """The child holds a run and has received no lease: a run frame always
    brings one, so only the moment between a frame and its record reads so."""


@dataclass(frozen=True, slots=True)
class NotEnforced:
    """The child holds a run and the lease is not enforced."""


@dataclass(frozen=True, slots=True)
class LeaseHolds:
    """The lease runs: it ends after ``left_s``."""

    left_s: float


@dataclass(frozen=True, slots=True)
class LeaseEnded:
    """The lease ended ``overdue_s`` ago while the child holds ``runs`` runs."""

    runs: int
    overdue_s: float


type LeaseVerdict = NoRunHeld | NoLeaseYet | NotEnforced | LeaseHolds | LeaseEnded


@dataclass(frozen=True, slots=True)
class NoServeLoopYet:
    """The serve loop has not named how the runs held are read: no run is
    held before it runs."""


@dataclass(frozen=True, slots=True)
class RunsReadFrom:
    """The runs held are read with ``count``, safe from any thread."""

    count: Callable[[], int]


type RunsSource = NoServeLoopYet | RunsReadFrom


def lease_state_of(lease: ClaimLeaseValue, received_at_s: float) -> LeaseState:
    """The state of ``lease``, received at ``received_at_s``. Pure."""
    match lease:
        case core.ClaimLeaseUntil(remaining_ms=remaining_ms):
            return LeaseEndsAt(monotonic_s=received_at_s + remaining_ms / _MS_PER_S)
        case 'NOT_ENFORCED':
            return LeaseNotEnforced()
        case _ as unreachable:
            assert_never(unreachable)


def lease_verdict(state: LeaseState, runs: int, now_s: float) -> LeaseVerdict:
    """The verdict of ``state`` with ``runs`` runs held, at ``now_s``. Pure."""
    if runs == 0:
        return NoRunHeld()
    match state:
        case NoLeaseReceived():
            return NoLeaseYet()
        case LeaseNotEnforced():
            return NotEnforced()
        case LeaseEndsAt(monotonic_s=end_s):
            if now_s >= end_s:
                return LeaseEnded(runs=runs, overdue_s=now_s - end_s)
            return LeaseHolds(left_s=end_s - now_s)
        case _ as unreachable:
            assert_never(unreachable)


class HeldRuns:
    """The runs that an isolated child holds: one from ``begin`` to ``end``.
    Safe between threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._count = 0

    def begin(self) -> None:
        """The serve loop took a run frame."""
        with self._lock:
            self._count += 1

    def end(self) -> None:
        """The run of the last ``begin`` ended."""
        with self._lock:
            self._count -= 1

    def count(self) -> int:
        with self._lock:
            return self._count


class ClaimLeaseWatch:
    """The claim lease of a task child and the runs it holds. Safe between
    threads: the control thread records leases, the serve loop names the
    runs, the watch thread reads both."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state: LeaseState = NoLeaseReceived()
        self._runs: RunsSource = NoServeLoopYet()

    def receive(self, lease: ClaimLeaseValue, received_at_s: float) -> None:
        """Control thread: record ``lease``, received at ``received_at_s``
        on ``time.monotonic``. A later lease replaces an earlier one, also a
        shorter one: the worker sends its newest window."""
        state = lease_state_of(lease, received_at_s)
        with self._lock:
            self._state = state

    def read_runs_from(self, count: Callable[[], int]) -> None:
        """Serve loop, once before its first run: read the runs held with
        ``count``, which must be safe to call from the watch thread."""
        with self._lock:
            self._runs = RunsReadFrom(count=count)

    def verdict(self, now_s: float) -> LeaseVerdict:
        """The verdict of the lease and the runs held at ``now_s``."""
        with self._lock:
            state = self._state
            runs = self._runs
        match runs:
            case NoServeLoopYet():
                held = 0
            case RunsReadFrom(count=count):
                held = count()
            case _ as unreachable:
                assert_never(unreachable)
        return lease_verdict(state, held, now_s)

    def start(self, on_end: Callable[[LeaseEnded], None]) -> Result[None, BootFailedFrame]:
        """Start the watch thread: it calls ``on_end`` once the lease ended
        while a run is held, then ends. ``on_end`` of a child ends the
        process.

        ``Err``: the OS refused the thread (``RuntimeError`` from
        ``Thread.start``), so the cause is ``ThreadStartRefused``.
        """
        watch = threading.Thread(
            target=self._watch,
            args=(on_end,),
            name='horsies-child-lease',
            daemon=True,
        )
        try:
            watch.start()
        except RuntimeError as exc:
            return Err(boot_failed_frame(ThreadStartRefused(), type(exc).__name__, str(exc)))
        return Ok(None)

    def _watch(self, on_end: Callable[[LeaseEnded], None]) -> None:
        """Body of the watch thread."""
        while True:
            time.sleep(LEASE_WATCH_TICK_S)
            match self.verdict(time.monotonic()):
                case NoRunHeld() | NoLeaseYet() | NotEnforced() | LeaseHolds():
                    continue
                case LeaseEnded() as ended:
                    on_end(ended)
                    return
                case _ as unreachable:
                    assert_never(unreachable)
