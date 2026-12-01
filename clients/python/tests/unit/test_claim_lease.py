"""The claim lease of a Python task child: the state of a received lease,
the verdict of the watch, the control thread that records leases, the watch
thread, and the end of the child with the claim-lease exit code."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
import time
import uuid
from typing import Final

import pytest

from horsies import _core as core
from horsies.core.worker import child_main
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.child_main import ParentFrameReader
from horsies.core.worker.claim_lease import (
    CLAIM_LEASE_ENDED_EXIT_CODE,
    LEASE_WATCH_TICK_S,
    ClaimLeaseWatch,
    HeldRuns,
    LeaseEnded,
    LeaseEndsAt,
    LeaseHolds,
    LeaseNotEnforced,
    NoLeaseReceived,
    NoLeaseYet,
    NoRunHeld,
    NotEnforced,
    lease_state_of,
    lease_verdict,
)
from tests.fixtures.core_frames import (
    NOT_ENFORCED_LEASE,
    claim_lease_frame,
    framed,
    lease_until,
    run_frame,
    run_meta,
)

TASK_ID: Final = uuid.UUID(int=7)
WATCH_WAIT_S: Final = 5.0
"""The longest wait for the watch to end a lease that ended."""
NO_END_PAUSE_S: Final = 0.5
"""The wait for an end that must not come: many watch ticks."""


def _until(milliseconds: int) -> core.ClaimLeaseUntil:
    lease = claim_lease_frame(lease_until(milliseconds)).lease
    assert isinstance(lease, core.ClaimLeaseUntil), lease
    return lease


class TestTheLeaseState:
    def test_a_lease_ends_its_remaining_time_after_its_receipt(self) -> None:
        assert lease_state_of(_until(1500), 100.0) == LeaseEndsAt(monotonic_s=101.5)

    def test_a_lease_that_is_not_enforced_has_no_end(self) -> None:
        assert lease_state_of('NOT_ENFORCED', 100.0) == LeaseNotEnforced()

    def test_the_protocol_names_the_exit_code(self) -> None:
        assert CLAIM_LEASE_ENDED_EXIT_CODE == 83
        assert CLAIM_LEASE_ENDED_EXIT_CODE == core.protocol_numbers().claim_lease_ended_exit_code


class TestTheVerdict:
    @pytest.mark.parametrize(
        'state',
        [NoLeaseReceived(), LeaseNotEnforced(), LeaseEndsAt(monotonic_s=1.0)],
    )
    def test_a_child_with_no_run_ignores_its_lease(self, state: object) -> None:
        assert lease_verdict(state, 0, 50.0) == NoRunHeld()  # pyright: ignore[reportArgumentType]

    def test_a_lease_that_is_not_enforced_never_ends(self) -> None:
        assert lease_verdict(LeaseNotEnforced(), 2, 1e9) == NotEnforced()

    def test_a_run_before_any_lease_reads_as_no_lease_yet(self) -> None:
        assert lease_verdict(NoLeaseReceived(), 1, 0.0) == NoLeaseYet()

    def test_a_lease_holds_until_its_end_and_ends_with_the_runs_held(self) -> None:
        state = LeaseEndsAt(monotonic_s=10.0)
        assert lease_verdict(state, 1, 9.75) == LeaseHolds(left_s=0.25)
        assert lease_verdict(state, 2, 10.0) == LeaseEnded(runs=2, overdue_s=0.0)
        assert lease_verdict(state, 1, 10.5) == LeaseEnded(runs=1, overdue_s=0.5)


class TestTheWatch:
    def test_runs_count_only_once_the_serve_loop_names_them(self) -> None:
        watch = ClaimLeaseWatch()
        watch.receive(_until(0), time.monotonic())
        assert watch.verdict(time.monotonic() + 1.0) == NoRunHeld()
        held = HeldRuns()
        watch.read_runs_from(held.count)
        held.begin()
        match watch.verdict(time.monotonic() + 1.0):
            case LeaseEnded(runs=1):
                pass
            case other:
                pytest.fail(f'a held run past its lease reads as ended, got {other!r}')
        held.end()
        assert watch.verdict(time.monotonic() + 1.0) == NoRunHeld()

    def test_a_newer_lease_replaces_an_older_one(self) -> None:
        watch = ClaimLeaseWatch()
        held = HeldRuns()
        held.begin()
        watch.read_runs_from(held.count)
        watch.receive(_until(0), 100.0)
        watch.receive(_until(60_000), 100.0)
        assert watch.verdict(101.0) == LeaseHolds(left_s=59.0)
        watch.receive('NOT_ENFORCED', 101.0)
        assert watch.verdict(1e9) == NotEnforced()

    def test_the_watch_thread_ends_a_child_whose_lease_ended_with_a_run(self) -> None:
        watch = ClaimLeaseWatch()
        held = HeldRuns()
        held.begin()
        watch.read_runs_from(held.count)
        ended: list[LeaseEnded] = []
        called = threading.Event()

        def record(end: LeaseEnded) -> None:
            ended.append(end)
            called.set()

        started_s = time.monotonic()
        watch.receive(_until(200), started_s)
        assert watch.start(record).is_ok()
        assert called.wait(WATCH_WAIT_S)
        assert time.monotonic() - started_s >= 0.2
        assert [end.runs for end in ended] == [1]

    def test_renewals_keep_the_watch_from_ending_the_child(self) -> None:
        watch = ClaimLeaseWatch()
        held = HeldRuns()
        held.begin()
        watch.read_runs_from(held.count)
        called = threading.Event()
        watch.receive(_until(200), time.monotonic())
        assert watch.start(lambda _end: called.set()).is_ok()
        renew_until = time.monotonic() + 1.0
        while time.monotonic() < renew_until:
            watch.receive(_until(200), time.monotonic())
            assert not called.is_set(), 'a renewed lease ended'
            time.sleep(0.05)
        assert called.wait(WATCH_WAIT_S), 'the lease ended once the renewals stopped'

    def test_the_watch_thread_lets_a_child_with_no_run_live(self) -> None:
        watch = ClaimLeaseWatch()
        held = HeldRuns()
        watch.read_runs_from(held.count)
        called = threading.Event()
        watch.receive(_until(0), time.monotonic())
        assert watch.start(lambda _end: called.set()).is_ok()
        assert not called.wait(NO_END_PAUSE_S)

    def test_the_watch_tick_is_a_small_part_of_a_window(self) -> None:
        assert LEASE_WATCH_TICK_S <= 0.1


class _ScriptedSocket:
    """Serves ``data``, then the end of the stream."""

    def __init__(self, data: bytes) -> None:
        self._data = data

    def recv(self, size: int) -> bytes:
        got, self._data = self._data[:size], self._data[size:]
        return got


class _Exited(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def _raise_exit(code: int) -> None:
    raise _Exited(code)


class TestTheControlThread:
    def test_it_records_each_lease_and_keeps_renewals_out_of_the_inbox(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The run frame goes to the inbox after its lease is recorded; the
        claim lease frame is recorded only. The end of the stream ends the
        child as parent-gone."""
        monkeypatch.setattr(child_main.os, '_exit', _raise_exit)
        data = framed(run_meta(task_id=TASK_ID, claim_lease=lease_until(60_000)), b'{}') + framed(
            {'kind': 'claim_lease', 'lease': NOT_ENFORCED_LEASE},
        )
        reader = ParentFrameReader(_ScriptedSocket(data))  # pyright: ignore[reportArgumentType]
        inbox = ParentFrameInbox()
        watch = ClaimLeaseWatch()
        held = HeldRuns()
        held.begin()
        watch.read_runs_from(held.count)
        before_s = time.monotonic()
        with pytest.raises(_Exited) as exited:
            child_main._read_parent_frames(reader, inbox, watch)  # pyright: ignore[reportPrivateUsage]
        assert exited.value.code == child_main.PARENT_GONE_EXIT_CODE
        match inbox.get():
            case core.RunFrame(task_id=task_id):
                assert task_id == TASK_ID
            case other:
                pytest.fail(f'the run frame reaches the inbox, got {other!r}')
        assert watch.verdict(before_s + 3600.0) == NotEnforced()


class TestTheEnd:
    def test_the_child_ends_with_the_claim_lease_code(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_main.os, '_exit', _raise_exit)
        with pytest.raises(_Exited) as exited:
            child_main.end_child_at_lease_end(LeaseEnded(runs=1, overdue_s=0.05))
        assert exited.value.code == CLAIM_LEASE_ENDED_EXIT_CODE

    def test_a_run_frame_carries_its_lease(self) -> None:
        frame = run_frame(task_id=TASK_ID, claim_lease=lease_until(25_000))
        assert isinstance(frame.claim_lease, core.ClaimLeaseUntil)
        assert frame.claim_lease.remaining_ms == 25_000
        assert run_frame(task_id=TASK_ID).claim_lease == 'NOT_ENFORCED'
