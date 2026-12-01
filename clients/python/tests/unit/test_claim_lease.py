"""The claim lease of a Python task child on the core's frame link
(``core.ChildFrameLink``): the frames the link hands on, the runs it
counts, the control thread on the link, and, in a child process whose main
thread holds the GIL in a C call, the receipt of the lease and the exit with
the claim-lease code."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Final

import pytest

from horsies import _core as core
from horsies.core.worker import child_main
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.child_main import NativeParentFrames
from horsies.core.worker.claim_lease import CLAIM_LEASE_ENDED_EXIT_CODE
from tests.fixtures.core_frames import (
    framed,
    handler_kind,
    init_meta,
    lease_until,
    run_frame,
    run_meta,
)

pytestmark = [pytest.mark.unit]

TASK_ID: Final = uuid.UUID(int=7)
LINK_WAIT_S: Final = 10.0
"""The longest wait of a test for a frame of the link."""
NOT_YET_S: Final = 0.2
"""The wait for a frame that must not come yet."""
REPOSITORY_ROOT: Final = Path(__file__).resolve().parents[2]

LEASE_MS: Final = 300
"""The lease of the frame that the child under a held GIL receives."""
GIL_HOLD_S: Final = 5
"""How long the main thread of that child holds the GIL in one C call: far
past the lease."""
GIL_HELD_PAUSE_S: Final = 0.3
"""The wait after the child said it enters the C call, before the lease is
sent: the main thread holds the GIL by then."""
EXIT_SLACK_S: Final = 0.5
"""The longest time from the end of the lease to the exit of the child that
the test accepts: the stated budget of the exit, the 500 ms kill margin of
the worker between the end of its fail-closed window and the reaper."""
READY_LINE: Final = 'holding the GIL'

GIL_CHILD: Final = """
import ctypes
import sys

from horsies import _core as core

link = core.ChildFrameLink(int(sys.argv[1]))
init = link.next_frame(None)
assert isinstance(init, core.InitFrame), init
link.start_lease_watch()
link.begin_run()
print({ready!r}, flush=True)
# PyDLL keeps the GIL during the foreign call.
ctypes.PyDLL(None).sleep({hold})
sys.exit(0)
"""


def _task_init() -> bytes:
    return framed(init_meta())


def _claim_lease_frame(remaining_ms: int) -> bytes:
    return framed({'kind': 'claim_lease', 'lease': lease_until(remaining_ms)})


@pytest.fixture
def link_pair() -> Iterator[tuple[NativeParentFrames, socket.socket]]:
    """A frame link on one end of a socket pair, and the parent's end."""
    child_end, parent_end = socket.socketpair()
    try:
        yield NativeParentFrames(core.ChildFrameLink(child_end.fileno())), parent_end
    finally:
        parent_end.close()
        child_end.close()


class TestTheExitCode:
    def test_the_protocol_names_the_exit_code(self) -> None:
        assert CLAIM_LEASE_ENDED_EXIT_CODE == 83
        assert CLAIM_LEASE_ENDED_EXIT_CODE == core.protocol_numbers().claim_lease_ended_exit_code

    def test_a_run_frame_carries_its_lease(self) -> None:
        frame = run_frame(task_id=TASK_ID, claim_lease=lease_until(25_000))
        assert isinstance(frame.claim_lease, core.ClaimLeaseUntil)
        assert frame.claim_lease.remaining_ms == 25_000
        assert run_frame(task_id=TASK_ID).claim_lease == 'NOT_ENFORCED'


class TestTheLink:
    def test_a_task_child_gets_its_runs_and_no_lease_frame(
        self,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        """After the init frame of a task child, the link keeps each claim
        lease frame; the run frame and the stop frame reach the host."""
        frames, parent = link_pair
        parent.sendall(_task_init())
        assert isinstance(frames.next_frame_within(LINK_WAIT_S), core.InitFrame)
        parent.sendall(
            _claim_lease_frame(60_000)
            + framed(run_meta(task_id=TASK_ID, claim_lease=lease_until(60_000)), b'{}')
            + framed({'kind': 'stop'}),
        )
        match frames.next_frame_within(LINK_WAIT_S):
            case core.RunFrame(task_id=task_id):
                assert task_id == TASK_ID
            case other:
                pytest.fail(f'the run frame comes next, got {other!r}')
        assert isinstance(frames.next_frame_within(LINK_WAIT_S), core.StopFrame)

    def test_the_handler_child_gets_a_lease_frame(
        self,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        frames, parent = link_pair
        parent.sendall(framed(init_meta(child_kind=handler_kind())) + _claim_lease_frame(5))
        assert isinstance(frames.next_frame_within(LINK_WAIT_S), core.InitFrame)
        assert isinstance(frames.next_frame_within(LINK_WAIT_S), core.ClaimLeaseFrame)

    def test_a_bounded_read_with_no_frame_raises_timeout_error(
        self,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        frames, _parent = link_pair
        with pytest.raises(TimeoutError):
            _ = frames.next_frame_within(NOT_YET_S)

    def test_the_end_of_the_channel_raises_eof_error_also_after_the_end(
        self,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        frames, parent = link_pair
        parent.close()
        with pytest.raises(EOFError):
            _ = frames.next_frame_within(LINK_WAIT_S)
        with pytest.raises(EOFError):
            _ = frames.next_frame_within(LINK_WAIT_S)

    @pytest.mark.parametrize('fd', [-1, -2])
    def test_a_negative_descriptor_raises_value_error(self, fd: int) -> None:
        """``socket.fileno()`` of a closed socket is -1: the link refuses it
        before it borrows the descriptor."""
        with pytest.raises(ValueError, match='at least 0'):
            _ = core.ChildFrameLink(fd)

    def test_the_runs_held_count_from_begin_to_end(
        self,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        frames, _parent = link_pair
        frames.link.begin_run()
        frames.link.begin_run()
        assert frames.link.runs_held() == 2
        frames.link.end_run()
        frames.link.end_run()
        assert frames.link.runs_held() == 0
        with pytest.raises(RuntimeError):
            frames.link.end_run()
        assert frames.link.runs_held() == 0


class _Exited(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def _raise_exit(code: int) -> None:
    raise _Exited(code)


class TestTheControlThread:
    def test_it_hands_runs_to_the_inbox_and_ends_the_child_when_the_parent_is_gone(
        self,
        monkeypatch: pytest.MonkeyPatch,
        link_pair: tuple[NativeParentFrames, socket.socket],
    ) -> None:
        """The run frame reaches the inbox; the claim lease frame before it
        does not. The end of the channel ends the child as parent-gone."""
        monkeypatch.setattr(child_main.os, '_exit', _raise_exit)
        frames, parent = link_pair
        parent.sendall(_task_init())
        assert isinstance(frames.next_frame_within(LINK_WAIT_S), core.InitFrame)
        parent.sendall(
            _claim_lease_frame(60_000)
            + framed(run_meta(task_id=TASK_ID, claim_lease=lease_until(60_000)), b'{}'),
        )
        parent.close()
        inbox = ParentFrameInbox()
        with pytest.raises(_Exited) as exited:
            child_main._read_parent_frames(frames, inbox)
        assert exited.value.code == child_main.PARENT_GONE_EXIT_CODE
        match inbox.get():
            case core.RunFrame(task_id=task_id):
                assert task_id == TASK_ID
            case other:
                pytest.fail(f'the run frame reaches the inbox, got {other!r}')


def test_a_child_whose_main_thread_holds_the_gil_ends_at_its_lease(tmp_path: Path) -> None:
    """The main thread of the child holds the GIL in one C call for
    ``GIL_HOLD_S``. The lease frame is sent while it holds it: the link
    thread records it at its receipt, and the watch ends the child with the
    claim-lease code at the end of the lease, long before the call
    returns. Neither needs the GIL."""
    script = tmp_path / 'gil_child.py'
    script.write_text(GIL_CHILD.format(ready=READY_LINE, hold=GIL_HOLD_S), encoding='utf-8')
    parent_end, child_end = socket.socketpair()
    child = subprocess.Popen(
        [sys.executable, str(script), str(child_end.fileno())],
        pass_fds=(child_end.fileno(),),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        text=True,
        cwd=REPOSITORY_ROOT,
    )
    child_end.close()
    try:
        parent_end.sendall(_task_init())
        assert child.stdout is not None
        assert child.stdout.readline().strip() == READY_LINE
        time.sleep(GIL_HELD_PAUSE_S)
        sent_s = time.monotonic()
        parent_end.sendall(_claim_lease_frame(LEASE_MS))
        code = child.wait(timeout=GIL_HOLD_S + LINK_WAIT_S)
        after_send_s = time.monotonic() - sent_s
    finally:
        if child.poll() is None:
            child.kill()
            _ = child.wait()
        parent_end.close()

    lease_s = LEASE_MS / 1000
    assert code == CLAIM_LEASE_ENDED_EXIT_CODE, (code, after_send_s)
    assert lease_s <= after_send_s <= lease_s + EXIT_SLACK_S, after_send_s
