"""Frame reads and writes of a worker child on its socket to the parent: the
reader of the version-2 child (``child_main.ParentFrameReader`` on
``core.FrameReader``) and its frame writes (``_send_child_frame``, and
``write_child_frame``, which the writer thread of a shared child uses)."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import struct
import threading
import tracemalloc
import uuid
from typing import Final, NoReturn, cast

import pytest

from horsies import _core as core
from horsies.core.worker import child_main
from horsies.core.worker.child_frames import (
    NoTaskLoop,
    ParentFrame,
    ReadyFrame,
    ResultFrame,
    RssMb,
    RssUnreadable,
    SharedResultFrame,
    StartReported,
    encode_child_frame,
)
from horsies.core.worker.child_main import (
    BAD_PARENT_FRAME_EXIT_CODE,
    CHILD_DEFECT_EXIT_CODE,
    READ_CHUNK_BYTES,
    PARENT_GONE_EXIT_CODE,
    ParentFrameReader,
    _send_child_frame,  # pyright: ignore[reportPrivateUsage]
    write_child_frame,
)
from horsies.core.worker.run_return import ResultEnvelope
from horsies.core.worker.shared_child import FrameWriter
from tests.fixtures.core_frames import framed, run_meta
from tests.fixtures.run_return import STARTED_AT

pytestmark = [pytest.mark.unit]

_HEADER: Final = struct.Struct('>IQ')
_MAX_META_BYTES: Final = 1 << 20
"""The bound of the metadata of a frame in the core reader."""


class _ScriptedSocket:
    """Serves ``data`` in reads of at most ``chunk`` bytes, then the end of
    the stream. Records the size that each read asked for, and each write."""

    def __init__(self, data: bytes, chunk: int) -> None:
        self._data = data
        self._at = 0
        self._chunk = chunk
        self.read_sizes: list[int] = []
        self.writes: list[bytes] = []

    def recv(self, size: int) -> bytes:
        self.read_sizes.append(size)
        count = min(size, self._chunk, len(self._data) - self._at)
        got = self._data[self._at : self._at + count]
        self._at += count
        return got

    def sendall(self, data: bytes) -> None:
        self.writes.append(bytes(data))


class _Exited(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def _raise_exit(code: int) -> None:
    raise _Exited(code)


def _task_id(index: int) -> uuid.UUID:
    return uuid.UUID(int=index + 1)


def _run_bytes(index: int, input_json: str = '{"job_id":1}') -> bytes:
    return framed(run_meta(task_id=_task_id(index)), input_json.encode('utf-8'))


def _stop_bytes() -> bytes:
    return framed({'kind': 'stop'})


type _Seen = tuple[uuid.UUID, str] | str
"""What a test compares of a frame: the task and the input of a run frame,
the kind of any other frame."""


def _seen(frame: ParentFrame) -> _Seen:
    match frame:
        case core.RunFrame(task_id=task_id, input=input_json):
            return (task_id, input_json)
        case core.StopFrame():
            return 'stop'
        case core.InitFrame():
            return 'init'
        case core.SharedRunFrame():
            return 'shared_run'
        case core.CancelRunFrame():
            return 'cancel_run'
        case core.EventsFrame():
            return 'events'


def _reader(data: bytes, chunk: int) -> tuple[ParentFrameReader, _ScriptedSocket]:
    scripted = _ScriptedSocket(data, chunk)
    return ParentFrameReader(cast('socket.socket', scripted)), scripted


def _large_input() -> str:
    return json.dumps({'blob': 'x' * (READ_CHUNK_BYTES * 3)})


def test_frames_that_arrive_together_are_read_in_one_read() -> None:
    reader, scripted = _reader(_run_bytes(0) + _run_bytes(1) + _stop_bytes(), chunk=1 << 20)

    received = [_seen(reader.next_frame()) for _ in range(3)]

    assert received == [
        (_task_id(0), '{"job_id":1}'),
        (_task_id(1), '{"job_id":1}'),
        'stop',
    ]
    assert len(scripted.read_sizes) == 1


@pytest.mark.parametrize('chunk', [1, 7, _HEADER.size, 4096, 1 << 20])
def test_every_chunking_gives_the_same_frames(chunk: int) -> None:
    large = _large_input()
    data = _run_bytes(0) + _run_bytes(1, large) + _run_bytes(2) + _stop_bytes()
    reader, _ = _reader(data, chunk)

    received = [_seen(reader.next_frame()) for _ in range(4)]

    assert received == [
        (_task_id(0), '{"job_id":1}'),
        (_task_id(1), large),
        (_task_id(2), '{"job_id":1}'),
        'stop',
    ]


@pytest.mark.parametrize('chunk', [997, 1 << 20])
def test_frames_that_cross_the_end_of_a_read_are_read_whole(chunk: int) -> None:
    """More small frames than one read takes: a frame cut by the end of a
    read is completed by the next read."""
    data = b''.join(_run_bytes(index) for index in range(1_000))
    assert len(data) > 2 * READ_CHUNK_BYTES
    reader, _ = _reader(data, chunk)

    received = [_seen(reader.next_frame()) for _ in range(1_000)]

    assert received == [(_task_id(index), '{"job_id":1}') for index in range(1_000)]


def test_each_read_asks_for_at_most_the_read_chunk() -> None:
    """A body larger than one read arrives in reads of ``READ_CHUNK_BYTES``
    at most, and the frame comes whole."""
    large = _large_input()
    reader, scripted = _reader(_run_bytes(0, large) + _run_bytes(1), chunk=1 << 20)

    received = [_seen(reader.next_frame()) for _ in range(2)]

    assert received == [(_task_id(0), large), (_task_id(1), '{"job_id":1}')]
    assert len(scripted.read_sizes) > 1
    assert set(scripted.read_sizes) == {READ_CHUNK_BYTES}


def test_a_parent_gone_in_the_middle_of_a_frame_is_the_end_of_the_stream() -> None:
    whole = _run_bytes(0)
    reader, _ = _reader(whole[: len(whole) - 1], chunk=1 << 20)

    with pytest.raises(EOFError):
        reader.next_frame()


def test_a_parent_gone_between_frames_is_the_end_of_the_stream() -> None:
    reader, _ = _reader(_run_bytes(0), chunk=1 << 20)
    assert _seen(reader.next_frame()) == (_task_id(0), '{"job_id":1}')

    with pytest.raises(EOFError):
        reader.next_frame()


def test_a_header_over_the_bounds_ends_the_process(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(child_main.os, '_exit', _raise_exit)
    reader, _ = _reader(_HEADER.pack(_MAX_META_BYTES + 1, 0), chunk=1 << 20)

    with (
        caplog.at_level(logging.CRITICAL, logger='horsies.worker'),
        pytest.raises(_Exited) as exited,
    ):
        reader.next_frame()

    assert exited.value.code == BAD_PARENT_FRAME_EXIT_CODE
    assert [record.getMessage() for record in caplog.records] == [
        f'Parent sent a frame over the bounds: {_MAX_META_BYTES + 1} metadata '
        'bytes, 0 body bytes',
    ]


def test_a_run_frame_without_a_claim_time_ends_the_process(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The child fences every write of the attempt on the claim time, so a
    run frame without one is a bad parent frame."""
    monkeypatch.setattr(child_main.os, '_exit', _raise_exit)
    meta = run_meta(task_id=_task_id(0))
    del meta['claimed_at']
    reader, _ = _reader(framed(meta, b'{}'), chunk=1 << 20)

    with (
        caplog.at_level(logging.CRITICAL, logger='horsies.worker'),
        pytest.raises(_Exited) as exited,
    ):
        reader.next_frame()

    assert exited.value.code == BAD_PARENT_FRAME_EXIT_CODE
    assert [record.getMessage() for record in caplog.records] == [
        "Parent sent a bad frame: field 'claimed_at' is missing",
    ]


def test_a_small_child_frame_is_one_write() -> None:
    scripted = _ScriptedSocket(b'', chunk=1)
    frame = ReadyFrame(pid=1, rss=RssUnreadable())

    _send_child_frame(cast('socket.socket', scripted), frame)

    assert scripted.writes == [encode_child_frame(frame)]


def test_a_large_child_frame_is_one_write() -> None:
    """The child writes each frame in one write, also a frame whose body is
    larger than a read of the parent."""
    scripted = _ScriptedSocket(b'', chunk=1)
    frame = ResultFrame(
        task_id=_task_id(0),
        end=ResultEnvelope(json.dumps({'ok': 'x' * (READ_CHUNK_BYTES * 2)})),
        started=StartReported(STARTED_AT),
        rss=RssUnreadable(),
        task_loop=NoTaskLoop(),
    )

    _send_child_frame(cast('socket.socket', scripted), frame)

    assert scripted.writes == [encode_child_frame(frame)]
    assert len(scripted.writes[0]) > READ_CHUNK_BYTES * 2


class _Exited(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(code)
        self.code = code


def _read_until_eof(peer: socket.socket, received: list[bytes]) -> threading.Thread:
    """A thread that appends what ``peer`` receives to ``received`` until the
    end of the stream."""

    def read() -> None:
        while True:
            part = peer.recv(1 << 20)
            if not part:
                return
            received.append(part)

    thread = threading.Thread(target=read, name='test-peer-reader')
    thread.start()
    return thread


@pytest.mark.parametrize('chars', [0, 1, 3 * (1 << 20)])
def test_write_child_frame_writes_the_bytes_that_encode_child_frame_gives(
    chars: int,
) -> None:
    """A result frame whose body is larger than the socket buffer, and one
    with an empty body, arrive byte for byte as ``encode_child_frame``
    gives them."""
    frame = SharedResultFrame(
        dispatch=3,
        task_id=_task_id(3),
        end=ResultEnvelope('x' * chars),
        started=StartReported(STARTED_AT),
        rss=RssMb(1.0),
    )
    expected = encode_child_frame(frame)
    here, there = socket.socketpair()
    received: list[bytes] = []
    reader = _read_until_eof(there, received)
    try:
        write_child_frame(here, frame)
        here.shutdown(socket.SHUT_WR)
        reader.join()
    finally:
        here.close()
        there.close()

    assert b''.join(received) == expected


def test_write_child_frame_ends_the_child_when_the_parent_is_gone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def exit_now(code: int) -> NoReturn:
        raise _Exited(code)

    monkeypatch.setattr(child_main.os, '_exit', exit_now)
    here, there = socket.socketpair()
    there.close()
    try:
        with pytest.raises(_Exited) as exited:
            write_child_frame(here, ReadyFrame(pid=1, rss=RssUnreadable()))
    finally:
        here.close()

    assert exited.value.code == PARENT_GONE_EXIT_CODE


def _large_result_frame() -> SharedResultFrame:
    return SharedResultFrame(
        dispatch=3,
        task_id=_task_id(3),
        end=ResultEnvelope('x' * (3 * (1 << 20))),
        started=StartReported(STARTED_AT),
        rss=RssMb(1.0),
    )


def test_a_default_socket_timeout_does_not_reach_the_channel_to_the_parent() -> None:
    """An app preload imports the app before it forks, and the app (or a
    library) can call ``socket.setdefaulttimeout``. A socket made from a
    descriptor takes that timeout, and a timeout makes the descriptor
    non-blocking. The child makes its channel blocking, so a result larger
    than the socket buffer is written in full."""
    frame = _large_result_frame()
    expected = encode_child_frame(frame)
    here, there = socket.socketpair()
    received: list[bytes] = []
    reader = _read_until_eof(there, received)
    socket.setdefaulttimeout(5.0)
    try:
        channel = child_main.open_parent_channel(os.dup(here.fileno()))
    finally:
        socket.setdefaulttimeout(None)
    try:
        assert channel.gettimeout() is None
        assert os.get_blocking(channel.fileno())
        write_child_frame(channel, frame)
        channel.shutdown(socket.SHUT_WR)
        reader.join()
    finally:
        channel.close()
        here.close()
        there.close()

    assert b''.join(received) == expected


def test_write_child_frame_ends_the_child_loud_when_the_channel_is_not_blocking(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """No room in a channel that is not blocking is a defect of the child,
    not a parent that left: the child ends with the defect code, and the log
    names the channel and the cause."""

    def exit_now(code: int) -> NoReturn:
        raise _Exited(code)

    monkeypatch.setattr(child_main.os, '_exit', exit_now)
    here, there = socket.socketpair()
    here.setblocking(False)
    try:
        with caplog.at_level(logging.CRITICAL, logger='horsies.worker'):
            with pytest.raises(_Exited) as exited:
                write_child_frame(here, _large_result_frame())
    finally:
        here.close()
        there.close()

    assert exited.value.code == CHILD_DEFECT_EXIT_CODE
    assert 'not blocking (EAGAIN)' in caplog.text


class _FdOnly:
    """The part of a socket that ``write_child_frame`` reads: its descriptor."""

    def __init__(self, fd: int) -> None:
        self._fd = fd

    def fileno(self) -> int:
        return self._fd


def test_write_child_frame_ends_the_child_loud_with_the_errno_of_any_other_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A write that fails with an errno that is no closed channel (here
    ``EBADF``: a descriptor open for reading only) ends the child with the
    defect code, and the log names the errno."""

    def exit_now(code: int) -> NoReturn:
        raise _Exited(code)

    monkeypatch.setattr(child_main.os, '_exit', exit_now)
    read_only = os.open(os.devnull, os.O_RDONLY)
    try:
        with caplog.at_level(logging.CRITICAL, logger='horsies.worker'):
            with pytest.raises(_Exited) as exited:
                write_child_frame(
                    cast('socket.socket', _FdOnly(read_only)),
                    ReadyFrame(pid=1, rss=RssUnreadable()),
                )
    finally:
        os.close(read_only)

    assert exited.value.code == CHILD_DEFECT_EXIT_CODE
    assert 'errno 9' in caplog.text


LARGE_RESULT_BYTES: Final = 64 * (1 << 20)
"""The size of the result of the test of the writer."""

TICK_S: Final = 0.010
"""The pause of the loop thread between two ticks."""

MAX_TICK_GAP_S: Final = 0.050
"""The longest gap between two ticks while the writer writes. A writer that
holds the GIL for a copy of the result stalls the loop thread for that
copy."""

MAX_PYTHON_COPY_BYTES: Final = 4 * (1 << 20)
"""The most traced bytes above the reading before the write that the write
may reach: the objects of the frame. One copy of the result is 16 times
this."""


def test_the_writer_holds_neither_the_gil_nor_a_copy_of_a_large_result() -> None:
    """The writer thread writes a frame whose result has
    ``LARGE_RESULT_BYTES`` bytes to a socket pair, while the loop thread ticks
    every ``TICK_S``. The largest gap between two ticks stays under
    ``MAX_TICK_GAP_S``, and ``tracemalloc`` sees no Python copy of the
    envelope: no ``bytes`` of the encoded result and no encoded text."""
    text = 'x' * LARGE_RESULT_BYTES
    frame = SharedResultFrame(
        dispatch=1,
        task_id=_task_id(1),
        end=ResultEnvelope(text),
        started=StartReported(STARTED_AT),
        rss=RssMb(1.0),
    )
    parent_end, child_end = socket.socketpair()
    writer = FrameWriter(lambda sent: write_child_frame(child_end, sent), capacity=2)
    received_bytes = 0
    parent_read = threading.Event()
    buffer = bytearray(1 << 20)

    def drain() -> None:
        nonlocal received_bytes
        while True:
            count = parent_end.recv_into(buffer)
            if count == 0:
                parent_read.set()
                return
            received_bytes += count

    drainer = threading.Thread(target=drain, name='test-parent-drain')

    async def tick_until_read() -> float:
        loop = asyncio.get_running_loop()
        ticks = [loop.time()]
        while not parent_read.is_set():
            await asyncio.sleep(TICK_S)
            ticks.append(loop.time())
        return max(later - earlier for earlier, later in zip(ticks, ticks[1:]))

    def finish_writes() -> None:
        writer.close(60.0)
        child_end.shutdown(socket.SHUT_WR)

    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    try:
        assert writer.start().is_ok()
        drainer.start()
        baseline = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        writer.send_result('task', frame)
        closer = threading.Thread(target=finish_writes, name='test-writer-close')
        closer.start()
        largest_gap = asyncio.run(tick_until_read())
        closer.join()
        drainer.join()
        peak_above = tracemalloc.get_traced_memory()[1] - baseline
    finally:
        parent_end.close()
        child_end.close()
        if not tracing:
            tracemalloc.stop()

    assert received_bytes > LARGE_RESULT_BYTES
    assert largest_gap < MAX_TICK_GAP_S, largest_gap
    assert peak_above < MAX_PYTHON_COPY_BYTES, peak_above
