"""The proxy of harness/statement_reply_reset.py against a server that only answers: it resets at the chosen answer."""

from __future__ import annotations

import socket
import struct
import threading
import time
from collections.abc import Iterator
from datetime import timedelta

import pytest

from faults.tier1.harness.statement_reply_reset import StatementReplyResetProxy

MARKER = b'SET state = 3'
STARTUP = struct.pack('!II', 8, 196608)
IDLE = b'Z' + struct.pack('!I', 5) + b'I'
IN_TRANSACTION = b'Z' + struct.pack('!I', 5) + b'T'
ROW = b'D' + struct.pack('!I', 6) + b'\x00\x00'


def _message(kind: bytes, body: bytes) -> bytes:
    return kind + struct.pack('!I', len(body) + 4) + body


PARSE_CHOSEN = _message(b'P', b'begin\x00UPDATE q SET state = 3\x00\x00\x00')
PARSE_OTHER = _message(b'P', b'read\x00SELECT 1\x00\x00\x00')
SYNC = _message(b'S', b'')


def _bind(statement: bytes) -> bytes:
    return _message(b'B', b'\x00' + statement + b'\x00\x00\x00\x00\x00\x00\x00')


class _Server:
    """Answers the startup and each Sync with the next of ``states``, and keeps what it read."""

    def __init__(self) -> None:
        self._listener = socket.create_server(('127.0.0.1', 0))
        self.port = int(self._listener.getsockname()[1])
        self.states: list[bytes] = []
        self.closed = 0
        """The connections whose client side (the proxy) closed."""
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                link, _peer = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._answer, args=(link,), daemon=True).start()

    def _answer(self, link: socket.socket) -> None:
        with link, link.makefile('rb') as reader:
            reader.read(len(STARTUP))
            link.sendall(IDLE)
            while header := reader.read(5):
                reader.read(struct.unpack('!I', header[1:])[0] - 4)
                if header[:1] == b'S':
                    link.sendall(self.states.pop(0) if self.states else IDLE)
        self.closed += 1

    def close(self) -> None:
        self._listener.close()


@pytest.fixture
def server() -> Iterator[_Server]:
    made = _Server()
    yield made
    made.close()


@pytest.fixture
def proxy(server: _Server) -> Iterator[StatementReplyResetProxy]:
    made = StatementReplyResetProxy('127.0.0.1', server.port, markers=(MARKER,))
    made.start()
    yield made
    made.close()


def _connect(proxy: StatementReplyResetProxy) -> socket.socket:
    client = socket.create_connection(('127.0.0.1', proxy.port), timeout=5.0)
    client.sendall(STARTUP)
    assert _read(client, len(IDLE)) == IDLE
    client.sendall(PARSE_CHOSEN + PARSE_OTHER + SYNC)
    assert _read(client, len(IDLE)) == IDLE
    return client


def _read(client: socket.socket, count: int) -> bytes:
    data = b''
    while len(data) < count:
        part = client.recv(count - len(data))
        assert part, 'the connection ended'
        data += part
    return data


def _run(client: socket.socket, statement: bytes, answer: bytes = IDLE) -> None:
    client.sendall(_bind(statement) + SYNC)
    assert _read(client, len(answer)) == answer


def test_an_armed_proxy_resets_at_the_answer_to_the_chosen_statement_and_once(
    server: _Server, proxy: StatementReplyResetProxy,
) -> None:
    first, second = _connect(proxy), _connect(proxy)
    proxy.arm()
    _run(first, b'read')
    server.states.append(ROW + ROW + IDLE)
    first.sendall(_bind(b'begin') + SYNC)
    with pytest.raises(ConnectionResetError):
        first.recv(1)
    assert (proxy.reset_count, proxy.lost_rows) == (1, 2)
    _run(second, b'begin')
    assert proxy.reset_count == 1


def test_a_proxy_that_is_not_armed_passes_everything(proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    _run(client, b'begin')
    proxy.arm()
    proxy.disarm()
    _run(client, b'begin')
    assert proxy.reset_count == 0


def test_in_a_transaction_the_reset_waits_for_the_commit(server: _Server, proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    proxy.arm()
    server.states.append(ROW + IN_TRANSACTION)
    _run(client, b'begin', ROW + IN_TRANSACTION)
    client.sendall(_bind(b'read') + SYNC)
    with pytest.raises(ConnectionResetError):
        client.recv(1)
    assert proxy.reset_count == 1


def test_the_answer_to_an_earlier_statement_of_a_pipeline_passes(
    server: _Server, proxy: StatementReplyResetProxy,
) -> None:
    client = _connect(proxy)
    proxy.arm()
    server.states += [ROW + IDLE, ROW + IDLE]
    client.sendall(_bind(b'read') + SYNC + _bind(b'begin') + SYNC)
    with pytest.raises(ConnectionResetError):
        while client.recv(1):
            pass
    assert (proxy.reset_count, proxy.lost_rows) == (1, 1)


def test_a_chosen_statement_that_gave_no_row_passes_and_the_reset_stays_due(
    server: _Server, proxy: StatementReplyResetProxy,
) -> None:
    client = _connect(proxy)
    proxy.arm()
    _run(client, b'begin')
    assert proxy.reset_count == 0
    server.states.append(ROW + IDLE)
    client.sendall(_bind(b'begin') + SYNC)
    with pytest.raises(ConnectionResetError):
        client.recv(1)
    assert (proxy.reset_count, proxy.lost_rows) == (1, 1)


SECOND_MARKER = b'INSERT INTO r'
PARSE_SECOND = _message(b'P', b'write\x00INSERT INTO r VALUES (1) RETURNING 1\x00\x00\x00')


@pytest.fixture
def two_marker_proxy(server: _Server) -> Iterator[StatementReplyResetProxy]:
    made = StatementReplyResetProxy('127.0.0.1', server.port, markers=(MARKER, SECOND_MARKER))
    made.start()
    yield made
    made.close()


def test_a_proxy_with_two_markers_resets_at_either_and_names_the_marker_of_each_reset(
    server: _Server, two_marker_proxy: StatementReplyResetProxy,
) -> None:
    first, second = _connect(two_marker_proxy), _connect(two_marker_proxy)
    for client in (first, second):
        client.sendall(PARSE_SECOND + SYNC)
        assert _read(client, len(IDLE)) == IDLE
    two_marker_proxy.arm(2)
    server.states.append(ROW + IDLE)
    first.sendall(_bind(b'write') + SYNC)
    with pytest.raises(ConnectionResetError):
        first.recv(1)
    server.states.append(ROW + IDLE)
    second.sendall(_bind(b'begin') + SYNC)
    with pytest.raises(ConnectionResetError):
        second.recv(1)
    assert two_marker_proxy.fired_markers == [SECOND_MARKER, MARKER]
    assert (two_marker_proxy.reset_count, two_marker_proxy.lost_rows) == (2, 2)


def test_cut_all_resets_every_open_connection_and_a_new_one_passes(proxy: StatementReplyResetProxy) -> None:
    first, second = _connect(proxy), _connect(proxy)
    assert proxy.cut_all() == 2
    for client in (first, second):
        with pytest.raises(ConnectionResetError):
            client.recv(1)
    assert proxy.cut_links == 2
    _run(_connect(proxy), b'read')
    assert proxy.reset_count == 0


def test_a_hold_stops_the_answers_for_its_time_then_they_pass(proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    hold = timedelta(milliseconds=600)
    assert proxy.hold(hold) == 1
    started = time.monotonic()
    client.sendall(_bind(b'read') + SYNC)
    client.settimeout(hold.total_seconds() / 3)
    with pytest.raises(TimeoutError):
        client.recv(1)
    client.settimeout(5.0)
    assert _read(client, len(IDLE)) == IDLE
    assert time.monotonic() - started >= hold.total_seconds()
    assert proxy.held_links == 1


def test_release_ends_a_hold_before_its_time(proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    assert proxy.hold(timedelta(seconds=60)) == 1
    client.sendall(_bind(b'read') + SYNC)
    proxy.release()
    assert _read(client, len(IDLE)) == IDLE


ROLLBACK_DONE = _message(b'C', b'ROLLBACK\x00')


def test_a_rollback_after_rows_of_the_chosen_statement_resets_nothing(server: _Server, proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    proxy.arm()
    server.states += [ROW + IN_TRANSACTION, ROLLBACK_DONE + IDLE]
    _run(client, b'begin', ROW + IN_TRANSACTION)
    _run(client, b'read', ROLLBACK_DONE + IDLE)
    assert (proxy.reset_count, proxy.lost_rows, proxy.fired_markers) == (0, 0, [])


def test_a_cut_during_a_hold_closes_the_connection_to_the_server_too(server: _Server, proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    assert proxy.hold(timedelta(seconds=60)) == 1
    assert proxy.cut_all() == 1
    with pytest.raises(ConnectionResetError):
        client.recv(1)
    deadline = time.monotonic() + 5.0
    while server.closed < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert server.closed == 1
    proxy.release()


def test_a_second_cut_finds_no_connection_and_does_not_fail(proxy: StatementReplyResetProxy) -> None:
    client = _connect(proxy)
    assert proxy.cut_all() == 1
    with pytest.raises(ConnectionResetError):
        client.recv(1)
    assert proxy.cut_all() == 0
    assert proxy.cut_links == 1
