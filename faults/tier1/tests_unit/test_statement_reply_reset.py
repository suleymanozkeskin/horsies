"""The proxy of harness/statement_reply_reset.py against a server that only answers: it resets at the chosen answer."""

from __future__ import annotations

import socket
import struct
import threading
from collections.abc import Iterator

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

    def close(self) -> None:
        self._listener.close()


@pytest.fixture
def server() -> Iterator[_Server]:
    made = _Server()
    yield made
    made.close()


@pytest.fixture
def proxy(server: _Server) -> Iterator[StatementReplyResetProxy]:
    made = StatementReplyResetProxy('127.0.0.1', server.port, marker=MARKER)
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
