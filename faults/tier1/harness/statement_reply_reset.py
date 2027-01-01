"""A proxy of the PostgreSQL wire protocol that resets the connection at the answer to a chosen statement.

It reads the messages of both directions. When a connection runs a statement whose text has the marker, and the
server says that the connection is idle again, the statement has committed. The proxy then drops this answer and sends
a TCP reset to the client. So a row that asks for a reset gets it at the statement that it names, and not by luck.

The proxy runs on a thread of its own: a blocking call of a test does not hold back the traffic.
"""

from __future__ import annotations

import asyncio
import socket
import struct
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Final

from faults.tier1.harness.toxiproxy import ToxiproxyClient

BEGIN_OF_ATTEMPTS_MARKER: Final = b'SET state = 3, begun_at = greatest('
"""A part of the text of each statement that begins claimed attempts (`core/store/src/broker/claims.rs`)."""

WORKER_PROXY: Final = 'worker-pg'
SSL_REQUEST_CODE: Final = 80877103
START_BOUND_S: Final = 10.0
"""Engine tuning: the wait for the thread of the proxy to listen or to end. It decides no result of a row."""


class _LinkState:
    """What the two directions of one connection know of the statement that the client runs."""

    __slots__ = ('chosen_statements', 'runs_a_chosen_statement')

    def __init__(self) -> None:
        self.chosen_statements: set[bytes] = set()
        self.runs_a_chosen_statement = False


class StatementReplyResetProxy:
    """Forwards PostgreSQL traffic, and resets the connection at the answer to a statement with the marker."""

    def __init__(self, upstream_host: str, upstream_port: int, *, marker: bytes, listen_host: str = '127.0.0.1') -> None:
        self._upstream = (upstream_host, upstream_port)
        self._marker = marker
        self._listen_host = listen_host
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name='statement-reply-reset', daemon=True)
        self._server: asyncio.AbstractServer | None = None
        self._links: set[asyncio.Task[None]] = set()
        self._resets_left = 0
        self.reset_count = 0
        self.port = 0

    def start(self) -> None:
        self._thread.start()
        asyncio.run_coroutine_threadsafe(self._open(), self._loop).result(START_BOUND_S)

    def close(self) -> None:
        asyncio.run_coroutine_threadsafe(self._end(), self._loop).result(START_BOUND_S)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(START_BOUND_S)
        self._loop.close()

    def arm(self, resets: int = 1) -> None:
        """Resets the next ``resets`` answers to a statement with the marker that begins after this call."""
        self._resets_left = resets

    def disarm(self) -> None:
        self._resets_left = 0

    async def _open(self) -> None:
        self._server = await asyncio.start_server(self._serve, self._listen_host, 0)
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def _end(self) -> None:
        if self._server is not None:
            self._server.close()
        for link in tuple(self._links):
            link.cancel()
        await asyncio.gather(*self._links, return_exceptions=True)

    async def _serve(self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
        link = asyncio.current_task()
        assert link is not None
        self._links.add(link)
        try:
            server, to_server = await asyncio.open_connection(*self._upstream)
        except OSError:
            to_client.close()
            self._links.discard(link)
            return
        state = _LinkState()
        directions = (
            asyncio.create_task(self._from_client(state, client, to_server)),
            asyncio.create_task(self._from_server(state, server, to_client)),
        )
        try:
            await asyncio.wait(directions, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for direction in directions:
                direction.cancel()
            await asyncio.gather(*directions, return_exceptions=True)
            to_client.close()
            to_server.close()
            self._links.discard(link)

    async def _from_client(self, state: _LinkState, client: asyncio.StreamReader, to_server: asyncio.StreamWriter) -> None:
        while True:
            header = await client.readexactly(8)
            length, code = struct.unpack('!II', header)
            to_server.write(header + await client.readexactly(length - 8))
            await to_server.drain()
            if code != SSL_REQUEST_CODE:
                break
        while True:
            kind, body = await _message(client)
            self._note_client_message(state, kind, body)
            to_server.write(kind + struct.pack('!I', len(body) + 4) + body)
            await to_server.drain()

    def _note_client_message(self, state: _LinkState, kind: bytes, body: bytes) -> None:
        match kind:
            case b'P':  # Parse: the name of the statement, then its text
                name, text, _rest = body.split(b'\x00', 2)
                if self._marker in text:
                    state.chosen_statements.add(name)
                else:
                    state.chosen_statements.discard(name)
            case b'B' if self._resets_left > 0:  # Bind: the name of the portal, then of the statement
                _portal, name, _rest = body.split(b'\x00', 2)
                state.runs_a_chosen_statement |= name in state.chosen_statements
            case b'Q' if self._resets_left > 0:  # a simple query
                state.runs_a_chosen_statement |= self._marker in body
            case _:
                pass

    async def _from_server(self, state: _LinkState, server: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
        first = await server.readexactly(1)
        if first in (b'N', b'S'):  # the answer to an SSLRequest has no length
            to_client.write(first)
            await to_client.drain()
            first = await server.readexactly(1)
        kind, body = first, await _body(server)
        while True:
            # ReadyForQuery with the state `I`: no transaction is open, so the statement has committed.
            if kind == b'Z' and body == b'I' and state.runs_a_chosen_statement and self._resets_left > 0:
                self._resets_left -= 1
                self.reset_count += 1
                _reset(to_client)
                return
            to_client.write(kind + struct.pack('!I', len(body) + 4) + body)
            await to_client.drain()
            kind, body = await _message(server)


async def _body(reader: asyncio.StreamReader) -> bytes:
    (length,) = struct.unpack('!I', await reader.readexactly(4))
    return await reader.readexactly(length - 4)


async def _message(reader: asyncio.StreamReader) -> tuple[bytes, bytes]:
    return await reader.readexactly(1), await _body(reader)


def _reset(writer: asyncio.StreamWriter) -> None:
    """Closes with a TCP reset: a linger time of 0."""
    connected = writer.get_extra_info('socket')
    connected.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    writer.close()


def _own_address_towards(host: str, port: int) -> str:
    """The address of this container in the network of ``host``. Sends nothing: a UDP connect only picks the route."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect((host, port))
        return str(probe.getsockname()[0])


@contextmanager
def begin_reply_resets(toxiproxy: ToxiproxyClient) -> Iterator[StatementReplyResetProxy]:
    """Puts the proxy behind ``worker-pg``: worker, Toxiproxy, this proxy, PostgreSQL. At the end the old way is back.

    Each connection of ``worker-pg`` closes at the start and at the end, so enter it before the worker starts.
    """
    before = toxiproxy.get_proxy(WORKER_PROXY)
    listen, upstream = f'0.0.0.0:{str(before["listen"]).rsplit(":", 1)[1]}', str(before['upstream'])
    host, port = upstream.rsplit(':', 1)
    proxy = StatementReplyResetProxy(host, int(port), marker=BEGIN_OF_ATTEMPTS_MARKER, listen_host='0.0.0.0')
    proxy.start()
    try:
        address = _own_address_towards(host, int(port))
        toxiproxy.repoint_proxy(WORKER_PROXY, listen=listen, upstream=f'{address}:{proxy.port}')
        yield proxy
    finally:
        toxiproxy.repoint_proxy(WORKER_PROXY, listen=listen, upstream=upstream)
        proxy.close()
