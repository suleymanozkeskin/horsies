"""A PostgreSQL wire-protocol proxy that cuts or drops answers of wake-up begins.

The proxy tracks prepared statement names containing `perennial_begin_wake_up`
on every connection from the moment the connection opens, so warm connections
from earlier runs are matched too. It supports two faults:

- `arm_cut_before_begin`: resets the connection on `Bind` (or simple `Query`)
  of a begin before forwarding it to PostgreSQL.
- `arm_lose_begin_answer`: lets PostgreSQL commit the autocommit begin, then
  resets the client connection before forwarding any byte of an answer whose
  rows contain `BEGUN` and end idle (`Z` with `I`).
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Final
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

BEGIN_MARKER: Final = b'perennial_begin_wake_up'
BEGUN_VALUE: Final = b'\x00\x00\x00\x05BEGUN'
"""Length-prefixed PostgreSQL DataRow value for status 'BEGUN' (does not match 'ALREADY_BEGUN')."""
FORWARDER_HOST: Final = '127.0.0.1'
POSTGRES_PORT: Final = 5432
SSL_REQUEST_CODE: Final = 80877103
GSSENC_REQUEST_CODE: Final = 80877104
CALL_BOUND_S: Final = 10.0
"""Bound for control calls on the proxy thread; each only opens or closes local sockets."""


class _LinkState:
    """Statement tracking state for one proxied connection."""

    __slots__ = ('chosen_statements', 'chosen_since_sync', 'answers_due')

    def __init__(self) -> None:
        self.chosen_statements: set[bytes] = set()
        self.chosen_since_sync = False
        self.answers_due: deque[bool] = deque()


def _plaintext_url(url: str) -> str:
    parts = urlsplit(url)
    kept = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != 'sslmode']
    kept.append(('sslmode', 'disable'))
    return urlunsplit(parts._replace(query=urlencode(kept)))


def _reset(writer: asyncio.StreamWriter) -> None:
    """Close a socket with TCP RST so the peer sees a connection cut."""
    connected = writer.get_extra_info('socket')
    if connected is not None:
        with contextlib.suppress(OSError):
            connected.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    writer.close()


async def _read_body(reader: asyncio.StreamReader) -> bytes:
    (length,) = struct.unpack('!I', await reader.readexactly(4))
    return await reader.readexactly(length - 4)


async def _read_message(reader: asyncio.StreamReader) -> tuple[bytes, bytes]:
    return await reader.readexactly(1), await _read_body(reader)


class BeginProxy:
    """Forwards PostgreSQL traffic and injects faults into wake-up begins."""

    def __init__(self, database_url: str) -> None:
        self._database = urlsplit(database_url)
        assert self._database.hostname is not None, f'database URL {database_url} has no host'
        self._cuts_left = 0
        self._losses_left = 0
        self.cuts_fired = 0
        self.lost_answers_fired = 0
        self._links: set[asyncio.Task[None]] = set()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name='begin-proxy', daemon=True)
        self._thread.start()
        self._server = self._run(lambda: asyncio.start_server(self._serve, FORWARDER_HOST, 0))

    @property
    def url(self) -> str:
        """Plaintext URL routed through this proxy."""
        user, at, _ = self._database.netloc.rpartition('@')
        port = self._server.sockets[0].getsockname()[1]
        proxied = urlunsplit(self._database._replace(netloc=f'{user}{at}{FORWARDER_HOST}:{port}'))
        return _plaintext_url(proxied)

    def arm_cut_before_begin(self, count: int = 1) -> None:
        """Cut the next `count` wake-up begins before forwarding them."""

        async def arm() -> None:
            self._cuts_left = count

        self._run(arm)

    def arm_lose_begin_answer(self, count: int = 1) -> None:
        """Drop the next `count` committed `BEGUN` answers before forwarding them."""

        async def arm() -> None:
            self._losses_left = count

        self._run(arm)

    def close(self) -> None:
        """Close all proxied connections and stop the proxy thread."""

        async def stop() -> None:
            self._server.close()
            for task in tuple(self._links):
                task.cancel()
            if self._links:
                await asyncio.gather(*self._links, return_exceptions=True)

        self._run(stop)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=CALL_BOUND_S)
        self._loop.close()

    def _run[T](self, call: Callable[[], Awaitable[T]]) -> T:
        async def run() -> T:
            return await call()

        return asyncio.run_coroutine_threadsafe(run(), self._loop).result(timeout=CALL_BOUND_S)

    async def _serve(self, client: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
        link = asyncio.current_task()
        assert link is not None
        self._links.add(link)
        try:
            server, to_server = await asyncio.open_connection(
                self._database.hostname,
                self._database.port or POSTGRES_PORT,
            )
        except BaseException:
            to_client.close()
            self._links.discard(link)
            raise
        state = _LinkState()
        directions = (
            asyncio.create_task(self._from_client(state, client, to_client, to_server)),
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

    def _should_cut_client_message(self, state: _LinkState, kind: bytes, body: bytes) -> bool:
        """Update prepared statement tracking; return True to cut before forwarding."""
        match kind:
            case b'P':
                name, text, _rest = body.split(b'\x00', 2)
                if BEGIN_MARKER in text:
                    state.chosen_statements.add(name)
                else:
                    state.chosen_statements.discard(name)
                return False
            case b'C':
                if body.startswith(b'S'):
                    name = body[1:].split(b'\x00', 1)[0]
                    state.chosen_statements.discard(name)
                return False
            case b'B':
                _portal, name, _rest = body.split(b'\x00', 2)
                is_begin = name in state.chosen_statements
                if is_begin and self._cuts_left > 0:
                    self._cuts_left -= 1
                    self.cuts_fired += 1
                    return True
                state.chosen_since_sync |= is_begin
                return False
            case b'S':
                state.answers_due.append(state.chosen_since_sync)
                state.chosen_since_sync = False
                return False
            case b'Q':
                is_begin = BEGIN_MARKER in body
                if is_begin and self._cuts_left > 0:
                    self._cuts_left -= 1
                    self.cuts_fired += 1
                    return True
                state.answers_due.append(is_begin)
                return False
            case _:
                return False

    async def _from_client(
        self,
        state: _LinkState,
        client: asyncio.StreamReader,
        to_client: asyncio.StreamWriter,
        to_server: asyncio.StreamWriter,
    ) -> None:
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                header = await client.readexactly(8)
                length, code = struct.unpack('!II', header)
                to_server.write(header + await client.readexactly(length - 8))
                await to_server.drain()
                if code not in (SSL_REQUEST_CODE, GSSENC_REQUEST_CODE):
                    break
            while True:
                kind, body = await _read_message(client)
                if self._should_cut_client_message(state, kind, body):
                    _reset(to_client)
                    _reset(to_server)
                    return
                to_server.write(kind + struct.pack('!I', len(body) + 4) + body)
                await to_server.drain()

    async def _from_server(
        self,
        state: _LinkState,
        server: asyncio.StreamReader,
        to_client: asyncio.StreamWriter,
    ) -> None:
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            first = await server.readexactly(1)
            if first in (b'N', b'S'):
                to_client.write(first)
                await to_client.drain()
                first = await server.readexactly(1)
            kind, body = first, await _read_body(server)
            answer = bytearray()
            saw_begun_row = False
            while True:
                answer += kind + struct.pack('!I', len(body) + 4) + body
                chosen = bool(state.answers_due) and state.answers_due[0]
                if chosen and kind == b'D' and BEGUN_VALUE in body:
                    saw_begun_row = True
                if kind == b'Z':
                    if state.answers_due:
                        state.answers_due.popleft()
                    if chosen and saw_begun_row and body == b'I' and self._losses_left > 0:
                        self._losses_left -= 1
                        self.lost_answers_fired += 1
                        _reset(to_client)
                        return
                    saw_begun_row = False
                elif chosen:
                    kind, body = await _read_message(server)
                    continue
                to_client.write(bytes(answer))
                answer.clear()
                await to_client.drain()
                kind, body = await _read_message(server)
