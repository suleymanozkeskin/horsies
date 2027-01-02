"""A proxy of the PostgreSQL wire protocol that resets the connection at the answer to a chosen statement.

It reads the messages of both directions. A client can send statements without a wait for the answers, so the proxy
pairs each ReadyForQuery of the server with its Sync or its simple query. When the answer to a statement with one of the
markers gives rows, and the server says that the connection is idle again, the statement has written these rows and
committed. The proxy then sends a TCP reset to the client and no byte of this answer. So a row that asks for a reset gets
it at the statement that it names, and not by luck, and `lost_rows` says what the client was not told. `fired_markers`
says which marker each reset answered.

Two more faults act on every open connection at once: `cut_all` resets them now, and `hold` stops the bytes of both
directions for a time and then lets them go on.

The proxy runs on a thread of its own: a blocking call of a test does not hold back the traffic.
"""

from __future__ import annotations

import asyncio
import socket
import struct
import threading
from collections import deque
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta
from typing import Final

from faults.tier1.harness.toxiproxy import ToxiproxyClient

BEGIN_OF_ATTEMPTS_MARKER: Final = b'SET state = 3, begun_at = greatest('
"""A part of the text of each statement that begins claimed attempts (`core/store/src/broker/claims.rs`)."""

END_OF_ATTEMPTS_MARKER: Final = b'perennial.perennial_end_task_run'
"""A part of the text of each statement that ends attempts: `perennial_end_task_run` and `perennial_end_task_run_batch`
(`core/db/src/db/transaction.rs`, `core/store/src/broker/claims.rs`, `core/durable/src/durable/steps_between_attempts.rs`)."""

SEND_MARKER: Final = b'INSERT INTO perennial.perennial_task_runs ('
"""A part of the text of each statement of a send that writes task runs (`core/store/src/broker/send_in_one_statement.rs`,
`send_in_one_statement/one_item.rs`, `enqueue_task.rs`)."""

START_MARKER: Final = b'INSERT INTO perennial.perennial_workflow_runs ('
"""A part of the text of each statement of a start that writes workflow runs
(`core/store/src/workflow_engine/start_statement/`)."""

SIGNAL_MARKER: Final = b'signal_seq, arrived_at, signal_name_id, consumed_by_step_seq'
"""A part of the column list of the statement that writes an accepted signal
(`core/store/src/workflow_engine/signals/apply.rs`, `insert_signal_sql`)."""

WORKER_PROXY: Final = 'worker-pg'
SSL_REQUEST_CODE: Final = 80877103
START_BOUND_S: Final = 10.0
"""Engine tuning: the wait for the thread of the proxy to listen or to end. It decides no result of a row."""


class _LinkState:
    """What the two directions of one connection know of the statement that the client runs."""

    __slots__ = ('chosen_statements', 'chosen_since_sync', 'answers_due', 'rows_not_committed', 'marker_not_committed')

    def __init__(self) -> None:
        self.chosen_statements: dict[bytes, bytes] = {}
        """The name of each prepared statement whose text holds a marker, with that marker."""
        self.chosen_since_sync: bytes | None = None
        """The marker of the last chosen statement bound since the last Sync; None when no chosen statement was bound."""
        self.answers_due: deque[bytes | None] = deque()
        """For each Sync and simple query with no ReadyForQuery yet: the marker of the chosen statement of it, or None."""
        self.rows_not_committed = 0
        """The rows that chosen statements gave in the transaction that is open."""
        self.marker_not_committed: bytes | None = None
        """The marker of the last chosen statement that gave rows in the transaction that is open."""


class StatementReplyResetProxy:
    """Forwards PostgreSQL traffic, and resets the connection at the answer to a statement with the marker."""

    def __init__(
        self, upstream_host: str, upstream_port: int, *, markers: tuple[bytes, ...], listen_host: str = '127.0.0.1',
    ) -> None:
        assert markers and all(markers), 'a proxy needs at least one marker, and no marker is empty'
        self._upstream = (upstream_host, upstream_port)
        self._markers = markers
        self._listen_host = listen_host
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name='statement-reply-reset', daemon=True)
        self._server: asyncio.AbstractServer | None = None
        self._links: set[asyncio.Task[None]] = set()
        self._open_links: dict[asyncio.StreamWriter, asyncio.Task[None]] = {}
        """Each connection that forwards bytes: the writer towards its client, and the task of the connection."""
        self._flowing = asyncio.Event()
        self._flowing.set()
        self._hold_end: asyncio.TimerHandle | None = None
        self._resets_left = 0
        self.reset_count = 0
        self.lost_rows = 0
        """The rows of chosen statements in the committed answers that no client got."""
        self.fired_markers: list[bytes] = []
        """The marker of the statement of each reset at an answer, in the order of the resets."""
        self.cut_links = 0
        """The connections that `cut_all` reset."""
        self.held_links = 0
        """The connections that were open when a `hold` began, summed over the holds."""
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
        """Resets the next ``resets`` answers to a statement with a marker that begins after this call. It runs on the
        thread of the proxy, so no answer is judged while the count changes."""
        asyncio.run_coroutine_threadsafe(self._set_resets(resets), self._loop).result(START_BOUND_S)

    def disarm(self) -> None:
        """No more resets at answers. When it returns, `reset_count` holds every reset of the armed time."""
        asyncio.run_coroutine_threadsafe(self._set_resets(0), self._loop).result(START_BOUND_S)

    async def _set_resets(self, resets: int) -> None:
        self._resets_left = resets

    def cut_all(self) -> int:
        """Resets every open connection now, and gives their number. New connections pass as before."""
        return asyncio.run_coroutine_threadsafe(self._cut_all(), self._loop).result(START_BOUND_S)

    def hold(self, duration: timedelta) -> int:
        """Stops the bytes of both directions of every connection for ``duration``, a new connection included, then lets
        them go on. Gives the number of connections that were open at the start. It returns at once: the hold ends on the
        thread of the proxy."""
        return asyncio.run_coroutine_threadsafe(self._hold(duration), self._loop).result(START_BOUND_S)

    def release(self) -> None:
        """Ends a hold now; nothing happens when no hold is on."""
        self._loop.call_soon_threadsafe(self._flowing.set)

    async def _cut_all(self) -> int:
        """Resets each open connection towards its client and ends its task, which closes the connection towards the
        server too (also one that a hold stalls). A connection that closed already is not counted."""
        cut = 0
        for writer, link in tuple(self._open_links.items()):
            self._open_links.pop(writer, None)
            if _reset(writer) is None:
                cut += 1
            link.cancel()
        self.cut_links += cut
        return cut

    async def _hold(self, duration: timedelta) -> int:
        open_links = len(self._open_links)
        if self._hold_end is not None:
            self._hold_end.cancel()
        self._flowing.clear()
        self._hold_end = self._loop.call_later(duration.total_seconds(), self._flowing.set)
        self.held_links += open_links
        return open_links

    async def _open(self) -> None:
        self._server = await asyncio.start_server(self._serve, self._listen_host, 0)
        self.port = int(self._server.sockets[0].getsockname()[1])

    async def _end(self) -> None:
        self._flowing.set()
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
        self._open_links[to_client] = link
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
            self._open_links.pop(to_client, None)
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
            await self._flowing.wait()
            to_server.write(kind + struct.pack('!I', len(body) + 4) + body)
            await to_server.drain()

    def _marker_in(self, text: bytes) -> bytes | None:
        """The first marker of this proxy that ``text`` holds, or None."""
        return next((marker for marker in self._markers if marker in text), None)

    def _note_client_message(self, state: _LinkState, kind: bytes, body: bytes) -> None:
        match kind:
            case b'P':  # Parse: the name of the statement, then its text
                name, text, _rest = body.split(b'\x00', 2)
                marker = self._marker_in(text)
                if marker is None:
                    state.chosen_statements.pop(name, None)
                else:
                    state.chosen_statements[name] = marker
            case b'B' if self._resets_left > 0:  # Bind: the name of the portal, then of the statement
                _portal, name, _rest = body.split(b'\x00', 2)
                state.chosen_since_sync = state.chosen_statements.get(name, state.chosen_since_sync)
            case b'S':  # Sync
                state.answers_due.append(state.chosen_since_sync)
                state.chosen_since_sync = None
            case b'Q':  # a simple query
                state.answers_due.append(self._marker_in(body) if self._resets_left > 0 else None)
            case _:
                pass

    async def _from_server(self, state: _LinkState, server: asyncio.StreamReader, to_client: asyncio.StreamWriter) -> None:
        first = await server.readexactly(1)
        if first in (b'N', b'S'):  # the answer to an SSLRequest has no length
            to_client.write(first)
            await to_client.drain()
            first = await server.readexactly(1)
        kind, body = first, await _body(server)
        answer = bytearray()
        rows = 0
        while True:
            answer += kind + struct.pack('!I', len(body) + 4) + body
            chosen = state.answers_due[0] if state.answers_due else None
            if kind == b'D' and chosen is not None:
                rows += 1
                state.marker_not_committed = chosen
            if (kind == b'C' and body.startswith(b'ROLLBACK')) or (kind == b'Z' and body == b'E'):
                # A rollback, or a transaction that failed: the rows of its chosen statements never commit.
                rows = 0
                state.rows_not_committed = 0
                state.marker_not_committed = None
            if kind == b'Z':  # ReadyForQuery: the end of one answer. With the state `I` no transaction is open.
                if state.answers_due:
                    state.answers_due.popleft()
                state.rows_not_committed += rows
                rows = 0
                if body == b'I':
                    if state.rows_not_committed > 0 and self._resets_left > 0:
                        assert state.marker_not_committed is not None, 'rows of a chosen statement name its marker'
                        self._resets_left -= 1
                        self._open_links.pop(to_client, None)
                        _ = _reset(to_client)
                        self.lost_rows += state.rows_not_committed
                        self.fired_markers.append(state.marker_not_committed)
                        self.reset_count += 1  # last: a reader that sees the count sees the marker and the rows too
                        return
                    state.rows_not_committed = 0
                    state.marker_not_committed = None
            elif chosen is not None or state.rows_not_committed > 0:
                kind, body = await _message(server)
                continue
            await self._flowing.wait()
            to_client.write(bytes(answer))
            answer.clear()
            await to_client.drain()
            kind, body = await _message(server)


async def _body(reader: asyncio.StreamReader) -> bytes:
    (length,) = struct.unpack('!I', await reader.readexactly(4))
    return await reader.readexactly(length - 4)


async def _message(reader: asyncio.StreamReader) -> tuple[bytes, bytes]:
    return await reader.readexactly(1), await _body(reader)


def _reset(writer: asyncio.StreamWriter) -> str | None:
    """Closes with a TCP reset (a linger time of 0). Gives None when the reset went out, or the cause when the socket had
    closed already (then there is nothing to reset, and the writer is closed as it is)."""
    connected = writer.get_extra_info('socket')
    cause: str | None = None
    if connected is None or connected.fileno() < 0:
        cause = 'the socket closed before the reset'
    else:
        try:
            connected.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
        except OSError as error:
            cause = f'the socket closed before the reset: {error}'
    writer.close()
    return cause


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
    proxy = StatementReplyResetProxy(host, int(port), markers=(BEGIN_OF_ATTEMPTS_MARKER,), listen_host='0.0.0.0')
    proxy.start()
    try:
        address = _own_address_towards(host, int(port))
        toxiproxy.repoint_proxy(WORKER_PROXY, listen=listen, upstream=f'{address}:{proxy.port}')
        yield proxy
    finally:
        toxiproxy.repoint_proxy(WORKER_PROXY, listen=listen, upstream=upstream)
        proxy.close()
