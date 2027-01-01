"""A TCP proxy that forwards the PostgreSQL protocol without a change and records each transaction that passes.

One proxy serves one group of processes (a caller, a worker with its child processes). It reads the message types of the
protocol, so it needs no server setting and no extension:

- a round trip is one `ReadyForQuery` of the server: the answer to a `Sync` or to a simple query;
- a transaction is the work up to a `ReadyForQuery` with the status "idle"; a round trip that only prepares a statement
  is counted as `prepares` and is no transaction;
- a notice is one `NotificationResponse`.

The connection must not use TLS (`sslmode=disable`): an encrypted stream cannot be read.
"""

from __future__ import annotations

import asyncio
import re
import struct
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Final

import psutil

SSL_REQUEST: Final = 80877103
CANCEL_REQUEST: Final = 80877102
GSS_REQUEST: Final = 80877104
READ_BYTES: Final = 65_536
"""Engine tuning: the bytes of one read. Another value changes the number of reads and no count."""


def statement_name(sql: str) -> str:
    """The whole statement on one line, with the ids of partition leaves cut, so that all leaves of a table share one name.

    The text is never cut at a length: a count finds its transactions by words that can stand anywhere in a statement, and a
    statement grows at its start too (`WITH ... UPDATE`). The name changes no count: one message of the protocol is one
    statement, whatever its text is."""
    flat = re.sub(r'\s+', ' ', sql).strip()
    return re.sub(r'_c\d+_\d+', '_LEAF', flat)


@dataclass(frozen=True)
class SeenTransaction:
    """One transaction: when it ended, the process that ran it, its statements and its round trips."""

    ended_at: float
    process: str
    statements: tuple[str, ...]
    round_trips: int


@dataclass
class Recording:
    """Everything that one proxy saw."""

    transactions: list[SeenTransaction] = field(default_factory=lambda: [])
    notices: list[tuple[float, str, str]] = field(default_factory=lambda: [])
    prepares: list[tuple[float, str]] = field(default_factory=lambda: [])
    broken: list[tuple[float, str]] = field(default_factory=lambda: [])
    """The connections that ended in the middle of the work: the counts of their processes can miss a transaction."""
    uncounted_messages: int = 0
    """The messages that change no count: rows, descriptions, settings and the like."""
    texts: list[str] = field(default_factory=lambda: [])
    """The full text of each prepared statement, in the order of its first Parse on each connection."""


@dataclass
class _Unit:
    """The messages of the client up to one `Sync`, or one simple query."""

    executed: list[str] = field(default_factory=lambda: [])


class _Connection:
    """The protocol state of one connection."""

    def __init__(self, recording: Recording, process: str) -> None:
        self.recording = recording
        self.process = process
        self.prepared: dict[bytes, str] = {}
        self.portals: dict[bytes, str] = {}
        self.unit = _Unit()
        self.waiting: deque[_Unit] = deque()
        self.open_statements: list[str] = []
        self.open_round_trips = 0

    def from_client(self, kind: bytes, body: bytes) -> None:
        match kind:
            case b'Q':
                self.waiting.append(_Unit([statement_name(body.rstrip(b'\0').decode('utf-8', 'replace'))]))
            case b'P':
                name, rest = body.split(b'\0', 1)
                text = rest.split(b'\0', 1)[0].decode('utf-8', 'replace')
                self.recording.texts.append(text)
                self.prepared[name] = statement_name(text)
            case b'B':
                portal, rest = body.split(b'\0', 1)
                self.portals[portal] = self.prepared.get(rest.split(b'\0', 1)[0], 'a statement that was not seen')
            case b'E':
                self.unit.executed.append(self.portals.get(body.split(b'\0', 1)[0], 'a portal that was not seen'))
            case b'S':
                self.waiting.append(self.unit)
                self.unit = _Unit()
            case _:
                self.recording.uncounted_messages += 1

    def from_server(self, kind: bytes, body: bytes) -> None:
        now = time.monotonic()
        match kind:
            case b'A':
                channel = body[4:].split(b'\0', 1)[0].decode('utf-8', 'replace')
                self.recording.notices.append((now, self.process, channel))
            case b'Z':
                self._ready(now, idle=body == b'I')
            case _:
                self.recording.uncounted_messages += 1

    def _ready(self, now: float, *, idle: bool) -> None:
        if not self.waiting:
            return
        unit = self.waiting.popleft()
        if not unit.executed and not self.open_statements:
            self.recording.prepares.append((now, self.process))
            return
        self.open_statements.extend(unit.executed)
        self.open_round_trips += 1
        if idle:
            self.recording.transactions.append(
                SeenTransaction(now, self.process, tuple(self.open_statements), self.open_round_trips)
            )
            self.open_statements = []
            self.open_round_trips = 0


async def _typed_messages(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, see: _Connection, *, client: bool) -> None:
    """Forward each read at once, then record its complete messages."""
    held = bytearray()
    while data := await reader.read(READ_BYTES):
        writer.write(data)
        await writer.drain()
        held += data
        while len(held) >= 5:
            size = struct.unpack_from('!I', held, 1)[0] + 1
            if len(held) < size:
                break
            kind, body = bytes(held[:1]), bytes(held[5:size])
            del held[:size]
            if client:
                see.from_client(kind, body)
            else:
                see.from_server(kind, body)
    if writer.can_write_eof():
        writer.write_eof()


def _process_of(port: int, main_pid: int | None) -> str:
    """`parent` for the main process of the group, `child` for another one, `unknown` when no process has the port.

    A process that the main process starts holds a copy of each open socket until its program begins, so a port can have
    two owners for a moment: the connection is then the one of the main process.
    """
    if main_pid is None:
        return 'caller'
    owners = {
        connection.pid
        for connection in psutil.net_connections(kind='tcp')
        if connection.laddr and connection.laddr[1] == port and connection.pid is not None
    }
    if main_pid in owners:
        return 'parent'
    return 'child' if owners else 'unknown'


class CountingProxy:
    """One listening port in front of the server; `recording` grows while connections work."""

    def __init__(self, server_host: str, server_port: int) -> None:
        self.server = (server_host, server_port)
        self.recording = Recording()
        self.main_pid: int | None = None
        self.port = 0
        self._listener: asyncio.Server | None = None

    async def open(self) -> None:
        self._listener = await asyncio.start_server(self._serve, '127.0.0.1', 0)
        self.port = self._listener.sockets[0].getsockname()[1]

    def close(self) -> None:
        if self._listener is not None:
            self._listener.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await self._forward(reader, writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            self.recording.broken.append((time.monotonic(), 'before its first message'))
        finally:
            writer.close()

    async def _forward(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        port = writer.get_extra_info('peername')[1]
        process = await asyncio.to_thread(_process_of, port, self.main_pid)
        server_reader, server_writer = await asyncio.open_connection(*self.server)
        see = _Connection(self.recording, process)
        try:
            while True:
                head = await reader.readexactly(8)
                size, code = struct.unpack('!II', head)
                server_writer.write(head + await reader.readexactly(size - 8))
                await server_writer.drain()
                if code not in (SSL_REQUEST, GSS_REQUEST):
                    break
                writer.write(await server_reader.readexactly(1))
                await writer.drain()
            if code == CANCEL_REQUEST:
                return
            async with asyncio.TaskGroup() as both:
                both.create_task(_typed_messages(reader, server_writer, see, client=True))
                both.create_task(_typed_messages(server_reader, writer, see, client=False))
        except* ConnectionError:
            self.recording.broken.append((time.monotonic(), process))
        finally:
            server_writer.close()
