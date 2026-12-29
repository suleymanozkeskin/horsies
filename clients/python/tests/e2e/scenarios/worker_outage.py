"""A database outage of one worker, while every other client keeps its connections.

`DatabaseOutage` (`helpers_i.py`) is the outage of the whole database: no worker is left to recover another one. Here the
worker under test reaches the database through a TCP forwarder of the scenario, and the scenario cuts the forwarder.

The forwarder can also watch for one call of a SQL function that the worker sends alone, and begin the outage with the
answer to it: the call is committed, and the worker cannot know it.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
from collections.abc import Awaitable, Callable
from datetime import timedelta
from enum import Enum
from typing import Final
from urllib.parse import urlsplit, urlunsplit

from tests.e2e.scenarios.harness import wait_until

FORWARDER_HOST: Final = '127.0.0.1'
POSTGRES_PORT: Final = 5432
"""The port of a PostgreSQL URL that names none (the libpq default)."""
CALL_BOUND: Final = timedelta(seconds=10)
"""How long one call on the thread of the forwarder may take. Each call only opens or closes local sockets."""
READ_BYTES: Final = 65_536
"""The most bytes that one read forwards. It changes no result: a longer message takes more reads."""
CALL_COMPLETE: Final = b'C\x00\x00\x00\x0dSELECT 1\x00'
"""The message of PostgreSQL that a call which gives one row is complete (type, length, text). It is not committed yet."""
READY_WITH_NO_TRANSACTION: Final = b'Z\x00\x00\x00\x05I'
"""The next message of PostgreSQL after a statement that was sent alone: its transaction is committed, and none is open.
After a statement inside a transaction the last byte is `T`."""


class CommitAnswer(Enum):
    """What the worker gets of the answer to a watched commit."""

    FORWARDED = 'FORWARDED'
    LOST = 'LOST'
    """The outage begins with the answer, before the worker gets it."""


class WatchedCommit:
    """The next call of the SQL function `function` that the worker sends alone, so that the call commits by itself."""

    def __init__(self, function: str, answer: CommitAnswer) -> None:
        self.function = function
        self.answer = answer
        self._answered = threading.Event()

    @property
    def is_answered(self) -> bool:
        """True once the database answered: the transaction is committed, and each later read sees what it wrote."""
        return self._answered.is_set()

    def note_answer(self) -> None:
        self._answered.set()

    async def wait(self, *, bound: timedelta) -> None:
        """Wait until the database answered."""

        async def answered() -> bool | None:
            return True if self.is_answered else None

        await wait_until(answered, bound=bound, what=f'the committed call of {self.function} by the worker')


class _TextsInOrder:
    """Finds texts one after the other in a stream that arrives in pieces."""

    def __init__(self, *texts: bytes) -> None:
        self._missing = list(texts)
        self._unread = b''

    def all_found_with(self, piece: bytes) -> bool:
        """Read the next piece of the stream; true once every text was found."""
        if not self._missing:
            return True
        self._unread += piece
        while self._missing:
            before, found, after = self._unread.partition(self._missing[0])
            if not found:
                # The next piece may complete a text that begins at the end of this one.
                self._unread = before[-len(self._missing[0]):]
                return False
            self._missing.pop(0)
            self._unread = after
        return True


class _WatchingConnection:
    """One connection of the worker that watches for `commit`: the call of the function, then the two messages that end it."""

    def __init__(self, commit: WatchedCommit) -> None:
        self.commit = commit
        self._requests = _TextsInOrder(f'perennial.{commit.function}('.encode())
        self._answers = _TextsInOrder(CALL_COMPLETE, READY_WITH_NO_TRANSACTION)
        self._is_called = False

    def note_request(self, piece: bytes) -> None:
        self._is_called = self._requests.all_found_with(piece)

    def is_answered_with(self, piece: bytes) -> bool:
        """True for the piece of the database that says that the call is committed."""
        return self._is_called and self._answers.all_found_with(piece)


class WorkerOutage:
    """Forwards each connection to `url` to the database, until `begin`; from then to `end` it ends every connection and
    each new one at once. Only the worker that the scenario starts with `url` uses it.

    The forwarder keeps its port during the outage. It runs on an event loop in a thread of its own, so a blocking call
    of the scenario does not stop it. The scenario calls `close` at the end.
    """

    def __init__(self, database_url: str) -> None:
        self._database = urlsplit(database_url)
        assert self._database.hostname is not None, f'the database URL {database_url} names no host'
        self._is_cut = False
        self._watched: WatchedCommit | None = None
        self._open: set[asyncio.StreamWriter] = set()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, name='worker-outage', daemon=True)
        self._thread.start()
        self._server = self._run(lambda: asyncio.start_server(self._forward, FORWARDER_HOST, 0))

    @property
    def url(self) -> str:
        """The database URL for the worker under test."""
        user, at, _ = self._database.netloc.rpartition('@')
        port = self._server.sockets[0].getsockname()[1]
        return urlunsplit(self._database._replace(netloc=f'{user}{at}{FORWARDER_HOST}:{port}'))

    def begin(self) -> None:
        """End every connection of the worker and refuse new ones."""

        async def cut() -> None:
            self._cut()

        self._run(cut)

    def end(self) -> None:
        """Forward new connections again."""

        async def restore() -> None:
            self._is_cut = False

        self._run(restore)

    def watch_commit(self, function: str, answer: CommitAnswer) -> WatchedCommit:
        """Watch for the next committed call of the SQL function `function` by the worker; it replaces an open watch.

        Only a connection that starts after this call watches: a connection sends the text of a statement once, at its first
        use, so an older one may never send it again.
        """
        commit = WatchedCommit(function, answer)

        async def watch() -> None:
            self._watched = commit

        self._run(watch)
        return commit

    def close(self) -> None:
        """End every connection and stop the forwarder."""
        self.begin()

        async def stop_forwarding() -> None:
            self._server.close()
            forwarding = asyncio.all_tasks() - {asyncio.current_task()}
            if forwarding:
                await asyncio.wait(forwarding)

        self._run(stop_forwarding)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=CALL_BOUND.total_seconds())
        self._loop.close()

    def _run[T](self, call: Callable[[], Awaitable[T]]) -> T:
        """Make `call` on the event loop of the forwarder and give its result."""

        async def run() -> T:
            return await call()

        return asyncio.run_coroutine_threadsafe(run(), self._loop).result(timeout=CALL_BOUND.total_seconds())

    def _cut(self) -> None:
        """Begin the outage, on the event loop of the forwarder."""
        self._is_cut = True
        for writer in self._open:
            writer.transport.abort()

    async def _forward(self, from_worker: asyncio.StreamReader, to_worker: asyncio.StreamWriter) -> None:
        """Serve one connection of the worker until one side ends it or the outage begins."""
        self._open.add(to_worker)
        try:
            if self._is_cut:
                return
            from_database, to_database = await asyncio.open_connection(
                self._database.hostname, self._database.port or POSTGRES_PORT
            )
            self._open.add(to_database)
            try:
                if not self._is_cut:
                    watching = self._watching_connection()
                    await asyncio.gather(
                        self._forward_requests(from_worker, to_database, watching),
                        self._forward_answers(from_database, to_worker, watching),
                    )
            finally:
                self._open.discard(to_database)
                to_database.transport.abort()
        finally:
            self._open.discard(to_worker)
            to_worker.transport.abort()

    def _watching_connection(self) -> _WatchingConnection | None:
        """What a connection that starts now watches for; `None`: no watch is open."""
        if self._watched is None or self._watched.is_answered:
            return None
        return _WatchingConnection(self._watched)

    async def _forward_requests(
        self, from_worker: asyncio.StreamReader, to_database: asyncio.StreamWriter, watching: _WatchingConnection | None
    ) -> None:
        """Forward every byte of the worker, then close the connection to the database. A connection that a side or the
        outage ended is the end of the stream."""
        with contextlib.suppress(ConnectionError):
            while piece := await from_worker.read(READ_BYTES):
                if watching is not None:
                    watching.note_request(piece)
                to_database.write(piece)
                await to_database.drain()
        to_database.close()

    async def _forward_answers(
        self, from_database: asyncio.StreamReader, to_worker: asyncio.StreamWriter, watching: _WatchingConnection | None
    ) -> None:
        """Forward every byte of the database up to an answer that the scenario loses, then close the connection to the
        worker. A connection that a side or the outage ended is the end of the stream."""
        with contextlib.suppress(ConnectionError):
            while piece := await from_database.read(READ_BYTES):
                if watching is not None and watching.is_answered_with(piece):
                    match watching.commit.answer:
                        case CommitAnswer.LOST:
                            self._cut()
                            watching.commit.note_answer()
                            break
                        case CommitAnswer.FORWARDED:
                            watching.commit.note_answer()
                to_worker.write(piece)
                await to_worker.drain()
        to_worker.close()
