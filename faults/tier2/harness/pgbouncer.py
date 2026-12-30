"""Deterministic PostgreSQL wire-protocol CancelRequest router and PgBouncer admin helpers (L28).

Inspects the 8-byte PostgreSQL startup/cancel packet header on every accepted TCP connection:
- If the client sends ``SSLRequest`` (``len=8, code=80877103``), replies ``b'N'`` (no TLS) and
  reads the subsequent 8-byte packet header on the same socket.
- Regular startup connections route 100% deterministically to ``query_host:query_port`` (peer 1).
- PostgreSQL ``CancelRequest`` connections (``len=16, code=80877102``) route 100% deterministically
  to ``cancel_host:cancel_port`` (peer 2), guaranteeing cross-peer cancel forwarding is exercised
  without relying on non-deterministic ``SO_REUSEPORT`` socket hashing.
"""

from __future__ import annotations

import asyncio
import struct
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Final

import psycopg

PG_CANCEL_REQUEST_LENGTH: Final = 16
PG_CANCEL_REQUEST_CODE: Final = 80_877_102  # (1234 << 16) | 5678
PG_SSL_REQUEST_LENGTH: Final = 8
PG_SSL_REQUEST_CODE: Final = 80_877_103  # (1234 << 16) | 5679
PG_HEADER_BYTES: Final = 8
RELAY_CHUNK_BYTES: Final = 65_536
UPSTREAM_CONNECT_TIMEOUT_S: Final = 10.0
HEADER_READ_TIMEOUT_S: Final = 10.0


def is_postgres_cancel_request_header(header: bytes) -> bool:
    """Return True iff the first 8 wire bytes are a PostgreSQL ``CancelRequest`` header. Pure."""
    if len(header) < PG_HEADER_BYTES:
        return False
    length, code = struct.unpack('!II', header[:PG_HEADER_BYTES])
    return length == PG_CANCEL_REQUEST_LENGTH and code == PG_CANCEL_REQUEST_CODE


def is_postgres_ssl_request_header(header: bytes) -> bool:
    """Return True iff the first 8 wire bytes are a PostgreSQL ``SSLRequest`` header. Pure."""
    if len(header) < PG_HEADER_BYTES:
        return False
    length, code = struct.unpack('!II', header[:PG_HEADER_BYTES])
    return length == PG_SSL_REQUEST_LENGTH and code == PG_SSL_REQUEST_CODE


@dataclass(frozen=True, slots=True)
class PgBouncerAdminSnapshot:
    """Public PgBouncer ``SHOW CONFIG`` / ``SHOW PEERS`` state for precondition proof."""

    pool_mode: str
    peer_id: int
    peer_ids: tuple[int, ...]


def parse_pgbouncer_config_and_peers(
    config_rows: Sequence[Sequence[Any]],
    peer_rows: Sequence[Sequence[Any]],
) -> PgBouncerAdminSnapshot:
    """Parse PgBouncer ``SHOW CONFIG`` and ``SHOW PEERS`` result rows. Pure.

    ``SHOW CONFIG`` returns ``(key, value, default, changeable)``.
    ``SHOW PEERS`` returns ``(peer_id, host, port, pool_size)``.
    """
    cfg: dict[str, str] = {}
    for row in config_rows:
        if len(row) >= 2 and row[0] is not None and row[1] is not None:
            cfg[str(row[0]).strip().lower()] = str(row[1]).strip()
    pool_mode = cfg.get('pool_mode', '').lower()
    raw_peer_id = cfg.get('peer_id', '0')
    try:
        peer_id = int(raw_peer_id)
    except ValueError:
        peer_id = -1

    peers: list[int] = []
    for row in peer_rows:
        if len(row) >= 1 and row[0] is not None:
            try:
                peers.append(int(row[0]))
            except ValueError:
                continue
    return PgBouncerAdminSnapshot(
        pool_mode=pool_mode,
        peer_id=peer_id,
        peer_ids=tuple(sorted(peers)),
    )


def fetch_pgbouncer_admin_snapshot(
    host: str,
    port: int = 6432,
    *,
    user: str = 'perennial',
    password: str = 'perennial',
    timeout_s: float = 5.0,
) -> PgBouncerAdminSnapshot:
    """Query PgBouncer's public admin console (``SHOW CONFIG`` + ``SHOW PEERS``)."""
    conninfo = (
        f'host={host} port={port} dbname=pgbouncer user={user} password={password} '
        f'sslmode=disable connect_timeout={max(1, int(timeout_s))}'
    )
    with psycopg.connect(
        conninfo,
        autocommit=True,
        cursor_factory=psycopg.ClientCursor,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute('SHOW CONFIG')
            config_rows = cur.fetchall()
            cur.execute('SHOW PEERS')
            peer_rows = cur.fetchall()
    return parse_pgbouncer_config_and_peers(config_rows, peer_rows)


def wait_pgbouncer_ready(
    host: str,
    port: int = 6432,
    *,
    timeout_s: float = 30.0,
    poll_s: float = 0.25,
) -> PgBouncerAdminSnapshot:
    """Poll PgBouncer admin console until reachable and return its snapshot."""
    deadline = time.monotonic() + timeout_s
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return fetch_pgbouncer_admin_snapshot(host, port, timeout_s=3.0)
        except (psycopg.Error, OSError) as exc:
            last_err = exc
            time.sleep(poll_s)
    raise TimeoutError(f'PgBouncer {host}:{port} did not become ready within {timeout_s}s: {last_err}')


async def _pipe_bytes(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while True:
            chunk = await reader.read(RELAY_CHUNK_BYTES)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()
    except (OSError, asyncio.CancelledError):
        pass
    finally:
        try:
            if writer.can_write_eof():
                writer.write_eof()
        except OSError:
            pass


@dataclass
class PgBouncerCancelRouter:
    """In-process loopback TCP router splitting query connections (peer 1) and CancelRequest (peer 2).

    A change of ``query_host`` and ``query_port`` moves the endpoint for new connections and closes no old one.
    """

    query_host: str
    query_port: int
    cancel_host: str
    cancel_port: int
    query_connections_opened: int = 0
    query_connections_open: int = 0
    cancel_packets_routed_to_peer2: int = 0
    _server: asyncio.Server | None = field(default=None, init=False, repr=False)
    _tasks: set[asyncio.Task[None]] = field(default_factory=set, init=False, repr=False)

    @property
    def port(self) -> int:
        if self._server is None or not self._server.sockets:
            raise RuntimeError('PgBouncerCancelRouter is not started')
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> int:
        self._server = await asyncio.start_server(
            self._handle_client,
            host='127.0.0.1',
            port=0,
        )
        return self.port

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        # The connections first: ``wait_closed`` waits for them, and one to a server that does not answer never ends.
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        if self._server is not None:
            await self._server.wait_closed()
            self._server = None

    async def _handle_client(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        upstream_writer: asyncio.StreamWriter | None = None
        is_query = False
        try:
            try:
                header = await asyncio.wait_for(
                    client_reader.readexactly(PG_HEADER_BYTES),
                    timeout=HEADER_READ_TIMEOUT_S,
                )
                if is_postgres_ssl_request_header(header):
                    client_writer.write(b'N')
                    await client_writer.drain()
                    header = await asyncio.wait_for(
                        client_reader.readexactly(PG_HEADER_BYTES),
                        timeout=HEADER_READ_TIMEOUT_S,
                    )
            except (asyncio.IncompleteReadError, TimeoutError, OSError):
                return

            if is_postgres_cancel_request_header(header):
                target_host, target_port = self.cancel_host, self.cancel_port
                self.cancel_packets_routed_to_peer2 += 1
            else:
                target_host, target_port = self.query_host, self.query_port
                self.query_connections_opened += 1
                self.query_connections_open += 1
                is_query = True

            upstream_reader, upstream_writer = await asyncio.wait_for(
                asyncio.open_connection(target_host, target_port),
                timeout=UPSTREAM_CONNECT_TIMEOUT_S,
            )
            upstream_writer.write(header)
            await upstream_writer.drain()

            c2u = asyncio.create_task(_pipe_bytes(client_reader, upstream_writer))
            u2c = asyncio.create_task(_pipe_bytes(upstream_reader, client_writer))
            await asyncio.gather(c2u, u2c, return_exceptions=True)
        except (OSError, TimeoutError, asyncio.CancelledError):
            pass
        finally:
            if is_query:
                self.query_connections_open -= 1
            if upstream_writer is not None:
                upstream_writer.close()
                try:
                    await upstream_writer.wait_closed()
                except OSError:
                    pass
            client_writer.close()
            try:
                await client_writer.wait_closed()
            except OSError:
                pass
            if task is not None:
                self._tasks.discard(task)
