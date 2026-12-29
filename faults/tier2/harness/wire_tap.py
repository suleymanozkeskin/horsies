"""Streaming PostgreSQL wire-protocol observer, PgBouncer pool stats, and L49 metric helpers.

Forwards TCP traffic between the L49 workers and ``pgbouncer-l49`` while it decodes the
``perennial_complete_tasks_fused`` ``Parse``/``Bind`` frames in streaming chunks (constant memory
also for results of hundreds of MiB). The row reads the batch row and byte caps and the count of
oversized sends per worker from these events, with no log parsing.

When the tap reads the end of either side of a proxied connection (EOF, reset), it closes both
sides within ``RELAY_SHUTDOWN_TIMEOUT_S``, so a worker connection that closes leaves no open
PgBouncer client. A side that the tap does not read while PgBouncer holds a send (no server
connection, so PgBouncer reads no more of it) ends when PgBouncer reads again or drops the
client. ``PgWireTapServer.stop`` ends within ``TAP_STOP_TIMEOUT_S``.
"""

from __future__ import annotations

import argparse
import asyncio
import http.client
import json
import struct
import time
import urllib.request
from collections import deque
from collections.abc import Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Final, cast

import psycopg

from faults.tier1.app.config import FUSED_BATCH_MAX_BYTES, FUSED_BATCH_MAX_ROWS
from faults.tier1.harness.metrics import parse_prometheus_counter_sum

PG_HEADER_BYTES: Final = 8
PG_MESSAGE_HEADER_BYTES: Final = 5
PG_SSL_REQUEST_LENGTH: Final = 8
PG_SSL_REQUEST_CODE: Final = 80_877_103
PG_CANCEL_REQUEST_LENGTH: Final = 16
PG_CANCEL_REQUEST_CODE: Final = 80_877_102
# PostgreSQL refuses a startup packet above 10,000 bytes (MAX_STARTUP_PACKET_LENGTH).
PG_STARTUP_MAX_BYTES: Final = 10_000
STREAM_CHUNK_BYTES: Final = 65_536
PARSE_BODY_MAX_BYTES: Final = 16_384
CSTRING_MAX_BYTES: Final = 1_024
WORKER_ID_MAX_BYTES: Final = 512
UPSTREAM_CONNECT_TIMEOUT_S: Final = 10.0
RELAY_SHUTDOWN_TIMEOUT_S: Final = 5.0
TAP_STOP_TIMEOUT_S: Final = 10.0
CONTROL_READ_TIMEOUT_S: Final = 5.0
CONTROL_REQUEST_MAX_BYTES: Final = 4_096
MAX_PENDING_SYNCS: Final = 1_024
MAX_RECORDED_EVENTS: Final = 100_000
MAX_RECORDED_ERRORS: Final = 100
WIRE_TAP_READY_POLL_S: Final = 0.2
WIRE_TAP_REQUEST_TIMEOUT_S: Final = 5.0

FUSED_STATEMENT_SUBSTRING: Final = b'perennial_end_task_run_batch'

PGBOUNCER_ADMIN_DATABASE: Final = 'pgbouncer'
PGBOUNCER_POOLED_DATABASE: Final = 'perennial_faults'
PGBOUNCER_ADMIN_USER: Final = 'perennial'
PGBOUNCER_ADMIN_PASSWORD: Final = 'perennial'
PGBOUNCER_ADMIN_CONNECT_TIMEOUT_S: Final = 3


class StatementEnd(str, Enum):
    """How one observed fused statement ended on its connection."""

    READY_FOR_QUERY = 'ready_for_query'
    CONNECTION_CLOSED = 'connection_closed'


class BindNotDecodedCause(str, Enum):
    """Why the tap could not decode the parameters of one fused ``Bind``."""

    CONNECTION_ENDED = 'connection_ended'
    PARAMETER_SHAPE = 'parameter_shape'


@dataclass(frozen=True, slots=True)
class BindDecoded:
    """The decoded parameters of one fused ``Bind``: ``$1`` rows, ``$3`` envelope bytes, ``$4`` worker id."""

    rows: int
    envelope_bytes: int
    worker_id: str


@dataclass(frozen=True, slots=True)
class BindNotDecoded:
    """A fused ``Bind`` whose parameters the tap did not decode."""

    cause: BindNotDecodedCause


BindContent = BindDecoded | BindNotDecoded


@dataclass(frozen=True, slots=True)
class FusedWriteEvent:
    """One observed ``perennial_complete_tasks_fused`` statement, recorded from its ``Bind`` header on."""

    conn_id: int
    application_name: str
    bind_body_bytes: int
    content: BindContent
    end: StatementEnd
    start_mono: float
    end_mono: float


@dataclass(frozen=True, slots=True)
class WireTapEvents:
    """The events of one tap run since its last reset.

    ``events_dropped`` counts the events past ``MAX_RECORDED_EVENTS``. ``unexpected_errors``
    counts the relay halves that ended with an error other than the end of a connection (EOF,
    reset); ``unexpected_error_samples`` holds the first ``MAX_RECORDED_ERRORS`` of them.
    """

    events: tuple[FusedWriteEvent, ...]
    events_dropped: int
    unexpected_errors: int
    unexpected_error_samples: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class BindNotDecodedCounts:
    """The fused statements whose ``Bind`` the tap did not decode, one count per ``BindNotDecodedCause``."""

    connection_ended: int
    parameter_shape: int


@dataclass(frozen=True, slots=True)
class FusedBatchAudit:
    """Pure audit of the batch caps of the decoded ``perennial_complete_tasks_fused`` statements."""

    total_statements: int
    decoded_statements: int
    not_decoded: BindNotDecodedCounts
    total_rows: int
    max_rows: int
    max_multi_row_bytes: int
    max_single_row_bytes: int
    violating_batch_count: int


def count_not_decoded(events: Sequence[FusedWriteEvent]) -> BindNotDecodedCounts:
    """Count the fused statements whose ``Bind`` was not decoded, per cause. Pure."""
    connection_ended = 0
    parameter_shape = 0
    for ev in events:
        match ev.content:
            case BindDecoded():
                pass
            case BindNotDecoded(cause=cause):
                match cause:
                    case BindNotDecodedCause.CONNECTION_ENDED:
                        connection_ended += 1
                    case BindNotDecodedCause.PARAMETER_SHAPE:
                        parameter_shape += 1
    return BindNotDecodedCounts(connection_ended=connection_ended, parameter_shape=parameter_shape)


def audit_fused_batches(events: Sequence[FusedWriteEvent]) -> FusedBatchAudit:
    """Check every decoded fused statement against ``FUSED_BATCH_MAX_ROWS`` and ``FUSED_BATCH_MAX_BYTES``. Pure.

    A statement of one row may carry any size; a statement of more rows carries at most
    ``FUSED_BATCH_MAX_BYTES`` of envelopes. The statements that were not decoded are counted per
    cause.
    """
    decoded = [ev.content for ev in events if isinstance(ev.content, BindDecoded)]
    single_row = [c.envelope_bytes for c in decoded if c.rows == 1]
    multi_row = [c.envelope_bytes for c in decoded if c.rows > 1]
    violating = sum(
        1
        for c in decoded
        if c.rows < 1 or c.rows > FUSED_BATCH_MAX_ROWS or (c.rows > 1 and c.envelope_bytes > FUSED_BATCH_MAX_BYTES)
    )
    return FusedBatchAudit(
        total_statements=len(events),
        decoded_statements=len(decoded),
        not_decoded=count_not_decoded(events),
        total_rows=sum(c.rows for c in decoded),
        max_rows=max((c.rows for c in decoded), default=0),
        max_multi_row_bytes=max(multi_row, default=0),
        max_single_row_bytes=max(single_row, default=0),
        violating_batch_count=violating,
    )


def count_sends_above(
    events: Sequence[FusedWriteEvent],
    *,
    bind_body_bytes_floor: int,
) -> dict[str, int]:
    """Count per ``application_name`` the fused statements whose ``Bind`` body exceeds the floor. Pure.

    The count includes a ``Bind`` that never reached the server in full: the tap records each
    statement from its ``Bind`` header on.
    """
    counts: dict[str, int] = {}
    for ev in events:
        if ev.bind_body_bytes > bind_body_bytes_floor:
            counts[ev.application_name] = counts.get(ev.application_name, 0) + 1
    return counts


def compute_ols_slope(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Compute ordinary least-squares slope ``cov(x, y) / var(x)``. Pure."""
    if len(xs) != len(ys) or len(xs) < 2:
        return None
    n = float(len(xs))
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    var_x = sum((x - mean_x) ** 2 for x in xs)
    if var_x <= 0.0:
        return None
    cov_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys, strict=True))
    return cov_xy / var_x


@dataclass(frozen=True, slots=True)
class PgBouncerPoolStats:
    """``SHOW POOLS`` of one database: waiting clients (sum) and the longest wait (max) over its users."""

    cl_waiting: int
    maxwait_s: float


@dataclass(frozen=True, slots=True)
class PgBouncerPoolAbsent:
    """``SHOW POOLS`` answered, with no pool of the database yet (PgBouncer opens a pool at the first login)."""


PgBouncerPoolRead = PgBouncerPoolStats | PgBouncerPoolAbsent


def parse_pgbouncer_show_pools(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    *,
    database: str = PGBOUNCER_POOLED_DATABASE,
) -> PgBouncerPoolRead:
    """Parse PgBouncer ``SHOW POOLS`` rows of ``database``. Pure.

    Raises ``ValueError`` when the answer lacks the ``database``, ``cl_waiting`` or ``maxwait``
    column: the admin console answered with another shape.
    """
    col_idx = {name.strip().lower(): i for i, name in enumerate(columns)}
    db_i = col_idx.get('database')
    waiting_i = col_idx.get('cl_waiting')
    mw_i = col_idx.get('maxwait')
    mw_us_i = col_idx.get('maxwait_us')
    if db_i is None or waiting_i is None or mw_i is None:
        raise ValueError(f'SHOW POOLS columns {list(columns)} lack database, cl_waiting or maxwait')
    matched = [row for row in rows if str(row[db_i]).strip() == database]
    if not matched:
        return PgBouncerPoolAbsent()
    maxwait_s = max(
        float(int(row[mw_i])) + (float(int(row[mw_us_i])) / 1_000_000.0 if mw_us_i is not None else 0.0)
        for row in matched
    )
    return PgBouncerPoolStats(
        cl_waiting=sum(int(row[waiting_i]) for row in matched),
        maxwait_s=round(maxwait_s, 6),
    )


def fetch_pgbouncer_pool_stats(host: str, port: int) -> PgBouncerPoolRead:
    """Read ``SHOW POOLS`` from the PgBouncer admin console. Raises ``psycopg.Error`` or ``OSError``."""
    conninfo = (
        f'host={host} port={port} dbname={PGBOUNCER_ADMIN_DATABASE} user={PGBOUNCER_ADMIN_USER} '
        f'password={PGBOUNCER_ADMIN_PASSWORD} sslmode=disable '
        f'connect_timeout={PGBOUNCER_ADMIN_CONNECT_TIMEOUT_S}'
    )
    with psycopg.connect(conninfo, autocommit=True, cursor_factory=psycopg.ClientCursor) as conn:
        with conn.cursor() as cur:
            cur.execute('SHOW POOLS')
            cols = [d.name for d in (cur.description or ())]
            rows = cur.fetchall()
    return parse_pgbouncer_show_pools(cols, rows)


@dataclass(frozen=True, slots=True)
class L49WorkerMetricsSnapshot:
    """Parsed public Prometheus gauges/counters from one L49 worker ``/metrics`` scrape."""

    held_ends: int
    held_bytes: int
    unheld_ends_total: int
    span_ended_total: int
    queue_full_total: int
    parent_rss_bytes: int
    children_rss_bytes: int
    seats_in_use: int
    claim_passes_claimed: int


def parse_l49_worker_metrics(text: str) -> L49WorkerMetricsSnapshot:
    """Parse L49 gauges and counters from worker Prometheus ``/metrics`` text. Pure."""
    return L49WorkerMetricsSnapshot(
        held_ends=int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_held_ends'))),
        held_bytes=int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_held_bytes'))),
        unheld_ends_total=int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_held_ends_refused_total'))),
        span_ended_total=int(round(parse_prometheus_counter_sum(text, 'perennial_end_path_span_ended_total'))),
        queue_full_total=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_end_path_retries_total',
                    labels={'cause': 'queue_full'},
                ),
            ),
        ),
        parent_rss_bytes=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_worker_memory_rss_bytes',
                    labels={'process': 'parent'},
                ),
            ),
        ),
        children_rss_bytes=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_worker_memory_rss_bytes',
                    labels={'process': 'children'},
                ),
            ),
        ),
        seats_in_use=int(round(parse_prometheus_counter_sum(text, 'perennial_worker_seats_in_use'))),
        claim_passes_claimed=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'perennial_worker_claim_passes_total',
                    labels={'result': 'claimed'},
                ),
            ),
        ),
    )


def parse_pg_array_dim(param_bytes: bytes) -> int:
    """Decode PostgreSQL binary 1-D array element count from a ``Bind`` parameter value. Pure."""
    if len(param_bytes) < 12:
        return 0
    ndim = struct.unpack('!i', param_bytes[0:4])[0]
    if ndim == 0:
        return 0
    if len(param_bytes) < 20:
        return 0
    return int(struct.unpack('!i', param_bytes[12:16])[0])


def parse_startup_application_name(body: bytes) -> str:
    """Return ``application_name`` of a StartupMessage body (after length and protocol), or ``''``. Pure.

    The body is ``key\\0value\\0`` pairs ended by one ``\\0``. ``''`` stands for a startup packet
    without the parameter; the row's workers always set it.
    """
    parts = body.split(b'\x00')
    for key, value in zip(parts[0::2], parts[1::2], strict=False):
        if key == b'application_name':
            return value.decode('utf-8', errors='replace')
    return ''


# --------------------------------------------------------------------------- #
# Streaming PostgreSQL wire-protocol forwarder + control HTTP server
# --------------------------------------------------------------------------- #


class _StreamForwarder:
    """Reads exact byte counts / chunks from ``reader`` while forwarding verbatim to ``writer``."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self.remaining: int = 0

    async def read_and_forward_exact(self, n: int) -> bytes:
        data = await self._reader.readexactly(n)
        self._writer.write(data)
        await self._writer.drain()
        self.remaining = max(0, self.remaining - n)
        return data

    async def forward_cstring(self, max_bytes: int = CSTRING_MAX_BYTES) -> bytes:
        buf = bytearray()
        while len(buf) < max_bytes:
            b = await self._reader.readexactly(1)
            self._writer.write(b)
            self.remaining = max(0, self.remaining - 1)
            if b == b'\x00':
                await self._writer.drain()
                return bytes(buf)
            buf.extend(b)
        await self._writer.drain()
        return bytes(buf)

    async def skip_and_forward(self, n: int) -> None:
        left = n
        while left > 0:
            take = min(left, STREAM_CHUNK_BYTES)
            chunk = await self._reader.readexactly(take)
            self._writer.write(chunk)
            await self._writer.drain()
            left -= take
            self.remaining = max(0, self.remaining - take)


async def _parse_fused_bind_streaming(
    fwd: _StreamForwarder,
    body_len: int,
) -> BindContent:
    """Stream-parse a ``Bind`` body for ``perennial_complete_tasks_fused($1..$6)`` without buffering large payloads.

    Raises ``asyncio.IncompleteReadError`` or ``OSError`` when the connection ends mid-message.
    """
    fwd.remaining = body_len
    # portal\0, stmt\0
    await fwd.forward_cstring()
    await fwd.forward_cstring()
    # parameter format codes
    n_fmt = struct.unpack('!H', await fwd.read_and_forward_exact(2))[0]
    if n_fmt > 0:
        await fwd.skip_and_forward(n_fmt * 2)
    # parameter values count (expected 6)
    n_params = struct.unpack('!H', await fwd.read_and_forward_exact(2))[0]
    if n_params < 4:
        if fwd.remaining > 0:
            await fwd.skip_and_forward(fwd.remaining)
        return BindNotDecoded(cause=BindNotDecodedCause.PARAMETER_SHAPE)

    rows = 0
    envelope_bytes = 0
    worker_id = ''

    for idx in range(n_params):
        plen = struct.unpack('!i', await fwd.read_and_forward_exact(4))[0]
        if plen <= 0:
            continue
        if idx == 0:
            # $1: UuidArray (binary) -> header (20 bytes) holds dim at offset 12..16
            head_len = min(plen, 20)
            head = await fwd.read_and_forward_exact(head_len)
            rows = parse_pg_array_dim(head)
            if plen > head_len:
                await fwd.skip_and_forward(plen - head_len)
        elif idx in (12, 13):
            # $13 results: TextArray, $14 error_datas: TextArray
            if plen >= 20:
                head = await fwd.read_and_forward_exact(20)
                arr_rows = parse_pg_array_dim(head)
                consumed = 20
                for _ in range(arr_rows):
                    if consumed + 4 > plen:
                        break
                    elen = struct.unpack('!i', await fwd.read_and_forward_exact(4))[0]
                    consumed += 4
                    if elen > 0:
                        envelope_bytes += elen
                        take = min(elen, plen - consumed)
                        if take > 0:
                            await fwd.skip_and_forward(take)
                            consumed += take
                if plen > consumed:
                    await fwd.skip_and_forward(plen - consumed)
            else:
                await fwd.skip_and_forward(plen)
        elif idx == 4:
            # $5: worker_ids (Int4Array, binary: 20-byte header + N*(4-byte len + 4-byte int4))
            if plen >= 28:
                head = await fwd.read_and_forward_exact(28)
                wid_int = struct.unpack('!i', head[24:28])[0]
                worker_id = str(wid_int)
                if plen > 28:
                    await fwd.skip_and_forward(plen - 28)
            else:
                await fwd.skip_and_forward(plen)
        else:
            await fwd.skip_and_forward(plen)

    if fwd.remaining > 0:
        await fwd.skip_and_forward(fwd.remaining)
    return BindDecoded(rows=rows, envelope_bytes=envelope_bytes, worker_id=worker_id)


@dataclass(slots=True)
class _OpenStatement:
    """A fused statement whose ``Bind`` header was seen and whose ``ReadyForQuery`` was not."""

    bind_body_bytes: int
    start_mono: float
    content: BindContent = field(
        default_factory=lambda: BindNotDecoded(cause=BindNotDecodedCause.CONNECTION_ENDED),
    )


class _PendingSyncsFull(Exception):
    """The client sent more than ``MAX_PENDING_SYNCS`` unanswered ``Sync``/``Query`` messages."""


@dataclass(slots=True)
class _ConnectionStatements:
    """Fused statements of one connection, matched to the server's ``ReadyForQuery`` per ``Sync``.

    The server answers each ``Sync`` (and each simple ``Query``) with one ``ReadyForQuery``, in
    order, so a FIFO of the statements sent before each ``Sync`` pairs every fused statement with
    its own answer.
    """

    conn_id: int
    application_name: str
    sink: _EventSink
    group: list[_OpenStatement] = field(default_factory=list[_OpenStatement])
    syncs: deque[list[_OpenStatement]] = field(default_factory=deque[list[_OpenStatement]])

    def open_bind(self, bind_body_bytes: int) -> _OpenStatement:
        statement = _OpenStatement(bind_body_bytes=bind_body_bytes, start_mono=time.monotonic())
        self.group.append(statement)
        return statement

    def note_sync(self) -> None:
        """Close the statement group before the ``Sync`` is forwarded. Raises ``_PendingSyncsFull``."""
        if len(self.syncs) >= MAX_PENDING_SYNCS:
            raise _PendingSyncsFull(f'conn {self.conn_id}: {len(self.syncs)} unanswered syncs')
        self.syncs.append(self.group)
        self.group = []

    def note_ready_for_query(self) -> None:
        if not self.syncs:
            # The ReadyForQuery that ends the startup answers no client Sync.
            return
        self._finish(self.syncs.popleft(), StatementEnd.READY_FOR_QUERY)

    def close_all(self) -> None:
        while self.syncs:
            self._finish(self.syncs.popleft(), StatementEnd.CONNECTION_CLOSED)
        self._finish(self.group, StatementEnd.CONNECTION_CLOSED)
        self.group = []

    def _finish(self, statements: Sequence[_OpenStatement], end: StatementEnd) -> None:
        now = time.monotonic()
        for st in statements:
            self.sink.record(
                FusedWriteEvent(
                    conn_id=self.conn_id,
                    application_name=self.application_name,
                    bind_body_bytes=st.bind_body_bytes,
                    content=st.content,
                    end=end,
                    start_mono=st.start_mono,
                    end_mono=now,
                ),
            )


@dataclass(slots=True)
class _EventSink:
    """The recorded events and unexpected relay errors, each bounded; the rest are counted."""

    events: list[FusedWriteEvent] = field(default_factory=list[FusedWriteEvent])
    dropped: int = 0
    unexpected_errors: int = 0
    unexpected_error_samples: list[str] = field(default_factory=list[str])

    def record(self, event: FusedWriteEvent) -> None:
        if len(self.events) >= MAX_RECORDED_EVENTS:
            self.dropped += 1
            return
        self.events.append(event)

    def record_unexpected(self, conn_id: int, error: BaseException) -> None:
        self.unexpected_errors += 1
        if len(self.unexpected_error_samples) < MAX_RECORDED_ERRORS:
            self.unexpected_error_samples.append(f'conn {conn_id}: {type(error).__name__}: {error}')

    def reset(self) -> None:
        self.events.clear()
        self.dropped = 0
        self.unexpected_errors = 0
        self.unexpected_error_samples.clear()


@dataclass(frozen=True, slots=True)
class _StartupPlain:
    application_name: str


@dataclass(frozen=True, slots=True)
class _StartupTls:
    """The server accepted TLS: the tap relays the bytes without decoding."""


@dataclass(frozen=True, slots=True)
class _StartupCancel:
    """A CancelRequest: forwarded, and the connection ends."""


_Startup = _StartupPlain | _StartupTls | _StartupCancel


class _StartupTooLarge(Exception):
    """The startup packet length is outside ``[PG_HEADER_BYTES, PG_STARTUP_MAX_BYTES]``."""


async def _relay_startup(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    upstream_reader: asyncio.StreamReader,
    upstream_writer: asyncio.StreamWriter,
) -> _Startup:
    """Forward the startup packet (and an optional SSLRequest). Raises on I/O errors or ``_StartupTooLarge``."""
    hdr = await client_reader.readexactly(PG_HEADER_BYTES)
    length, code = struct.unpack('!II', hdr)
    if length == PG_SSL_REQUEST_LENGTH and code == PG_SSL_REQUEST_CODE:
        upstream_writer.write(hdr)
        await upstream_writer.drain()
        ssl_reply = await upstream_reader.readexactly(1)
        client_writer.write(ssl_reply)
        await client_writer.drain()
        if ssl_reply != b'N':
            return _StartupTls()
        hdr = await client_reader.readexactly(PG_HEADER_BYTES)
        length, code = struct.unpack('!II', hdr)
    if length < PG_HEADER_BYTES or length > PG_STARTUP_MAX_BYTES:
        raise _StartupTooLarge(f'startup packet length {length}')
    rest = await client_reader.readexactly(length - PG_HEADER_BYTES)
    upstream_writer.write(hdr + rest)
    await upstream_writer.drain()
    if length == PG_CANCEL_REQUEST_LENGTH and code == PG_CANCEL_REQUEST_CODE:
        return _StartupCancel()
    return _StartupPlain(application_name=parse_startup_application_name(rest))


async def _close_writers(writers: Sequence[asyncio.StreamWriter]) -> None:
    """Close every writer and wait for each, all within ``RELAY_SHUTDOWN_TIMEOUT_S``."""
    for w in writers:
        w.close()
    waits = [asyncio.ensure_future(w.wait_closed()) for w in writers]
    if not waits:
        return
    done, pending = await asyncio.wait(waits, timeout=RELAY_SHUTDOWN_TIMEOUT_S)
    for t in pending:
        t.cancel()
    for t in done:
        if not t.cancelled():
            _closed_error = t.exception()


_CONNECTION_END_ERRORS: Final[tuple[type[BaseException], ...]] = (
    asyncio.IncompleteReadError,
    ConnectionError,
)


async def _relay_both_halves(
    first: Coroutine[Any, Any, None],
    second: Coroutine[Any, Any, None],
    writers: Sequence[asyncio.StreamWriter],
) -> tuple[BaseException, ...]:
    """Run both halves of one connection; when either ends, close both sides and end the other.

    Closing both writers ends the reads of the other half (EOF or a reset); the half is also
    cancelled, and the wait for it is bounded by ``RELAY_SHUTDOWN_TIMEOUT_S``. Returns the errors
    of the halves other than the end of the connection (EOF, reset, cancel).
    """
    tasks = (asyncio.ensure_future(first), asyncio.ensure_future(second))
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for w in writers:
            w.close()
        for t in tasks:
            if not t.done():
                t.cancel()
        _done, _still_running = await asyncio.wait(tasks, timeout=RELAY_SHUTDOWN_TIMEOUT_S)
    errors = (t.exception() for t in tasks if t.done() and not t.cancelled())
    return tuple(e for e in errors if e is not None and not isinstance(e, _CONNECTION_END_ERRORS))


async def _pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
    """Copy bytes until EOF."""
    while True:
        chunk = await src.read(STREAM_CHUNK_BYTES)
        if not chunk:
            return
        dst.write(chunk)
        await dst.drain()


@dataclass(frozen=True, slots=True)
class TapStopped:
    """Every connection and both servers closed within ``TAP_STOP_TIMEOUT_S``."""


@dataclass(frozen=True, slots=True)
class TapStopTimedOut:
    """Some connections or servers were still open at ``TAP_STOP_TIMEOUT_S``."""

    open_connections: int
    timeout_s: float


TapStopOutcome = TapStopped | TapStopTimedOut


class PgWireTapServer:
    """Async TCP wire-protocol observer proxy + HTTP control API for L49."""

    def __init__(
        self,
        *,
        listen_host: str,
        listen_port: int,
        upstream_host: str,
        upstream_port: int,
        control_host: str,
        control_port: int,
    ) -> None:
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.control_host = control_host
        self.control_port = control_port
        self.sink = _EventSink()
        self.control_errors = 0
        self._next_conn_id = 0
        self._proxy_server: asyncio.Server | None = None
        self._control_server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[Any]] = set()

    @property
    def events(self) -> list[FusedWriteEvent]:
        return self.sink.events

    @property
    def bound_listen_port(self) -> int:
        assert self._proxy_server is not None and self._proxy_server.sockets
        return int(self._proxy_server.sockets[0].getsockname()[1])

    @property
    def bound_control_port(self) -> int:
        assert self._control_server is not None and self._control_server.sockets
        return int(self._control_server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        self._proxy_server = await asyncio.start_server(
            self._handle_proxy_client,
            self.listen_host,
            self.listen_port,
        )
        self._control_server = await asyncio.start_server(
            self._handle_control_client,
            self.control_host,
            self.control_port,
        )

    async def stop(self) -> TapStopOutcome:
        """Stop accepting, end every open connection, and wait for both servers, within ``TAP_STOP_TIMEOUT_S``."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + TAP_STOP_TIMEOUT_S
        servers = [srv for srv in (self._proxy_server, self._control_server) if srv is not None]
        self._proxy_server = None
        self._control_server = None
        for srv in servers:
            srv.close()
        open_tasks = set(self._tasks)
        for t in open_tasks:
            t.cancel()
        if open_tasks:
            _done, _pending = await asyncio.wait(open_tasks, timeout=max(0.0, deadline - loop.time()))
        waits = [asyncio.ensure_future(srv.wait_closed()) for srv in servers]
        if waits:
            _done_waits, pending_waits = await asyncio.wait(waits, timeout=max(0.0, deadline - loop.time()))
            for t in pending_waits:
                t.cancel()
        still_open = sum(1 for t in open_tasks if not t.done())
        if still_open > 0 or any(not w.done() or w.cancelled() for w in waits):
            return TapStopTimedOut(open_connections=still_open, timeout_s=TAP_STOP_TIMEOUT_S)
        return TapStopped()

    def _events_payload(self) -> dict[str, Any]:
        return {
            'now_mono': time.monotonic(),
            'events_dropped': self.sink.dropped,
            'unexpected_errors': self.sink.unexpected_errors,
            'unexpected_error_samples': list(self.sink.unexpected_error_samples),
            'control_errors': self.control_errors,
            'events': [event_to_wire(ev) for ev in self.sink.events],
        }

    async def _handle_control_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.read(CONTROL_REQUEST_MAX_BYTES), timeout=CONTROL_READ_TIMEOUT_S)
            first_line = raw.splitlines()[0].decode('ascii', errors='replace') if raw else ''
            parts = first_line.split(' ')
            method = parts[0] if len(parts) >= 1 else 'GET'
            path = parts[1] if len(parts) >= 2 else '/'

            if method == 'POST' and path == '/reset':
                self.sink.reset()
                payload: dict[str, Any] = {'ok': True, 'now_mono': time.monotonic()}
            elif path == '/events':
                payload = self._events_payload()
            else:
                payload = {'ok': True, 'now_mono': time.monotonic()}

            body = json.dumps(payload).encode('utf-8')
            resp = (
                b'HTTP/1.1 200 OK\r\n'
                b'Content-Type: application/json\r\n'
                + f'Content-Length: {len(body)}\r\nConnection: close\r\n\r\n'.encode('ascii')
                + body
            )
            writer.write(resp)
            await writer.drain()
        except (OSError, TimeoutError):
            self.control_errors += 1
        finally:
            await _close_writers((writer,))

    async def _handle_proxy_client(
        self,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        self._next_conn_id += 1
        conn_id = self._next_conn_id
        writers: list[asyncio.StreamWriter] = [client_writer]
        statements: _ConnectionStatements | None = None
        half_errors: tuple[BaseException, ...] = ()
        try:
            upstream_reader, upstream_writer = await asyncio.wait_for(
                asyncio.open_connection(self.upstream_host, self.upstream_port),
                timeout=UPSTREAM_CONNECT_TIMEOUT_S,
            )
            writers.append(upstream_writer)
            startup = await _relay_startup(client_reader, client_writer, upstream_reader, upstream_writer)
            match startup:
                case _StartupCancel():
                    pass
                case _StartupTls():
                    half_errors = await _relay_both_halves(
                        _pipe(client_reader, upstream_writer),
                        _pipe(upstream_reader, client_writer),
                        writers,
                    )
                case _StartupPlain(application_name=application_name):
                    statements = _ConnectionStatements(
                        conn_id=conn_id,
                        application_name=application_name,
                        sink=self.sink,
                    )
                    half_errors = await _relay_both_halves(
                        _relay_client_messages(client_reader, upstream_writer, statements),
                        _relay_server_messages(upstream_reader, client_writer, statements),
                        writers,
                    )
        except (OSError, TimeoutError, asyncio.IncompleteReadError, _StartupTooLarge) as exc:
            # Upstream connect or startup ended the connection; a refused or closed peer is an end,
            # a startup packet out of bounds is not.
            if not isinstance(exc, _CONNECTION_END_ERRORS):
                self.sink.record_unexpected(conn_id, exc)
        finally:
            for err in half_errors:
                self.sink.record_unexpected(conn_id, err)
            if statements is not None:
                statements.close_all()
            await _close_writers(writers)
            if task is not None:
                self._tasks.discard(task)


async def _relay_client_messages(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    statements: _ConnectionStatements,
) -> None:
    """Forward client messages; open a statement at each fused ``Bind`` header; close a group at each ``Sync``."""
    fwd = _StreamForwarder(reader, writer)
    fused_parse_seen = False
    while True:
        header = await reader.readexactly(PG_MESSAGE_HEADER_BYTES)
        msg_type = header[0:1]
        msg_len = struct.unpack('!I', header[1:5])[0]
        body_len = max(0, msg_len - 4)
        if msg_type in (b'S', b'Q'):
            statements.note_sync()
            fused_parse_seen = False
        writer.write(header)

        if msg_type == b'P' and body_len <= PARSE_BODY_MAX_BYTES:
            body = await reader.readexactly(body_len)
            writer.write(body)
            await writer.drain()
            fused_parse_seen = FUSED_STATEMENT_SUBSTRING in body
        elif msg_type == b'B' and fused_parse_seen:
            statement = statements.open_bind(body_len)
            await writer.drain()
            statement.content = await _parse_fused_bind_streaming(fwd, body_len)
            fused_parse_seen = False
        else:
            await writer.drain()
            if body_len > 0:
                await fwd.skip_and_forward(body_len)


async def _relay_server_messages(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    statements: _ConnectionStatements,
) -> None:
    """Forward server messages; each ``ReadyForQuery`` ends the statements of the oldest open ``Sync``."""
    fwd = _StreamForwarder(reader, writer)
    while True:
        header = await reader.readexactly(PG_MESSAGE_HEADER_BYTES)
        msg_type = header[0:1]
        msg_len = struct.unpack('!I', header[1:5])[0]
        body_len = max(0, msg_len - 4)
        writer.write(header)
        await writer.drain()
        if body_len > 0:
            await fwd.skip_and_forward(body_len)
        if msg_type == b'Z':
            statements.note_ready_for_query()


def event_to_wire(ev: FusedWriteEvent) -> dict[str, Any]:
    match ev.content:
        case BindDecoded(rows=rows, envelope_bytes=envelope_bytes, worker_id=worker_id):
            content: dict[str, Any] = {
                'kind': 'decoded',
                'rows': rows,
                'envelope_bytes': envelope_bytes,
                'worker_id': worker_id,
            }
        case BindNotDecoded(cause=cause):
            content = {'kind': 'not_decoded', 'cause': cause.value}
    return {
        'conn_id': ev.conn_id,
        'application_name': ev.application_name,
        'bind_body_bytes': ev.bind_body_bytes,
        'content': content,
        'end': ev.end.value,
        'start_mono': ev.start_mono,
        'end_mono': ev.end_mono,
    }


class WireTapReadError(RuntimeError):
    """The tap's control API answered with a payload outside its schema."""


def _content_from_wire(raw: Mapping[str, Any]) -> BindContent:
    match raw.get('kind'):
        case 'decoded':
            return BindDecoded(
                rows=int(raw['rows']),
                envelope_bytes=int(raw['envelope_bytes']),
                worker_id=str(raw['worker_id']),
            )
        case 'not_decoded':
            return BindNotDecoded(cause=BindNotDecodedCause(str(raw['cause'])))
        case other:
            raise WireTapReadError(f'unknown bind content kind {other!r}')


def parse_wire_tap_events(payload: Mapping[str, Any]) -> WireTapEvents:
    """Parse the ``/events`` payload into typed events. Pure. Raises ``WireTapReadError``."""
    try:
        events = tuple(
            FusedWriteEvent(
                conn_id=int(e['conn_id']),
                application_name=str(e['application_name']),
                bind_body_bytes=int(e['bind_body_bytes']),
                content=_content_from_wire(e['content']),
                end=StatementEnd(str(e['end'])),
                start_mono=float(e['start_mono']),
                end_mono=float(e['end_mono']),
            )
            for e in payload['events']
        )
        return WireTapEvents(
            events=events,
            events_dropped=int(payload['events_dropped']),
            unexpected_errors=int(payload['unexpected_errors']),
            unexpected_error_samples=tuple(str(x) for x in payload['unexpected_error_samples']),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise WireTapReadError(f'l49-wire-tap /events payload: {type(exc).__name__}: {exc}') from exc


# --------------------------------------------------------------------------- #
# Client helpers used by test_l49_failover_under_load.py
# --------------------------------------------------------------------------- #

_WIRE_TAP_CLIENT_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    json.JSONDecodeError,
)


class WireTapClient:
    """HTTP client talking to ``l49-wire-tap`` control API on ``fault_net``."""

    def __init__(self, base_url: str, *, timeout_s: float = WIRE_TAP_REQUEST_TIMEOUT_S) -> None:
        self.base_url = base_url.rstrip('/')
        self.timeout_s = timeout_s

    def _req(self, method: str, path: str) -> Mapping[str, Any]:
        """One request. Raises ``OSError`` (``urllib.error.URLError``), ``HTTPException`` or ``JSONDecodeError``."""
        req = urllib.request.Request(f'{self.base_url}{path}', method=method)
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
            data = json.loads(resp.read().decode('utf-8'))
        if not isinstance(data, dict):
            raise WireTapReadError(f'l49-wire-tap {path} answered {type(data).__name__}, not an object')
        return cast(dict[str, Any], data)

    def wait_ready(self, *, timeout_s: float) -> None:
        """Poll ``/health`` until it answers. Raises ``TimeoutError`` with the last error at ``timeout_s``."""
        deadline = time.monotonic() + timeout_s
        last_err: BaseException | None = None
        while time.monotonic() < deadline:
            try:
                data = self._req('GET', '/health')
                if data.get('ok') is True:
                    return
            except _WIRE_TAP_CLIENT_ERRORS as exc:
                last_err = exc
            time.sleep(WIRE_TAP_READY_POLL_S)
        raise TimeoutError(f'l49-wire-tap not ready within {timeout_s}s: {last_err!r}')

    def reset(self) -> None:
        _answer = self._req('POST', '/reset')

    def fetch_events(self) -> WireTapEvents:
        return parse_wire_tap_events(self._req('GET', '/events'))


async def _run_cli(args: argparse.Namespace) -> None:
    l_host, l_port_s = args.listen.rsplit(':', 1)
    u_host, u_port_s = args.upstream.rsplit(':', 1)
    c_host, c_port_s = args.control.rsplit(':', 1)
    server = PgWireTapServer(
        listen_host=l_host,
        listen_port=int(l_port_s),
        upstream_host=u_host,
        upstream_port=int(u_port_s),
        control_host=c_host,
        control_port=int(c_port_s),
    )
    await server.start()
    try:
        await asyncio.Future()
    finally:
        match await server.stop():
            case TapStopped():
                pass
            case TapStopTimedOut(open_connections=open_connections, timeout_s=timeout_s):
                raise RuntimeError(
                    f'l49-wire-tap stop left {open_connections} connections open after {timeout_s}s',
                )


def main() -> None:
    parser = argparse.ArgumentParser(description='L49 PostgreSQL wire-protocol observer proxy')
    parser.add_argument('--listen', default='0.0.0.0:16432')
    parser.add_argument('--upstream', default='pgbouncer-l49:6432')
    parser.add_argument('--control', default='0.0.0.0:16433')
    asyncio.run(_run_cli(parser.parse_args()))


if __name__ == '__main__':
    main()
