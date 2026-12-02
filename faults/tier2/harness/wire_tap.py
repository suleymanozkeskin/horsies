"""Streaming PostgreSQL wire-protocol observer, PgBouncer pool stats, and L49 metric helpers.

Forwards TCP traffic transparently between L49 workers and ``pgbouncer-l49`` while decoding
``horsies_complete_tasks_fused`` ``Parse``/``Bind`` frames in streaming chunks (constant RAM even
for 300 MiB payloads) so the test verifies batch row/byte caps and ``RECONNECT_RAMP`` concurrent
flusher bounds strictly from wire traffic without log parsing.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import struct
import time
import urllib.request
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from typing import Any, Final

import psycopg

from faults.tier1.harness.metrics import parse_prometheus_counter_sum

PG_HEADER_BYTES: Final = 8
PG_SSL_REQUEST_LENGTH: Final = 8
PG_SSL_REQUEST_CODE: Final = 80_877_103
PG_CANCEL_REQUEST_LENGTH: Final = 16
PG_CANCEL_REQUEST_CODE: Final = 80_877_102
STREAM_CHUNK_BYTES: Final = 65_536
UPSTREAM_CONNECT_TIMEOUT_S: Final = 10.0

FUSED_STATEMENT_SUBSTRING: Final = b'horsies_complete_tasks_fused'
FUSED_BATCH_MAX_ROWS: Final = 64
FUSED_BATCH_MAX_BYTES: Final = 8 * 1024 * 1024  # 8 MiB
RECONNECT_RAMP_S: Final = 5.0
STEADY_FLUSHER_LIMIT: Final = 2


@dataclass(frozen=True, slots=True)
class FusedWriteEvent:
    """One observed ``horsies_complete_tasks_fused`` wire statement."""

    conn_id: int
    worker_id: str
    rows: int
    envelope_bytes: int
    start_mono: float
    end_mono: float


@dataclass(frozen=True, slots=True)
class FusedBatchAudit:
    """Pure audit of observed ``horsies_complete_tasks_fused`` batch caps and ramp concurrency."""

    total_statements: int
    total_rows: int
    max_rows: int
    max_multi_row_bytes: int
    max_single_row_bytes: int
    violating_batch_count: int
    max_ramp_concurrent_per_worker: dict[str, int]
    ramp_violating_workers: tuple[str, ...]


def _max_interval_concurrency(intervals: Sequence[tuple[float, float]]) -> int:
    """Exact sweep-line maximum overlap of half-open intervals ``[start, end)``. Pure."""
    if not intervals:
        return 0
    points: list[tuple[float, int]] = []
    for start, end in intervals:
        effective_end = max(start, end)
        points.append((start, 1))
        points.append((effective_end, -1))
    # Sort ends (-1) before starts (+1) at identical timestamps so back-to-back sequential calls do not overlap.
    points.sort(key=lambda p: (p[0], p[1]))
    cur = 0
    peak = 0
    for _, delta in points:
        cur += delta
        if cur > peak:
            peak = cur
    return peak


def audit_fused_write_events(
    events: Sequence[FusedWriteEvent],
    *,
    regain_mono: float | None,
    ramp_duration_s: float = RECONNECT_RAMP_S,
    max_rows_cap: int = FUSED_BATCH_MAX_ROWS,
    max_bytes_cap: int = FUSED_BATCH_MAX_BYTES,
    max_ramp_flushers: int = STEADY_FLUSHER_LIMIT,
) -> FusedBatchAudit:
    """Verify fused batch row/byte caps and per-worker ``RECONNECT_RAMP`` concurrency. Pure."""
    total_rows = 0
    max_rows = 0
    max_multi_row_bytes = 0
    max_single_row_bytes = 0
    violating = 0

    for ev in events:
        total_rows += ev.rows
        if ev.rows > max_rows:
            max_rows = ev.rows
        if ev.rows == 1:
            if ev.envelope_bytes > max_single_row_bytes:
                max_single_row_bytes = ev.envelope_bytes
        else:
            if ev.envelope_bytes > max_multi_row_bytes:
                max_multi_row_bytes = ev.envelope_bytes
        if ev.rows < 1 or ev.rows > max_rows_cap or (ev.rows > 1 and ev.envelope_bytes > max_bytes_cap):
            violating += 1

    max_concurrent: dict[str, int] = {}
    ramp_violators: list[str] = []
    if regain_mono is not None:
        inflight_at_regain_conns = {
            ev.conn_id
            for ev in events
            if ev.start_mono < regain_mono <= ev.end_mono
        }
        ramp_end = regain_mono + ramp_duration_s
        by_worker: dict[str, list[tuple[float, float]]] = defaultdict(list)
        for ev in events:
            if ev.conn_id in inflight_at_regain_conns:
                continue
            if regain_mono <= ev.start_mono < ramp_end:
                by_worker[ev.worker_id].append((ev.start_mono, ev.end_mono))
        for wid, intervals in sorted(by_worker.items()):
            peak = _max_interval_concurrency(intervals)
            max_concurrent[wid] = peak
            if peak > max_ramp_flushers:
                ramp_violators.append(wid)

    return FusedBatchAudit(
        total_statements=len(events),
        total_rows=total_rows,
        max_rows=max_rows,
        max_multi_row_bytes=max_multi_row_bytes,
        max_single_row_bytes=max_single_row_bytes,
        violating_batch_count=violating,
        max_ramp_concurrent_per_worker=max_concurrent,
        ramp_violating_workers=tuple(ramp_violators),
    )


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


def parse_pgbouncer_show_pools_maxwait(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
    *,
    database: str = 'horsies_faults',
) -> float | None:
    """Parse PgBouncer ``SHOW POOLS`` rows and return ``maxwait + maxwait_us / 1e6`` in seconds. Pure."""
    col_idx = {name.strip().lower(): i for i, name in enumerate(columns)}
    db_i = col_idx.get('database')
    mw_i = col_idx.get('maxwait')
    mw_us_i = col_idx.get('maxwait_us')
    if db_i is None or mw_i is None:
        return None
    best: float | None = None
    for row in rows:
        if len(row) <= max(db_i, mw_i):
            continue
        if str(row[db_i]).strip() != database:
            continue
        sec = float(int(row[mw_i]))
        usec = (
            float(int(row[mw_us_i])) / 1_000_000.0
            if mw_us_i is not None and len(row) > mw_us_i and row[mw_us_i] is not None
            else 0.0
        )
        total = round(sec + usec, 6)
        if best is None or total > best:
            best = total
    return best


def fetch_pgbouncer_maxwait_s(
    host: str,
    port: int = 6432,
    *,
    database: str = 'horsies_faults',
    user: str = 'horsies',
    password: str = 'horsies',
    timeout_s: float = 3.0,
) -> float | None:
    """Query PgBouncer's public ``SHOW POOLS`` admin console and return ``maxwait`` in seconds."""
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
            cur.execute('SHOW POOLS')
            desc = cur.description or ()
            cols = [d.name for d in desc]
            rows = cur.fetchall()
    return parse_pgbouncer_show_pools_maxwait(cols, rows, database=database)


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
        held_ends=int(round(parse_prometheus_counter_sum(text, 'horsies_finalize_held_ends'))),
        held_bytes=int(round(parse_prometheus_counter_sum(text, 'horsies_finalize_held_bytes'))),
        unheld_ends_total=int(round(parse_prometheus_counter_sum(text, 'horsies_finalize_unheld_ends_total'))),
        span_ended_total=int(round(parse_prometheus_counter_sum(text, 'horsies_finalize_span_ended_total'))),
        queue_full_total=int(round(parse_prometheus_counter_sum(text, 'horsies_finalize_queue_full_total'))),
        parent_rss_bytes=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'horsies_worker_memory_rss_bytes',
                    labels={'process': 'parent'},
                ),
            ),
        ),
        children_rss_bytes=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'horsies_worker_memory_rss_bytes',
                    labels={'process': 'children'},
                ),
            ),
        ),
        seats_in_use=int(round(parse_prometheus_counter_sum(text, 'horsies_worker_seats_in_use'))),
        claim_passes_claimed=int(
            round(
                parse_prometheus_counter_sum(
                    text,
                    'horsies_worker_claim_passes_total',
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

    async def forward_cstring(self, max_bytes: int = 1024) -> bytes:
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
) -> tuple[str, int, int] | None:
    """Stream-parse ``Bind`` body for ``horsies_complete_tasks_fused($1..$6)`` without buffering large payloads."""
    fwd.remaining = body_len
    try:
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
            return None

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
            elif idx == 2:
                # $3: TextArray (binary) -> 20-byte header + N * (4-byte elem_len + elem_bytes)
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
            elif idx == 3:
                # $4: worker_id (Text)
                take = min(plen, 512)
                wbytes = await fwd.read_and_forward_exact(take)
                worker_id = wbytes.decode('utf-8', errors='replace')
                if plen > take:
                    await fwd.skip_and_forward(plen - take)
            else:
                await fwd.skip_and_forward(plen)

        if fwd.remaining > 0:
            await fwd.skip_and_forward(fwd.remaining)
        return worker_id, rows, envelope_bytes
    except (asyncio.IncompleteReadError, OSError):
        raise


class PgWireTapServer:
    """Async TCP wire-protocol observer proxy + HTTP control API for L49."""

    def __init__(
        self,
        *,
        listen_host: str,
        listen_port: int,
        upstream_host: str,
        upstream_port: int,
        control_host: str = '0.0.0.0',
        control_port: int = 16433,
    ) -> None:
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.control_host = control_host
        self.control_port = control_port
        self.events: list[FusedWriteEvent] = []
        self.regain_mono: float | None = None
        self._next_conn_id = 0
        self._proxy_server: asyncio.Server | None = None
        self._control_server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()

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

    async def stop(self) -> None:
        for srv in (self._proxy_server, self._control_server):
            if srv is not None:
                srv.close()
                await srv.wait_closed()
        self._proxy_server = None
        self._control_server = None
        for t in list(self._tasks):
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

    async def _handle_control_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw = await asyncio.wait_for(reader.read(4096), timeout=5.0)
            first_line = raw.splitlines()[0].decode('ascii', errors='replace') if raw else ''
            parts = first_line.split(' ')
            method = parts[0] if len(parts) >= 1 else 'GET'
            path = parts[1] if len(parts) >= 2 else '/'

            if method == 'POST' and path == '/reset':
                self.events.clear()
                self.regain_mono = None
                payload: dict[str, Any] = {'ok': True, 'now_mono': time.monotonic()}
            elif method == 'POST' and path == '/mark_regain':
                self.regain_mono = time.monotonic()
                payload = {'ok': True, 'regain_mono': self.regain_mono}
            elif path == '/events':
                payload = {
                    'now_mono': time.monotonic(),
                    'regain_mono': self.regain_mono,
                    'events': [asdict(ev) for ev in self.events],
                }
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
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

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
        upstream_writer: asyncio.StreamWriter | None = None
        active_fused: list[tuple[str, int, int, float]] = []

        try:
            upstream_reader, upstream_writer = await asyncio.wait_for(
                asyncio.open_connection(self.upstream_host, self.upstream_port),
                timeout=UPSTREAM_CONNECT_TIMEOUT_S,
            )

            # Startup handshake (handle optional SSLRequest or CancelRequest cleanly).
            hdr = await client_reader.readexactly(PG_HEADER_BYTES)
            length, code = struct.unpack('!II', hdr)
            if length == PG_SSL_REQUEST_LENGTH and code == PG_SSL_REQUEST_CODE:
                upstream_writer.write(hdr)
                await upstream_writer.drain()
                ssl_reply = await upstream_reader.readexactly(1)
                client_writer.write(ssl_reply)
                await client_writer.drain()
                if ssl_reply != b'N':
                    # TLS stream: pass through raw without decoding.
                    await self._raw_relay(client_reader, client_writer, upstream_reader, upstream_writer)
                    return
                hdr = await client_reader.readexactly(PG_HEADER_BYTES)
                length, code = struct.unpack('!II', hdr)

            upstream_writer.write(hdr)
            if length > PG_HEADER_BYTES:
                rest = await client_reader.readexactly(length - PG_HEADER_BYTES)
                upstream_writer.write(rest)
            await upstream_writer.drain()

            if length == PG_CANCEL_REQUEST_LENGTH and code == PG_CANCEL_REQUEST_CODE:
                return

            c2u = asyncio.create_task(
                self._relay_client_messages(conn_id, client_reader, upstream_writer, active_fused),
            )
            u2c = asyncio.create_task(
                self._relay_server_messages(conn_id, upstream_reader, client_writer, active_fused),
            )
            await asyncio.gather(c2u, u2c, return_exceptions=True)
        except (OSError, TimeoutError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            now = time.monotonic()
            while active_fused:
                wid, rows, ebytes, start_m = active_fused.pop(0)
                self.events.append(
                    FusedWriteEvent(
                        conn_id=conn_id,
                        worker_id=wid,
                        rows=rows,
                        envelope_bytes=ebytes,
                        start_mono=start_m,
                        end_mono=now,
                    ),
                )
            for w in (upstream_writer, client_writer):
                if w is not None:
                    w.close()
                    try:
                        await w.wait_closed()
                    except OSError:
                        pass
            if task is not None:
                self._tasks.discard(task)

    async def _raw_relay(
        self,
        cr: asyncio.StreamReader,
        cw: asyncio.StreamWriter,
        ur: asyncio.StreamReader,
        uw: asyncio.StreamWriter,
    ) -> None:
        async def _pipe(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            while True:
                chunk = await src.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                dst.write(chunk)
                await dst.drain()

        await asyncio.gather(_pipe(cr, uw), _pipe(ur, cw), return_exceptions=True)

    async def _relay_client_messages(
        self,
        conn_id: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        active_fused: list[tuple[str, int, int, float]],
    ) -> None:
        fwd = _StreamForwarder(reader, writer)
        pending_fused = False
        try:
            while True:
                header = await reader.readexactly(5)
                msg_type = header[0:1]
                msg_len = struct.unpack('!I', header[1:5])[0]
                body_len = max(0, msg_len - 4)
                writer.write(header)

                if msg_type == b'P' and body_len <= 16_384:
                    body = await reader.readexactly(body_len)
                    writer.write(body)
                    await writer.drain()
                    pending_fused = FUSED_STATEMENT_SUBSTRING in body
                elif msg_type == b'B' and pending_fused:
                    await writer.drain()
                    start_m = time.monotonic()
                    parsed = await _parse_fused_bind_streaming(fwd, body_len)
                    if parsed is not None:
                        wid, rows, ebytes = parsed
                        active_fused.append((wid, rows, ebytes, start_m))
                    pending_fused = False
                else:
                    await writer.drain()
                    if body_len > 0:
                        await fwd.skip_and_forward(body_len)
                    if msg_type == b'S':
                        pending_fused = False
        except (asyncio.IncompleteReadError, OSError, asyncio.CancelledError):
            pass

    async def _relay_server_messages(
        self,
        conn_id: int,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        active_fused: list[tuple[str, int, int, float]],
    ) -> None:
        fwd = _StreamForwarder(reader, writer)
        try:
            while True:
                header = await reader.readexactly(5)
                msg_type = header[0:1]
                msg_len = struct.unpack('!I', header[1:5])[0]
                body_len = max(0, msg_len - 4)
                writer.write(header)
                await writer.drain()
                if body_len > 0:
                    await fwd.skip_and_forward(body_len)
                if msg_type == b'Z' and active_fused:
                    end_m = time.monotonic()
                    wid, rows, ebytes, start_m = active_fused.pop(0)
                    self.events.append(
                        FusedWriteEvent(
                            conn_id=conn_id,
                            worker_id=wid,
                            rows=rows,
                            envelope_bytes=ebytes,
                            start_mono=start_m,
                            end_mono=end_m,
                        ),
                    )
        except (asyncio.IncompleteReadError, OSError, asyncio.CancelledError):
            pass


# --------------------------------------------------------------------------- #
# Client helpers used by test_l49_failover_under_load.py
# --------------------------------------------------------------------------- #


class WireTapClient:
    """HTTP client talking to ``l49-wire-tap`` control API on ``fault_net``."""

    def __init__(self, base_url: str, *, timeout_s: float = 5.0) -> None:
        self.base_url = base_url.rstrip('/')
        self.timeout_s = timeout_s

    def _req(self, method: str, path: str) -> dict[str, Any]:
        req = urllib.request.Request(f'{self.base_url}{path}', method=method)
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
            return json.loads(resp.read().decode('utf-8'))

    def wait_ready(self, *, timeout_s: float = 20.0) -> None:
        deadline = time.monotonic() + timeout_s
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            try:
                data = self._req('GET', '/health')
                if data.get('ok'):
                    return
            except Exception as exc:
                last_err = exc
            time.sleep(0.2)
        raise TimeoutError(f'l49-wire-tap not ready within {timeout_s}s: {last_err}')

    def reset(self) -> None:
        self._req('POST', '/reset')

    def mark_regain(self) -> float:
        return float(self._req('POST', '/mark_regain')['regain_mono'])

    def fetch_events(self) -> tuple[float | None, tuple[FusedWriteEvent, ...]]:
        data = self._req('GET', '/events')
        regain_mono = float(data['regain_mono']) if data.get('regain_mono') is not None else None
        events = tuple(
            FusedWriteEvent(
                conn_id=int(e['conn_id']),
                worker_id=str(e['worker_id']),
                rows=int(e['rows']),
                envelope_bytes=int(e['envelope_bytes']),
                start_mono=float(e['start_mono']),
                end_mono=float(e['end_mono']),
            )
            for e in data.get('events', [])
        )
        return regain_mono, events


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
        await server.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description='L49 PostgreSQL wire-protocol observer proxy')
    parser.add_argument('--listen', default='0.0.0.0:16432')
    parser.add_argument('--upstream', default='pgbouncer-l49:6432')
    parser.add_argument('--control', default='0.0.0.0:16433')
    asyncio.run(_run_cli(parser.parse_args()))


if __name__ == '__main__':
    main()
