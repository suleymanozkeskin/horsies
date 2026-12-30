"""Black-box client probe for Row L44-socket (silent dead-socket detection).

Runs inside the ``client-direct`` container (direct TCP to ``postgres:5432``)
with default ``Perennial`` ``PostgresConfig`` socket settings imported from
``perennial.core.defaults`` and ``perennial.core.models.broker``
(``DEFAULT_KEEPALIVE_IDLE_SECONDS``, ``DEFAULT_KEEPALIVE_INTERVAL_SECONDS``,
``DEFAULT_KEEPALIVE_PROBES``, and ``DEFAULT_TCP_USER_TIMEOUT_MS``):

1. Opens two single-connection ``Perennial`` clients:
   - ``app_idle`` (``application_name=fault_l44_client_idle``) warmed via a
     public ``list_schedules`` call, then held completely idle. Note that
     ``t_idle_last_pkt`` is recorded immediately upon return of the warm call
     (milliseconds after the final wire packet). ``DEFAULT_POOL_RECYCLE_S``
     (1800 s) is far above ``DEFAULT_DETECT_TIMEOUT_S`` (60 s), so pool
     recycling cannot close ``idle_local_port`` during observation.
   - ``app_write`` (``application_name=fault_l44_client_write``,
     ``pool_pre_ping=False``, ``pool_timeout_seconds=PROBE_WRITE_POOL_TIMEOUT_S``)
     warmed via a public ``list_schedules`` call. ``list_schedules`` runs a
     single ``broker.query_main`` statement with no client retry loop
     (``outage_tolerance`` governs worker held ends and liveness, not
     monitoring queries). Because ``query_main`` uses
     ``WorkDeadline::caller_work(pool_timeout_seconds)`` as its statement
     deadline, ``PROBE_WRITE_POOL_TIMEOUT_S`` is set strictly ABOVE the ~30 s
     ``DEFAULT_TCP_USER_TIMEOUT_MS`` window (45 s > 36 s upper bound) so
     neither the statement deadline nor a pool-checkout timeout can preempt or
     masquerade as the ~30 s ``TCP_USER_TIMEOUT`` socket failure (any timeout
     firing at 45 s exceeds the 36 s upper bound -> ``RED``, and any early
     failure below 25 s -> ``INCONCLUSIVE``). In addition we verify
     ``CoreConnectionError`` and confirm ``write_local_port`` left
     ``ESTABLISHED`` in ``/proc/net/tcp``.
2. Captures each client's ESTABLISHED local TCP port to port 5432 from
   ``/proc/net/tcp`` and writes ``ready.json`` to ``/fault-shared/<run_id>/``.
3. Waits for the ``cut_go`` gate written after ``docker network disconnect``.
4. Concurrently measures active-write failure and idle-socket drop and writes
   ``result.json`` atomically to ``/fault-shared/<run_id>/``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
from datetime import timedelta
from pathlib import Path
from typing import Final

import perennial
from perennial._catalog.defaults import DATABASE_RECYCLE_AFTER, DATABASE_TCP_USER_TIMEOUT

PROC_NET_TCP_PATH: Final = Path('/proc/net/tcp')
PG_REMOTE_PORT: Final = 5432
TCP_STATE_ESTABLISHED: Final = '01'
GATE_POLL_S: Final = 0.05
SOCKET_POLL_S: Final = 0.2
DEFAULT_GATE_TIMEOUT_S: Final = 60.0
DEFAULT_DETECT_TIMEOUT_S: Final = 65.0
PROBE_OUTAGE_TOLERANCE_S: Final = 8
# WorkDeadline::caller_work(pool_timeout_seconds) bounds monitoring query_main
# statements, so set acquire_timeout strictly ABOVE DATABASE_TCP_USER_TIMEOUT
# so the statement deadline never preempts TCP_USER_TIMEOUT.
PROBE_WRITE_POOL_TIMEOUT_S: Final = 45
IDLE_APP_NAME: Final = 'fault_l44_client_idle'
WRITE_APP_NAME: Final = 'fault_l44_client_write'

DEFAULT_TCP_USER_TIMEOUT_S: Final = DATABASE_TCP_USER_TIMEOUT.total_seconds()
DEFAULT_TCP_USER_TIMEOUT_MS: Final = int(DEFAULT_TCP_USER_TIMEOUT_S * 1_000)
DEFAULT_POOL_RECYCLE_S: Final = DATABASE_RECYCLE_AFTER.total_seconds()
# Client socket defaults fixed by core/model/src/core/config/socket.rs DEFAULT_SOCKET_SETTINGS.
DEFAULT_KEEPALIVE_IDLE_SECONDS: Final = 30
DEFAULT_KEEPALIVE_INTERVAL_SECONDS: Final = 10
DEFAULT_KEEPALIVE_PROBES: Final = 3
# Keepalive on (30 s idle, 10 s interval, 3 probes) with tcp_user_timeout 30 s drops
# an idle silent socket at ~min(30 + 10*3, max(30, 30) + 10) = 40 s.
EXPECTED_IDLE_DETECT_S: Final = float(
    min(
        DEFAULT_KEEPALIVE_IDLE_SECONDS
        + DEFAULT_KEEPALIVE_INTERVAL_SECONDS * DEFAULT_KEEPALIVE_PROBES,
        max(DEFAULT_KEEPALIVE_IDLE_SECONDS, int(DEFAULT_TCP_USER_TIMEOUT_S))
        + DEFAULT_KEEPALIVE_INTERVAL_SECONDS,
    ),
)

# Guard invariants: the caller_work statement deadline exceeds TCP_USER_TIMEOUT,
# the probe wait budget exceeds the socket timeout, and pool recycling cannot
# close the idle connection during observation.
assert PROBE_WRITE_POOL_TIMEOUT_S > DEFAULT_TCP_USER_TIMEOUT_S
assert DEFAULT_DETECT_TIMEOUT_S > PROBE_WRITE_POOL_TIMEOUT_S
assert DEFAULT_DETECT_TIMEOUT_S > EXPECTED_IDLE_DETECT_S
assert DEFAULT_POOL_RECYCLE_S > DEFAULT_DETECT_TIMEOUT_S


def parse_proc_net_tcp_established_ports(
    content: str,
    *,
    remote_port: int = PG_REMOTE_PORT,
) -> set[int]:
    """Return local TCP port numbers of ESTABLISHED sockets targeting ``remote_port``. Pure."""
    target_hex = f':{remote_port:04X}'
    ports: set[int] = set()
    lines = content.splitlines()
    for line in lines[1:]:
        parts = line.split()
        if len(parts) < 4:
            continue
        local_addr, rem_addr, state = parts[1], parts[2], parts[3]
        if state != TCP_STATE_ESTABLISHED:
            continue
        if not rem_addr.upper().endswith(target_hex):
            continue
        _, _, local_port_hex = local_addr.rpartition(':')
        if local_port_hex:
            ports.add(int(local_port_hex, 16))
    return ports


def read_established_pg_ports(*, remote_port: int = PG_REMOTE_PORT) -> set[int]:
    """Read local TCP ports of ESTABLISHED connections to ``remote_port`` from ``/proc/net/tcp``."""
    return parse_proc_net_tcp_established_ports(
        PROC_NET_TCP_PATH.read_text(encoding='utf-8'),
        remote_port=remote_port,
    )


def _write_json_atomic(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f'.{path.name}.{os.getpid()}.tmp'
    tmp.write_text(json.dumps(payload, indent=2), encoding='utf-8')
    os.replace(tmp, path)


def _with_app_name(base_url: str, app_name: str) -> str:
    base_no_qs, sep, qs = base_url.partition('?')
    pairs = [
        part
        for part in (qs.split('&') if sep and qs else [])
        if part and not part.startswith('application_name=')
    ]
    pairs.append(f'application_name={app_name}')
    return f'{base_no_qs}?{"&".join(pairs)}'


def _build_app(url: str, *, acquire_timeout_s: int | None = None) -> perennial.Perennial:
    database = perennial.Database(
        url=url,
        pool_size=1,
        acquire_timeout=timedelta(
            seconds=acquire_timeout_s if acquire_timeout_s is not None else int(DEFAULT_TCP_USER_TIMEOUT_S + 2),
        ),
        recycle_after=DATABASE_RECYCLE_AFTER,
        tcp_user_timeout=DATABASE_TCP_USER_TIMEOUT,
    )
    created = perennial.Perennial.create(perennial.Definitions(), database=database)
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'{url} app create refused: {created.error}')
    return created.value


async def _probe_read(app: perennial.Perennial) -> object:
    """Run one public read that uses one statement with no client retry loop."""
    return await asyncio.to_thread(app.ops.database_time)


async def _run_probe(
    *,
    run_dir: Path,
    db_url: str,
    gate_timeout_s: float,
    detect_timeout_s: float,
) -> None:
    idle_url = _with_app_name(db_url, IDLE_APP_NAME)
    write_url = _with_app_name(db_url, WRITE_APP_NAME)

    ports_before = read_established_pg_ports()

    app_idle = _build_app(idle_url)
    idle_warm = await _probe_read(app_idle)
    if not isinstance(idle_warm, perennial.Found):
        raise RuntimeError(f'app_idle warm database_time failed: {idle_warm!r}')
    t_idle_last_pkt = time.monotonic()
    ports_after_idle = read_established_pg_ports()
    idle_ports = ports_after_idle - ports_before
    if len(idle_ports) != 1:
        raise RuntimeError(
            f'Expected 1 new ESTABLISHED port for app_idle, found {sorted(idle_ports)} '
            f'(before={sorted(ports_before)}, after={sorted(ports_after_idle)})',
        )
    idle_local_port = next(iter(idle_ports))

    app_write = _build_app(write_url, acquire_timeout_s=PROBE_WRITE_POOL_TIMEOUT_S)
    write_warm = await _probe_read(app_write)
    if not isinstance(write_warm, perennial.Found):
        raise RuntimeError(f'app_write warm database_time failed: {write_warm!r}')
    ports_after_write = read_established_pg_ports()
    write_ports = ports_after_write - ports_after_idle
    if len(write_ports) != 1:
        raise RuntimeError(
            f'Expected 1 new ESTABLISHED port for app_write, found {sorted(write_ports)} '
            f'(after_idle={sorted(ports_after_idle)}, after_write={sorted(ports_after_write)})',
        )
    write_local_port = next(iter(write_ports))

    _write_json_atomic(
        run_dir / 'ready.json',
        {
            'pid': os.getpid(),
            'idle_local_port': idle_local_port,
            'write_local_port': write_local_port,
            'established_sockets_before_cut': len(idle_ports | write_ports),
            'idle_app_name': IDLE_APP_NAME,
            'write_app_name': WRITE_APP_NAME,
            'pool_timeout_seconds': PROBE_WRITE_POOL_TIMEOUT_S,
            'pool_recycle_seconds': DEFAULT_POOL_RECYCLE_S,
            'tcp_user_timeout_ms': int(DEFAULT_TCP_USER_TIMEOUT_S * 1_000),
            'ts_wall': time.time(),
        },
    )

    gate_path = run_dir / 'cut_go'
    gate_deadline = time.monotonic() + gate_timeout_s
    while not gate_path.exists():
        if time.monotonic() >= gate_deadline:
            raise TimeoutError(f'Gate {gate_path} did not appear within {gate_timeout_s}s')
        await asyncio.sleep(GATE_POLL_S)

    t_cut = time.monotonic()

    async def _measure_active_write() -> dict[str, object]:
        t_write_start = time.monotonic()
        try:
            res = await asyncio.wait_for(
                _probe_read(app_write),
                timeout=detect_timeout_s,
            )
        except TimeoutError:
            return {
                'active_write_succeeded_after_cut': False,
                'active_write_failed': False,
                'active_write_retryable': None,
                'active_write_cause_class': None,
                'active_write_is_connection_error': False,
                'write_socket_gone_on_error': write_local_port not in read_established_pg_ports(),
                'write_detect_s': None,
                'write_timed_out': True,
                'error': f'database_time timed out after {detect_timeout_s}s',
            }
        elapsed = round(time.monotonic() - t_write_start, 2)
        socket_gone = write_local_port not in read_established_pg_ports()
        match res:
            case perennial.Found():
                return {
                    'active_write_succeeded_after_cut': True,
                    'active_write_failed': False,
                    'active_write_retryable': None,
                    'active_write_cause_class': None,
                    'active_write_is_connection_error': False,
                    'write_socket_gone_on_error': socket_gone,
                    'write_detect_s': elapsed,
                    'write_timed_out': False,
                    'error': None,
                }
            case perennial.NotRead(reason=reason):
                cause_class = type(reason).__name__
                transient = isinstance(reason, perennial.TransientError)
                retryable = transient and reason.retry is perennial.RetryCondition.LATER
                is_connection = transient and reason.code.value in (
                    'DATABASE_UNREACHABLE',
                    'DATABASE_CONNECTION_LOST',
                    'DATABASE_SERVER_UNAVAILABLE',
                )
                return {
                    'active_write_succeeded_after_cut': False,
                    'active_write_failed': True,
                    'active_write_retryable': retryable,
                    'active_write_cause_class': cause_class,
                    'active_write_is_connection_error': is_connection,
                    'write_socket_gone_on_error': socket_gone,
                    'write_detect_s': elapsed,
                    'write_timed_out': False,
                    'error': repr(reason),
                }
            case other:
                return {
                    'active_write_succeeded_after_cut': False,
                    'active_write_failed': True,
                    'active_write_retryable': None,
                    'active_write_cause_class': type(other).__name__,
                    'active_write_is_connection_error': False,
                    'write_socket_gone_on_error': socket_gone,
                    'write_detect_s': elapsed,
                    'write_timed_out': False,
                    'error': repr(other),
                }

    async def _measure_idle_socket() -> dict[str, object]:
        deadline = t_cut + detect_timeout_s
        while time.monotonic() < deadline:
            current_ports = read_established_pg_ports()
            if idle_local_port not in current_ports:
                t_drop = time.monotonic()
                return {
                    'idle_socket_dropped': True,
                    'idle_detect_since_last_pkt_s': round(t_drop - t_idle_last_pkt, 2),
                    'idle_detect_since_cut_s': round(t_drop - t_cut, 2),
                }
            await asyncio.sleep(SOCKET_POLL_S)
        return {
            'idle_socket_dropped': False,
            'idle_detect_since_last_pkt_s': None,
            'idle_detect_since_cut_s': None,
        }

    write_metrics, idle_metrics = await asyncio.gather(
        _measure_active_write(),
        _measure_idle_socket(),
    )

    _write_json_atomic(
        run_dir / 'result.json',
        {
            'idle_local_port': idle_local_port,
            'write_local_port': write_local_port,
            'established_sockets_before_cut': len(idle_ports | write_ports),
            **write_metrics,
            **idle_metrics,
            'ts_wall': time.time(),
        },
    )
    await asyncio.to_thread(app_idle.close)
    await asyncio.to_thread(app_write.close)


def main() -> None:
    parser = argparse.ArgumentParser(description='L44-socket silent dead-socket probe')
    parser.add_argument('--run-dir', required=True, type=Path)
    parser.add_argument('--db-url', required=True)
    parser.add_argument('--gate-timeout-s', type=float, default=DEFAULT_GATE_TIMEOUT_S)
    parser.add_argument('--detect-timeout-s', type=float, default=DEFAULT_DETECT_TIMEOUT_S)
    args = parser.parse_args()
    asyncio.run(
        _run_probe(
            run_dir=args.run_dir,
            db_url=args.db_url,
            gate_timeout_s=args.gate_timeout_s,
            detect_timeout_s=args.detect_timeout_s,
        ),
    )


if __name__ == '__main__':
    main()
