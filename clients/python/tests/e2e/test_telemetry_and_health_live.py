# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""Live tests of the worker snapshot, of the metrics endpoint and of the trace exporter when they fail or are slow."""

from __future__ import annotations

import asyncio
import contextlib
import re
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Generator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

import pytest

import perennial
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_cluster_live import _locator, _sent, _wait_for_workers
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker
from tests.e2e.test_task_processes_live import _end, _until
from tests.integration.test_pt_web_shell import asgi_get

ENDPOINT_MAX_CONNECTIONS = 16
"""The number of connections that the metrics endpoint serves at once (`core/telemetry/src/telemetry/endpoint.rs`)."""

ENDPOINT_REQUEST_TIMEOUT_S = 5.0
"""The time after which a connection that sent no request head is closed (same file)."""

STOP_BOUND_S = 25.0
"""A worker with `shutdown_wait_limit` 10 s and a hung or absent collector ends within this time."""


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return int(probe.getsockname()[1])


def _hold_port_on_localhost() -> list[socket.socket]:
    """Listening sockets on one port of `127.0.0.1` and of `::1`: `localhost` resolves to either."""
    for _ in range(50):
        v4 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        v4.bind(('127.0.0.1', 0))
        v6 = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
        try:
            v6.bind(('::1', int(v4.getsockname()[1])))
        except OSError:
            v4.close()
            v6.close()
            continue
        v4.listen()
        v6.listen()
        return [v4, v6]
    raise AssertionError('no port is free on both 127.0.0.1 and ::1')


@dataclass(frozen=True)
class HttpAnswered:
    """The server answered: its status and its body."""

    status: int
    body: bytes


@dataclass(frozen=True)
class HttpNotReached:
    """No answer: the connection failed or ended with an error of the network."""

    cause: str


def http_get(port: int, path: str, host: str = 'localhost') -> HttpAnswered | HttpNotReached:
    """One GET of `http://<host>:<port><path>` with a timeout of 5 s. It does not raise for a failed connection."""
    try:
        with urllib.request.urlopen(f'http://{host}:{port}{path}', timeout=5) as answer:
            return HttpAnswered(status=answer.status, body=answer.read())
    except (urllib.error.URLError, OSError) as error:
        return HttpNotReached(cause=str(error))


async def _worker_facts(app: perennial.AsyncPerennial) -> list[perennial.WorkerFacts]:
    health = await app.ops.health()
    # guarantee: L16
    assert isinstance(health, perennial.Found), health
    return [w for w in health.value.workers if isinstance(w, perennial.WorkerFacts)]


async def _until_task_state[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.TaskRunRef[In, T, E], code: perennial.TaskRunStateCode, *, seconds: float
) -> None:
    deadline = time.monotonic() + seconds
    last: object = None
    while time.monotonic() < deadline:
        found = await app.state(run)
        assert isinstance(found, perennial.Found), found
        last = found.value.state
        if isinstance(last, perennial.TaskRunOpen) and last.code is code:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f'the run is not {code} within {seconds}s: {last}')


async def _facts_until(
    app: perennial.AsyncPerennial, condition: Callable[[perennial.WorkerFacts], bool], *, seconds: float = 60
) -> perennial.WorkerFacts:
    deadline = time.monotonic() + seconds
    last: list[perennial.WorkerFacts] = []
    while time.monotonic() < deadline:
        last = await _worker_facts(app)
        for facts in last:
            if condition(facts):
                return facts
        await asyncio.sleep(0.3)
    raise AssertionError(f'no worker snapshot met the condition in {seconds}s: {last}')


async def _stop_seconds(worker: subprocess.Popen[str]) -> float:
    """Send SIGTERM and give the seconds until the worker process ends."""
    started = time.monotonic()
    worker.terminate()
    await asyncio.to_thread(worker.wait, STOP_BOUND_S + 15)
    return time.monotonic() - started


# --- the snapshot of a worker


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_database_time_that_a_live_app_reads_is_the_time_of_the_database_clock(db_url: str) -> None:
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            before = datetime.now(timezone.utc)
            found = await app.ops.database_time()
            after = datetime.now(timezone.utc)
    # guarantee: O3
    assert isinstance(found, perennial.Found), found
    # guarantee: O6
    assert before - timedelta(seconds=5) <= found.value <= after + timedelta(seconds=5), found


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_worker_that_ran_a_task_is_listed_in_the_health_report_with_its_pid_and_queue(db_url: str) -> None:
    async with _running_worker(_locator('ig_one_child_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.isolated_quick, 1)
            out = await _end(app, run)
            attempts = await app.attempts(run)
            # guarantee: O14
            assert isinstance(attempts, perennial.Found) and len(attempts.value) == 1, attempts
            ran_on = attempts.value[0].worker
            facts = await _facts_until(app, lambda f: f.id == ran_on and f.pid > 0)
    assert out == perennial.Completed(2)
    assert 'default' in facts.queues and facts.state is perennial.WorkerStateCode.LIVE, facts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_snapshot_of_a_worker_with_isolated_and_shared_children_counts_every_seat_and_the_running_task(
    db_url: str,
) -> None:
    async with _running_worker(_locator('ig_split_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            _ = await _sent(app, apps.shared_sleep, 55.0)
            # The worker writes its snapshot about every 30 s, so the running task shows up in a later snapshot.
            facts = await _facts_until(app, lambda f: f.attempts_running == 1 and f.seats_busy == 1, seconds=75)
            fleet_status, _, fleet_body = await asgi_get(app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False), '/metrics')
    assert (facts.seats_isolated, facts.seats_shared_async, facts.seats_shared_thread) == (1, 8, 0), facts
    assert facts.seats_total == 9 and facts.seats_down == 0, facts
    # Each child process by its mode: the running task is on one of the two shared children, and no run is stuck.
    shared = [child for child in facts.child_processes if child.execution is perennial.ExecutionKind.SHARED_ASYNC]
    isolated = [child for child in facts.child_processes if child.execution is perennial.ExecutionKind.ISOLATED]
    # guarantee: O6
    assert sorted(child.occupants for child in shared) == [0, 1], f'occupants of the serving shared children: {facts.child_processes}'
    # guarantee: O6
    assert [child.occupants for child in isolated] == [0], facts.child_processes
    for child in facts.child_processes:
        # guarantee: O6
        assert (child.state, child.stuck, child.drain) == ('SERVING', 0, perennial.NoDrainClock()), child
    assert fleet_status == 200, (fleet_status, fleet_body[:500])
    in_use = sorted(line for line in fleet_body.decode().splitlines() if line.startswith('perennial_fleet_seats_in_use{'))
    # The fleet gauge counts the seats from the occupants of the snapshots: one busy shared async seat.
    # guarantee: O6
    assert in_use == [
        'perennial_fleet_seats_in_use{execution="ISOLATED"} 0',
        'perennial_fleet_seats_in_use{execution="SHARED_ASYNC"} 1',
        'perennial_fleet_seats_in_use{execution="SHARED_THREAD"} 0',
    ], f'fleet seats in use: {in_use}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_snapshot_of_a_worker_shows_a_draining_child_with_its_stuck_run_and_its_drain_clock(
    db_url: str,
) -> None:
    async with _running_worker(_locator('ig_thread_drain_app'), db_url):
        async with _producer(apps.DRAIN_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            # Both sleeps pass the drain limit, so both runs are on the child for the whole drain.
            seconds = apps.DRAIN_LIMIT.total_seconds() + 30
            neighbour = await _sent(app, apps.thread_neighbour, seconds)
            await _until_task_state(app, neighbour, perennial.TaskRunStateCode.RUNNING, seconds=30)
            _ = await _sent(app, apps.thread_past_its_timeout, seconds)
            facts = await _facts_until(
                app,
                lambda f: any(child.state == 'DRAINING' and child.occupants == 2 for child in f.child_processes),
                seconds=apps.DRAIN_LIMIT.total_seconds(),
            )
    draining = [child for child in facts.child_processes if child.state == 'DRAINING']
    # guarantee: O6
    assert len(draining) == 1 and draining[0].execution is perennial.ExecutionKind.SHARED_THREAD, facts.child_processes
    # guarantee: O6
    assert (draining[0].occupants, draining[0].stuck) == (2, 1), draining[0]
    clock = draining[0].drain
    # guarantee: O6
    assert isinstance(clock, perennial.DrainClockRunning), draining[0]
    # guarantee: O6
    assert abs((clock.deadline - clock.started_at) - apps.DRAIN_LIMIT) < timedelta(seconds=1), clock


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_with_only_shared_children_runs_shared_tasks_and_leaves_an_isolated_task_waiting(
    db_url: str,
) -> None:
    async with _running_worker(_locator('ig_short_lease_app'), db_url):  # registers every task, then stops
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
    async with _running_worker(_locator('ig_shared_only_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            # A stopped worker stays `LIVE` until its liveness window has passed and a live worker declares it dead.
            await _until_no_worker_serves_isolated(app)
            isolated = await _sent(app, apps.isolated_quick, 1)
            shared = await _sent(app, apps.shared_sleep, 0.2)
            shared_out = await _end(app, shared, seconds=30)
            await asyncio.sleep(3.0)
            state = await app.state(isolated)
            live = await app.ops.check_live()
            workers = [(w.id.to_text(), w.state, getattr(w, 'profile', None)) for w in (await _worker_facts(app))]
    assert isinstance(shared_out, perennial.Completed), shared_out
    assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), state
    assert state.value.state.code is perennial.TaskRunStateCode.WAITING, state
    assert isinstance(live, perennial.LiveCheckReport), live
    assert perennial.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE in {p.code for p in (*live.problems, *live.findings)}, (live, workers)


async def _until_no_worker_serves_isolated(app: perennial.AsyncPerennial, *, seconds: float = 90) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        live = [w for w in await _worker_facts(app) if w.state is perennial.WorkerStateCode.LIVE]
        if live and all(w.seats_isolated == 0 for w in live):
            return
        await asyncio.sleep(0.5)
    raise AssertionError('a worker with an isolated child stayed live')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_snapshot_of_a_worker_counts_the_attempt_that_it_claimed_and_did_not_begin(
    db_url: str, tmp_path: Path
) -> None:
    # One child and one claim-ahead place: the first run takes the child, the second is claimed and waits for it.
    async with _running_worker(_locator('ig_short_lease_prefetch_app'), db_url):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            # 55 s: under the 60 s timeout of the task, and above the about 30 s between two worker snapshots.
            held = apps.Slow(str(tmp_path / 'held'), 55.0)
            _ = await _sent(app, apps.slow, held)
            waiting = await _sent(app, apps.slow, apps.Slow(str(tmp_path / 'waiting'), 0.1))

            # The precondition: the second run is claimed and not begun, so it waits in the claim-ahead place.
            await _until_task_state(app, waiting, perennial.TaskRunStateCode.CLAIMED, seconds=15)
            facts = await _facts_until(app, lambda f: f.attempts_running == 1, seconds=50)
    # guarantee: O6
    assert facts.attempts_claimed == 1, facts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_without_the_body_of_a_task_reports_it_and_the_run_waits_for_a_worker_that_has_the_body(
    db_url: str,
) -> None:
    port = free_port()
    async with _running_worker(_locator('ig_one_child_app'), db_url):  # registers every task, then stops
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
    without_body = _running_worker(_locator('ig_without_quick_app'), db_url, extra_env={'PERENNIAL_METRICS_PORT': str(port)})
    async with without_body:
        async with _producer(apps.IG_DEFS, db_url) as app:
            run = await _sent(app, apps.isolated_quick, 1)
            # The next snapshot after the release holds the name: a snapshot is written about every 30 s.
            facts = await _facts_until(app, lambda f: f.tasks_without_body_count > 0, seconds=75)
            health = await app.ops.health()
            state = await app.state(run)
            metrics = await asyncio.to_thread(http_get, port, '/metrics')
            # A worker with the body joins, and the worker without it goes on: the run ends with its first attempt.
            async with _running_worker(_locator('ig_one_child_app'), db_url):
                ended = await app.wait(run, max_wait=timedelta(seconds=60))
                attempts = await app.attempts(run)
    assert isinstance(ended, perennial.Completed), ended
    assert isinstance(attempts, perennial.Found) and len(attempts.value) == 1, attempts
    assert isinstance(metrics, HttpAnswered), metrics
    released = re.search(r'^perennial_task_claims_released_total\{reason="no_body"\} (\d+)$', metrics.body.decode(), re.MULTILINE)
    assert released is not None and int(released[1]) >= 1, metrics
    # guarantee: O6
    assert facts.tasks_without_body == ('ig_isolated_quick',) and facts.tasks_without_body_count == 1, facts
    assert isinstance(health, perennial.Found), health
    missing = [check for check in health.value.checks if check.name is perennial.HealthCheckName.TASK_BODY_MISSING]
    # guarantee: O6
    assert [check.status for check in missing] == [perennial.HealthCheckStatus.FAILING], health.value.checks
    assert 'ig_isolated_quick' in missing[0].detail, missing
    # The run is released, not failed: it waits for a worker that has the body.
    assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), state


# --- the metrics endpoint


def _hold_connections(port: int, count: int) -> list[socket.socket]:
    held: list[socket.socket] = []
    for _ in range(count):
        connection = socket.create_connection(('localhost', port), timeout=5)
        held.append(connection)
    return held


@dataclass(frozen=True)
class ClosedByTheServer:
    """The server closed the connection and sent nothing: an orderly close, or a reset of the connection."""

    how: Literal['orderly', 'reset']


@dataclass(frozen=True)
class NotClosedByTheServer:
    """Within the wait the server sent a byte, or did nothing."""

    how: Literal['sent data', 'silent']


def _server_end_of(connection: socket.socket, seconds: float) -> ClosedByTheServer | NotClosedByTheServer:
    """Waits up to `seconds` for one byte or the end of the connection. It does not close the connection."""
    connection.settimeout(seconds)
    try:
        received = connection.recv(1)
    except (socket.timeout, TimeoutError):
        return NotClosedByTheServer(how='silent')
    except OSError:
        return ClosedByTheServer(how='reset')
    return ClosedByTheServer(how='orderly') if received == b'' else NotClosedByTheServer(how='sent data')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_busy_metrics_port_leaves_the_worker_running_tasks_and_the_endpoint_serves_once_the_port_is_free(
    db_url: str,
) -> None:
    holders = _hold_port_on_localhost()
    port = int(holders[0].getsockname()[1])
    try:
        async with _running_worker(_locator('ig_metrics_app'), db_url, extra_env={'PERENNIAL_METRICS_PORT': str(port)}):
            async with _producer(apps.IG_DEFS, db_url) as app:
                await _wait_for_workers(app, 1)
                first = await _end(app, await _sent(app, apps.isolated_quick, 1))
                down = await _facts_until(app, lambda f: f.telemetry_state == 'DOWN', seconds=90)  # a snapshot is written about every 30 s
                for holder in holders:
                    holder.close()
                second = await _end(app, await _sent(app, apps.isolated_quick, 2))
                serving = await _facts_until(app, lambda f: f.telemetry_state == 'SERVING', seconds=60)
                answer = await asyncio.to_thread(http_get, port, '/metrics')
    finally:
        for holder in holders:
            holder.close()
    assert (first, second) == (perennial.Completed(2), perennial.Completed(3))
    assert down.telemetry_state == 'DOWN' and serving.telemetry_state == 'SERVING'
    assert isinstance(answer, HttpAnswered) and answer.status == 200 and b'perennial_' in answer.body, answer


def _address_of_this_machine() -> str:
    """An IPv4 address of this machine that is not a loopback address: the one that a packet to another host leaves from.
    No packet is sent."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect(('192.0.2.1', 9))
        return str(probe.getsockname()[0])


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('host', 'is_reached_from_outside'), [('0.0.0.0', True), ('localhost', False)], ids=['every_address', 'localhost']
)
async def test_the_probes_of_a_worker_answer_on_the_host_of_its_metrics_endpoint(
    db_url: str, host: str, is_reached_from_outside: bool
) -> None:
    port, outside = free_port(), _address_of_this_machine()
    settings = {'PERENNIAL_METRICS_PORT': str(port), 'PERENNIAL_METRICS_HOST': host}
    async with _running_worker(_locator('ig_metrics_app'), db_url, extra_env=settings):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            await _facts_until(app, lambda f: f.telemetry_state == 'SERVING', seconds=60)
            from_inside = await asyncio.to_thread(http_get, port, '/livez')
            from_outside = await asyncio.to_thread(http_get, port, '/livez', outside)
    assert isinstance(from_inside, HttpAnswered) and from_inside.status == 200, from_inside
    assert isinstance(from_outside, HttpAnswered) is is_reached_from_outside, from_outside


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_slow_scrape_client_holds_the_endpoint_without_stopping_tasks_and_every_bound_holds(
    db_url: str,
) -> None:
    port = free_port()
    async with _running_worker(_locator('ig_metrics_app'), db_url, extra_env={'PERENNIAL_METRICS_PORT': str(port)}):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            await _facts_until(app, lambda f: f.telemetry_state == 'SERVING', seconds=60)
            held = _hold_connections(port, ENDPOINT_MAX_CONNECTIONS)
            try:
                (over,) = _hold_connections(port, 1)
                try:
                    over_closed = await asyncio.to_thread(_server_end_of, over, 3.0)
                finally:
                    over.close()
                during = await _end(app, await _sent(app, apps.isolated_quick, 1))
                started = time.monotonic()
                closed = await asyncio.gather(
                    *(
                        asyncio.to_thread(_server_end_of, connection, ENDPOINT_REQUEST_TIMEOUT_S + 6.0)
                        for connection in held
                    )
                )
                closed_after = time.monotonic() - started
            finally:
                for connection in held:
                    connection.close()
            answer = await asyncio.to_thread(http_get, port, '/metrics')
            after = await _end(app, await _sent(app, apps.isolated_quick, 2))
    assert isinstance(over_closed, ClosedByTheServer), ('a connection over the bound was not closed at once', over_closed)
    assert during == perennial.Completed(2) and after == perennial.Completed(3)
    assert all(isinstance(end, ClosedByTheServer) for end in closed), closed
    assert closed_after <= ENDPOINT_REQUEST_TIMEOUT_S + 6.0
    assert isinstance(answer, HttpAnswered) and answer.status == 200 and b'perennial_' in answer.body, answer


# --- the trace exporter


@dataclass(frozen=True)
class NoClientYet:
    """No client connected within the timeout of the listener."""


@dataclass(frozen=True)
class ListenerClosed:
    """The listening socket failed or was closed."""

    cause: str


def _accepted_client(server: socket.socket) -> socket.socket | NoClientYet | ListenerClosed:
    """Accepts one client. The server socket has a timeout, so the wait for a client is bounded by it."""
    try:
        return server.accept()[0]
    except (socket.timeout, TimeoutError):
        return NoClientYet()
    except OSError as error:
        return ListenerClosed(cause=str(error))


@contextlib.contextmanager
def _collector_that_never_answers() -> Generator[tuple[int, list[socket.socket]]]:
    """A TCP server that accepts and never writes; it keeps every accepted connection open."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(('127.0.0.1', 0))
    server.listen()
    server.settimeout(0.2)
    accepted: list[socket.socket] = []
    stop = threading.Event()

    def accept_loop() -> None:
        while not stop.is_set():
            match _accepted_client(server):
                case socket.socket() as client:
                    accepted.append(client)
                case NoClientYet():
                    pass
                case ListenerClosed():
                    return

    thread = threading.Thread(target=accept_loop, daemon=True)
    thread.start()
    try:
        yield int(server.getsockname()[1]), accepted
    finally:
        stop.set()
        thread.join(timeout=2)
        for connection in accepted:
            connection.close()
        server.close()


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_tasks_complete_and_the_worker_stops_in_time_when_the_trace_collector_is_absent(db_url: str) -> None:
    endpoint = f'http://127.0.0.1:{free_port()}/v1/traces'
    async with _running_worker(
        _locator('ig_collector_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}
    ) as worker:
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            outs = [await _end(app, await _sent(app, apps.isolated_quick, n)) for n in range(3)]
        stop_seconds = await _stop_seconds(worker)
    assert outs == [perennial.Completed(n + 1) for n in range(3)], outs
    assert worker.returncode == 0 and stop_seconds <= STOP_BOUND_S, (worker.returncode, stop_seconds)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_tasks_complete_and_the_worker_stops_in_time_when_the_trace_collector_never_answers(
    db_url: str,
) -> None:
    with _collector_that_never_answers() as (port, _accepted):
        endpoint = f'http://127.0.0.1:{port}/v1/traces'
        async with _running_worker(
            _locator('ig_collector_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}
        ) as worker:
            async with _producer(apps.IG_DEFS, db_url) as app:
                await _wait_for_workers(app, 1)
                outs = [await _end(app, await _sent(app, apps.isolated_quick, n)) for n in range(3)]
            stop_seconds = await _stop_seconds(worker)
    assert outs == [perennial.Completed(n + 1) for n in range(3)], outs
    assert worker.returncode == 0 and stop_seconds <= STOP_BOUND_S, (worker.returncode, stop_seconds)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_worker_tries_to_export_the_spans_of_its_attempts_to_the_collector(db_url: str) -> None:
    with _collector_that_never_answers() as (port, accepted):
        endpoint = f'http://127.0.0.1:{port}/v1/traces'
        async with _running_worker(_locator('ig_collector_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.IG_DEFS, db_url) as app:
                await _wait_for_workers(app, 1)
                _ = await _end(app, await _sent(app, apps.isolated_quick, 1))
                await _until(lambda: len(accepted) > 0, seconds=15, what='a connection from the exporter')
    assert accepted

