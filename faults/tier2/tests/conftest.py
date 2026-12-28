"""Pytest fixtures and replication lifecycle orchestration for the Tier 2 fault suite."""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import shutil
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Final

import psycopg
import pytest
import pytest_asyncio

import perennial

from faults.tier1.app import instance
from faults.tier1.app.config import ProfileTiming, build_app_config, load_profile_timing
from faults.tier1.harness.db import (
    ensure_external_tables,
    set_current_database_idle_timeout,
    wait_for_app_connection,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import ContainerState, DockerCtl
from faults.tier1.harness.invariants import (
    ExitExpectation,
    HarnessCheckError,
    InvariantReport,
    KeyedSendCheck,
    WorkerExitObservation,
    check_all_invariants,
)
from faults.tier1.harness.public_api import db_uuid_of, wait_worker_state_published, worker_db_id_of
from faults.tier1.harness.report import (
    PROOF_REQUIRED_VERDICTS,
    BaselineReporter,
    FailedRowTest,
    RowRecord,
    Verdict,
)
from faults.tier1.harness.toxiproxy import ToxiproxyClient
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    SyncReplicationSnapshot,
    WorkerLivenessRow,
    fetch_app_backend_pids,
    fetch_worker_liveness_rows,
    liveness_by_worker_id,
    wait_sync_standby_ready,
)

PRIMARY_UPSTREAM: Final = 'pg-primary:5432'
STANDBY_UPSTREAM: Final = 'pg-standby:5432'
TIER2_REPORT_TITLE: Final = 'Tier 2 Fault Harness Run Report'

TIER2_PROXY_SPECS: Final[tuple[tuple[str, str], ...]] = (
    ('worker-pg', '0.0.0.0:15432'),
    ('producer-pg', '0.0.0.0:15433'),
    ('worker-session-pg', '0.0.0.0:15434'),
    ('pg-repl', '0.0.0.0:15436'),
    ('reaper-pg', '0.0.0.0:15437'),
    ('reaper-session-pg', '0.0.0.0:15438'),
)
TIER2_PROXY_LISTEN_BY_NAME: Final[dict[str, str]] = dict(TIER2_PROXY_SPECS)

TIER2_WORKER_CLIENT_APP_NAMES: Final[tuple[str, ...]] = (
    'fault_worker',
    'fault_worker_session',
    'fault_reaper',
    'fault_reaper_session',
)

REINIT_PRIMARY_MARKER: Final = '.tier2_reinit_primary'
REINIT_STANDBY_MARKER: Final = '.tier2_reinit_standby'

HEALTHCHECK_SLICE_MS: Final = 5_000
HEALTHCHECK_MIN_SLICE_MS: Final = 1_000
HEALTHCHECK_RETRY_SLEEP_S: Final = 0.5
SERVICE_CONNECT_SLICE_S: Final = 1.0
DEFAULT_KILL_EXIT_TIMEOUT_S: Final = 15.0
DEFAULT_MARKER_TIMEOUT_S: Final = 45.0
DEFAULT_HEALTHCHECK_TIMEOUT_S: Final = 45.0
DEFAULT_SERVICE_CONNECT_TIMEOUT_S: Final = 30.0
REAPER_READY_MIN_TIMEOUT_S: Final = 35.0
REAPER_READY_MARGIN_S: Final = 15.0
POSTGRES_READY_TIMEOUT_S: Final = 60.0
STANDBY_READY_TIMEOUT_S: Final = 90.0
SYNC_READY_TIMEOUT_S: Final = 60.0
TOXIPROXY_READY_TIMEOUT_S: Final = 30.0
LIVENESS_LOCK_READY_TIMEOUT_S: Final = 30.0
LIVENESS_POLL_S: Final = 0.2
LEFTOVER_BACKENDS_WAIT_S: Final = 5.0
LEFTOVER_BACKENDS_POLL_S: Final = 0.1
READY_CLOCK_SKEW_S: Final = 1.0
DIAGNOSTIC_LOG_TAIL_LINES: Final = 400
SETUP_LOG_TAIL_LINES: Final = 120
HOOK_REASON_MAX_CHARS: Final = 240

CLEANUP_OPERATIONAL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    OSError,
    http.client.HTTPException,
    TimeoutError,
    RuntimeError,
    psycopg.Error,
    json.JSONDecodeError,
)
LIVENESS_POLL_ERRORS: Final[tuple[type[BaseException], ...]] = (
    psycopg.Error,
    OSError,
    TimeoutError,
)


def wait_for_schema_installed(db_url: str, *, timeout_s: float = POSTGRES_READY_TIMEOUT_S) -> None:
    """Wait until a worker has installed the Perennial baseline schema in ``db_url``."""
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(db_url, autocommit=True, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT EXISTS (SELECT 1 FROM perennial.perennial_migrations WHERE version >= 1) "
                        "AND EXISTS (SELECT 1 FROM perennial.perennial_workers)"
                    )
                    row = cur.fetchone()
                    if row is not None and bool(row[0]):
                        return
        except psycopg.Error as exc:
            last_error = exc
        time.sleep(0.25)
    raise RuntimeError(
        f'Perennial schema was not installed within {timeout_s}s (last_error={last_error!r})',
    )


def _write_atomic_marker(path: Path, text: str = '1') -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f'.{path.name}.tmp'
    tmp.write_text(text, encoding='utf-8')
    os.replace(tmp, path)


@dataclass
class Tier2FaultEnv:
    """Shared Tier 2 harness environment managing primary, sync standby, proxies, and workers."""

    docker: DockerCtl
    toxiproxy: ToxiproxyClient
    primary_direct_db_url: str
    standby_direct_db_url: str
    active_direct_db_url: str
    producer_proxy_db_url: str
    timing: ProfileTiming
    reporter: BaselineReporter
    shared_dir: Path
    assert_all_green: bool
    worker_metrics_url: str = 'http://worker:9100'
    reaper_metrics_url: str = 'http://reaper:9100'
    fault_injected: bool = False
    fault_injection_label: str = ''
    started_services: set[str] = field(default_factory=set)
    worker_exits: list[WorkerExitObservation] = field(default_factory=list)
    recorded_finish_stamps: set[tuple[str, str]] = field(default_factory=set)
    keyed_send_checks: list[KeyedSendCheck] = field(default_factory=list)
    teardown_errors: list[str] = field(default_factory=list)
    cluster_needs_reinit: bool = False

    def mark_fault_injected(self, label: str = '') -> None:
        self.fault_injected = True
        if label:
            self.fault_injection_label = label

    def clear_fault_injected(self) -> None:
        self.fault_injected = False
        self.fault_injection_label = ''

    def reset_fault_state(self) -> None:
        self.clear_fault_injected()
        self.started_services.clear()
        self.worker_exits.clear()
        self.recorded_finish_stamps.clear()
        self.keyed_send_checks.clear()

    def record_worker_exit(
        self,
        service: str,
        state: ContainerState,
        *,
        expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> None:
        key = (service, state.finished_at)
        if key in self.recorded_finish_stamps:
            return
        self.recorded_finish_stamps.add(key)
        self.worker_exits.append(
            WorkerExitObservation(
                service=service,
                exit_code=state.exit_code,
                expectation=expectation,
            ),
        )

    def stop_service_recorded(
        self,
        service: str,
        *,
        running_expectation: ExitExpectation = ExitExpectation.CLEAN_STOP,
        spontaneous_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> None:
        if service not in self.started_services:
            self.docker.ensure_stopped(service)
            return
        prev = self.docker.inspect(service)
        if not prev.running:
            self.record_worker_exit(service, prev, expectation=spontaneous_expectation)
            return
        self.docker.ensure_stopped(service)
        stopped = self.docker.inspect(service)
        if not stopped.running:
            self.record_worker_exit(service, stopped, expectation=running_expectation)

    def repoint_proxies(
        self,
        proxy_names: Sequence[str],
        *,
        upstream: str,
        enabled: bool = True,
    ) -> bool:
        """Repoint each named proxy to ``upstream`` and verify read-back of ``upstream`` and ``enabled``."""
        all_verified = True
        for name in proxy_names:
            listen = TIER2_PROXY_LISTEN_BY_NAME[name]
            self.toxiproxy.repoint_proxy(name, listen=listen, upstream=upstream, enabled=enabled)
            readback = self.toxiproxy.get_proxy(name)
            if (
                str(readback.get('upstream', '')) != upstream
                or bool(readback.get('enabled', not enabled)) is not enabled
            ):
                all_verified = False
        return all_verified

    def reset_toxiproxy_fresh(self) -> None:
        """Restart ``toxiproxy`` cleanly from ``toxiproxy.json``.

        Toxiproxy 2.12.0 ``RemoveToxic`` (invoked by ``POST /reset``) blocks 5 s per buffered
        packet on a dead ``latency`` link when ``pg-primary`` was ``SIGKILL``'d and ``pg-repl``
        disabled with in-flight WAL bytes. Restarting the stateless container drops every dead
        link cleanly before ``repoint_all_to_primary()``.
        """
        self.docker.ensure_running_fresh('toxiproxy')
        self.toxiproxy.wait_ready(timeout_s=TOXIPROXY_READY_TIMEOUT_S)

    def repoint_all_to_primary(self) -> bool:
        """Reset Toxiproxy, route every Tier 2 proxy back to ``pg-primary:5432``, and verify read-back."""
        self.toxiproxy.reset_all()
        return self.repoint_proxies(
            tuple(TIER2_PROXY_LISTEN_BY_NAME.keys()),
            upstream=PRIMARY_UPSTREAM,
            enabled=True,
        )

    def wait_worker_backends_gone(
        self,
        *,
        db_url: str | None = None,
        app_names: Sequence[str] = TIER2_WORKER_CLIENT_APP_NAMES,
        timeout_s: float = LEFTOVER_BACKENDS_WAIT_S,
        poll_s: float = LEFTOVER_BACKENDS_POLL_S,
    ) -> list[tuple[int, str]]:
        """Wait until no worker/reaper backends remain on ``db_url``; return any leftovers."""
        target = db_url or self.active_direct_db_url
        deadline = time.monotonic() + timeout_s
        leftovers: list[tuple[int, str]] = []
        while True:
            leftovers = fetch_app_backend_pids(target, app_names=app_names)
            if not leftovers or time.monotonic() >= deadline:
                return leftovers
            time.sleep(poll_s)

    async def install_schema_fresh(self) -> None:
        """Install the Perennial schema on the active primary by starting one worker, then stop it."""
        set_current_database_idle_timeout(self.primary_direct_db_url)
        self.docker.ensure_running_fresh('worker')
        try:
            await asyncio.to_thread(
                wait_for_schema_installed,
                self.primary_direct_db_url,
                timeout_s=POSTGRES_READY_TIMEOUT_S,
            )
        finally:
            self.docker.ensure_stopped('worker')
        ensure_external_tables(self.primary_direct_db_url)

    async def reset_replication_cluster(self) -> SyncReplicationSnapshot:
        """Re-initialize ``pg-primary`` (timeline 1) and sync ``pg-standby`` cleanly."""
        for svc in ('worker', 'reaper', 'pg-standby', 'pg-primary'):
            self.docker.ensure_stopped(svc)

        self.reset_toxiproxy_fresh()
        if not self.repoint_all_to_primary():
            raise RuntimeError('Toxiproxy read-back failed after repointing all proxies to primary')
        _write_atomic_marker(self.shared_dir / REINIT_PRIMARY_MARKER)
        _write_atomic_marker(self.shared_dir / REINIT_STANDBY_MARKER)

        self.docker.ensure_running_fresh('pg-primary')
        wait_postgres(self.primary_direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)

        self.docker.ensure_running_fresh('pg-standby')
        wait_postgres(self.standby_direct_db_url, timeout_s=STANDBY_READY_TIMEOUT_S)

        snap = wait_sync_standby_ready(
            self.primary_direct_db_url,
            standby_app_name=SYNC_STANDBY_APP_NAME,
            timeout_s=SYNC_READY_TIMEOUT_S,
        )
        set_current_database_idle_timeout(self.primary_direct_db_url)
        self.active_direct_db_url = self.primary_direct_db_url
        await self.install_schema_fresh()
        self.cluster_needs_reinit = False
        return snap

    def register_keyed_send(
        self,
        key_label: str,
        task_ids: Sequence[str],
        *,
        replay_probe: Callable[[], Awaitable[str]] | None = None,
    ) -> None:
        self.keyed_send_checks.append(
            KeyedSendCheck(
                key_label=key_label,
                observed_task_ids=tuple(task_ids),
                replay_probe=replay_probe,
            ),
        )

    def new_run_id(self, prefix: str) -> str:
        run_id = f'{prefix}_{uuid.uuid4().hex[:10]}'
        (self.shared_dir / run_id).mkdir(parents=True, exist_ok=True)
        return run_id

    def marker_path(self, run_id: str, filename: str) -> Path:
        return self.shared_dir / run_id / filename

    def write_gate(self, run_id: str, gate_name: str) -> None:
        _write_atomic_marker(self.shared_dir / run_id / gate_name, text='go')

    async def wait_marker_async(
        self,
        run_id: str,
        filename: str,
        *,
        timeout_s: float = DEFAULT_MARKER_TIMEOUT_S,
        poll_s: float = 0.05,
    ) -> dict[str, Any]:
        path = self.marker_path(run_id, filename)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if path.exists():
                return json.loads(path.read_text(encoding='utf-8'))
            await asyncio.sleep(poll_s)
        raise TimeoutError(f'Marker {path} did not appear within {timeout_s}s')

    async def wait_healthcheck(self, *, timeout_s: float = DEFAULT_HEALTHCHECK_TIMEOUT_S) -> str:
        """Send ``fault_healthcheck`` and wait until a live worker completes it."""
        deadline = time.monotonic() + timeout_s
        last_err: object = None
        while time.monotonic() < deadline:
            sent = await instance.app.send(instance.fault_healthcheck, {})
            if not isinstance(sent, perennial.Sent):
                last_err = sent
                await asyncio.sleep(HEALTHCHECK_RETRY_SLEEP_S)
                continue
            run = sent.run
            remaining_ms = max(
                HEALTHCHECK_MIN_SLICE_MS,
                int((deadline - time.monotonic()) * 1_000),
            )
            read = await instance.app.wait(
                run,
                max_wait=timedelta(milliseconds=min(HEALTHCHECK_SLICE_MS, remaining_ms)),
            )
            if isinstance(read, perennial.Completed):
                return db_uuid_of(run)
            last_err = read
            await asyncio.sleep(HEALTHCHECK_RETRY_SLEEP_S)
        raise TimeoutError(f'Worker did not complete healthcheck within {timeout_s}s: {last_err}')

    def wait_service_connected(
        self,
        service: str,
        *,
        application_name: str,
        db_url: str | None = None,
        since_epoch: float | None = None,
        timeout_s: float = DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    ) -> list[int]:
        target_db_url = db_url or self.active_direct_db_url
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            state = self.docker.inspect(service)
            if not state.running:
                logs = self.docker.diagnostic_logs(service, tail=SETUP_LOG_TAIL_LINES)
                raise RuntimeError(
                    f'Container {service!r} exited early with code {state.exit_code} '
                    f'before connecting with application_name={application_name!r}:\n{logs}',
                )
            try:
                return wait_for_app_connection(
                    target_db_url,
                    application_name=application_name,
                    since_epoch=since_epoch,
                    timeout_s=SERVICE_CONNECT_SLICE_S,
                )
            except RuntimeError:
                pass
        logs = self.docker.diagnostic_logs(service, tail=SETUP_LOG_TAIL_LINES)
        raise RuntimeError(
            f'No PostgreSQL connection with application_name={application_name!r} '
            f'from {service!r} within {timeout_s}s.\nRecent {service} logs:\n{logs}',
        )

    async def wait_worker_liveness_held(
        self,
        worker_id: str,
        *,
        db_url: str | None = None,
        min_generation: int = 1,
        timeout_s: float = LIVENESS_LOCK_READY_TIMEOUT_S,
    ) -> WorkerLivenessRow:
        """Wait until ``worker_id`` holds a granted advisory lock with ``generation >= min_generation``."""
        target = db_url or self.active_direct_db_url
        db_worker_id = str(worker_db_id_of(worker_id))
        deadline = time.monotonic() + timeout_s
        last_rows: dict[str, WorkerLivenessRow] = {}
        while time.monotonic() < deadline:
            try:
                rows = liveness_by_worker_id(fetch_worker_liveness_rows(target))
                last_rows = rows
                row = rows.get(db_worker_id)
                if row is not None and row.lock_held and row.generation >= min_generation:
                    return row
            except LIVENESS_POLL_ERRORS:
                pass
            await asyncio.sleep(LIVENESS_POLL_S)
        raise TimeoutError(
            f'Worker {worker_id!r} did not hold liveness lock with generation>={min_generation} '
            f'within {timeout_s}s (last_rows={last_rows})',
        )

    async def start_worker_ready(self, *, service: str = 'worker') -> str:
        """Start ``service`` fresh (with ``reaper`` stopped), wait for readiness, and return its worker_id."""
        reaper_service = 'reaper' if service == 'worker' else service
        self.stop_service_recorded(
            reaper_service,
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        self.stop_service_recorded(
            service,
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        since_epoch = time.time() - READY_CLOCK_SKEW_S
        since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
        self.docker.ensure_running_fresh(service)
        self.started_services.add(service)
        worker_state = self.docker.inspect(service)
        self.wait_service_connected(
            service,
            application_name='fault_worker',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        self.wait_service_connected(
            service,
            application_name='fault_worker_session',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        await self.wait_healthcheck(timeout_s=DEFAULT_HEALTHCHECK_TIMEOUT_S)
        worker_timeout_s = max(
            REAPER_READY_MIN_TIMEOUT_S,
            self.timing.worker_state_snapshot_interval_ms / 1000.0 + REAPER_READY_MARGIN_S,
        )
        worker_id = await wait_worker_state_published(
            instance.app,
            hostname=worker_state.hostname,
            since_utc=since_utc,
            timeout_s=worker_timeout_s,
        )
        await self.wait_worker_liveness_held(worker_id)
        return worker_id

    async def start_reaper_ready(self, *, service: str = 'reaper') -> str:
        """Start ``service`` fresh, wait for state publication & liveness lock, and return its worker_id."""
        self.stop_service_recorded(
            service,
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        since_epoch = time.time() - READY_CLOCK_SKEW_S
        since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
        self.docker.ensure_running_fresh(service)
        self.started_services.add(service)
        reaper_state = self.docker.inspect(service)
        self.wait_service_connected(
            service,
            application_name='fault_reaper',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        self.wait_service_connected(
            service,
            application_name='fault_reaper_session',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        reaper_timeout_s = max(
            REAPER_READY_MIN_TIMEOUT_S,
            self.timing.worker_state_snapshot_interval_ms / 1000.0 + REAPER_READY_MARGIN_S,
        )
        reaper_id = await wait_worker_state_published(
            instance.app,
            hostname=reaper_state.hostname,
            since_utc=since_utc,
            timeout_s=reaper_timeout_s,
        )
        await self.wait_worker_liveness_held(reaper_id)
        return reaper_id

    def capture_logs(self, row_id: str) -> None:
        services = list(
            dict.fromkeys(['pg-primary', 'pg-standby', 'worker', 'reaper', *sorted(self.started_services)]),
        )
        for svc in services:
            try:
                text = self.docker.diagnostic_logs(svc, tail=DIAGNOSTIC_LOG_TAIL_LINES)
            except CLEANUP_OPERATIONAL_ERRORS as exc:
                text = f'<log capture error for {svc}: {type(exc).__name__}: {exc}>'
            self.reporter.write_log(f'{row_id.lower()}_{svc}.log', text)

    def _collect_final_worker_exits(
        self,
        *,
        default_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> None:
        for svc in sorted(self.started_services):
            state = self.docker.inspect(svc)
            if not state.running:
                self.record_worker_exit(svc, state, expectation=default_expectation)

    def record_not_exercised(
        self,
        *,
        row: str,
        fault: str,
        invariant: str,
        clients: str,
        precondition: str,
        reason: str,
        duration_s: float = 0.0,
        metrics: dict[str, Any] | None = None,
    ) -> None:
        self.reporter.record(
            RowRecord(
                row=row,
                fault=fault,
                invariant=invariant,
                clients=clients,
                precondition=precondition,
                verdict=Verdict.NOT_EXERCISED,
                calibrated=False,
                summary=reason,
                duration_s=round(duration_s, 2),
                invariants_ok=True,
                metrics=metrics or {},
            ),
        )

    async def verify_and_record_many(
        self,
        records: Sequence[RowRecord],
        *,
        log_prefix: str,
        expected_task_ids: Sequence[str] | None = None,
        expected_workflow_ids: Sequence[str] | None = None,
        reaper_settle_s: float = 0.0,
        final_exit_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        extra_violations: Sequence[str] = (),
    ) -> InvariantReport:
        """Run shared invariants once and record every per-cell ``RowRecord`` from a failover test."""
        if not records:
            raise ValueError('verify_and_record_many requires at least one RowRecord')
        self._collect_final_worker_exits(default_expectation=final_exit_expectation)
        try:
            inv = await check_all_invariants(
                instance.app,
                self.active_direct_db_url,
                expected_task_ids=expected_task_ids,
                expected_workflow_ids=expected_workflow_ids,
                worker_exits=self.worker_exits,
                keyed_send_checks=self.keyed_send_checks,
                reaper_settle_s=reaper_settle_s,
            )
        except (HarnessCheckError, psycopg.Error, OSError) as exc:
            err_verdict = Verdict.INCONCLUSIVE if self.fault_injected else Verdict.SETUP_FAILED
            self.capture_logs(log_prefix)
            for rec in records:
                rec.verdict = err_verdict
                rec.invariants_ok = False
                rec.invariant_violations = [f'HARNESS CHECK ERROR: {type(exc).__name__}: {exc}']
                rec.summary = f'{rec.summary} | HARNESS CHECK ERROR: {type(exc).__name__}: {exc}'
                self.reporter.record(rec)
            raise

        if extra_violations:
            inv.violations.extend(extra_violations)

        self.capture_logs(log_prefix)
        for rec in records:
            rec.invariants_ok = inv.ok
            rec.invariant_violations = list(inv.violations)
            if not inv.ok:
                if rec.verdict in PROOF_REQUIRED_VERDICTS and (rec.fault_proof or '').strip():
                    rec.verdict = Verdict.RED
                rec.summary = f'{rec.summary} | INVARIANT VIOLATIONS: {"; ".join(inv.violations)}'
            self.reporter.record(rec)

        assert inv.ok, f'{log_prefix} violated shared invariants: {inv.violations}'
        if self.assert_all_green:
            non_green = [
                f'{rec.row}={rec.verdict.value} ({rec.summary})'
                for rec in records
                if rec.verdict is not Verdict.GREEN
            ]
            assert not non_green, (
                f'{log_prefix} non-GREEN verdicts under FAULT_ASSERT_ALL_GREEN=1: '
                f'{"; ".join(non_green)}'
            )
        return inv

    async def verify_and_record(
        self,
        record: RowRecord,
        *,
        expected_task_ids: Sequence[str] | None = None,
        expected_workflow_ids: Sequence[str] | None = None,
        reaper_settle_s: float = 0.0,
        final_exit_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        extra_violations: Sequence[str] = (),
    ) -> InvariantReport:
        return await self.verify_and_record_many(
            (record,),
            log_prefix=record.row,
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            reaper_settle_s=reaper_settle_s,
            final_exit_expectation=final_exit_expectation,
            extra_violations=extra_violations,
        )


_ACTIVE_ENV: Tier2FaultEnv | None = None
_SESSION_REPORTER: BaselineReporter | None = None
"""The reporter of this session. It outlives `_ACTIVE_ENV`: the clean-up of the session can fail after that."""


def _extract_report_reason(rep: pytest.TestReport) -> str:
    if isinstance(rep.longrepr, tuple) and len(rep.longrepr) >= 3:
        return str(rep.longrepr[2])
    if rep.longrepr:
        lines = str(rep.longrepr).splitlines()
        return lines[-1] if lines else 'failure'
    return 'skipped' if rep.skipped else 'failure'


def record_pytest_outcome(
    env: Tier2FaultEnv,
    *,
    row_id: str,
    item_name: str,
    when: str,
    failed: bool,
    skipped: bool,
    reason: str,
    duration_s: float,
) -> None:
    if env.reporter.has_row(row_id):
        return
    if skipped and when in ('setup', 'call'):
        env.record_not_exercised(
            row=row_id,
            fault=item_name,
            invariant='Row skipped before exercising fault',
            clients='Python',
            precondition='Host requirements met',
            reason=f'NOT_EXERCISED (skipped during {when}): {reason[:HOOK_REASON_MAX_CHARS]}',
            duration_s=duration_s,
        )
        return
    if not failed or when not in ('setup', 'call'):
        return

    env.capture_logs(row_id)
    if when == 'call' and env.fault_injected:
        label = env.fault_injection_label or item_name
        # Never emit a proof-less RED from an unhandled post-injection exception; record INCONCLUSIVE with cause.
        env.reporter.record(
            RowRecord(
                row=row_id,
                fault=label,
                invariant='Unhandled post-injection failure (no product-defect proof recorded)',
                clients='Python',
                precondition='Fault injection began; test exited abnormally before verdict decision',
                verdict=Verdict.INCONCLUSIVE,
                calibrated=False,
                summary=f'INCONCLUSIVE (unhandled post-fault exception in {label}): {reason[:HOOK_REASON_MAX_CHARS]}',
                duration_s=round(duration_s, 2),
                invariants_ok=False,
                fault_proof=None,
                invariant_violations=[f'UNHANDLED POST-FAULT EXCEPTION: {reason[:HOOK_REASON_MAX_CHARS]}'],
            ),
        )
    else:
        env.reporter.record(
            RowRecord(
                row=row_id,
                fault=item_name,
                invariant='Fault injection did not start (pre-injection setup failure)',
                clients='Python',
                precondition='Harness setup succeeded before fault injection',
                verdict=Verdict.SETUP_FAILED,
                calibrated=False,
                summary=f'SETUP_FAILED ({when}, pre-fault): {reason[:HOOK_REASON_MAX_CHARS]}',
                duration_s=round(duration_s, 2),
                invariants_ok=False,
                invariant_violations=[f'SETUP_FAILED during {when} (pre-fault)'],
            ),
        )


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[Any]) -> Any:
    outcome = yield
    rep = outcome.get_result()
    row_ids = [str(marker.args[0]) for marker in item.iter_markers('fault_row') if marker.args]
    if rep.failed and _SESSION_REPORTER is not None:
        for row_id in row_ids:
            _SESSION_REPORTER.record_failed_test(
                FailedRowTest(row=row_id, phase=rep.when, reason=_extract_report_reason(rep)[:HOOK_REASON_MAX_CHARS]),
            )
    if rep.when not in ('setup', 'call') or not (rep.failed or rep.skipped):
        return
    env = _ACTIVE_ENV
    if env is None:
        return
    for row_id in row_ids:
        record_pytest_outcome(
            env,
            row_id=row_id,
            item_name=item.name,
            when=rep.when,
            failed=bool(rep.failed),
            skipped=bool(rep.skipped),
            reason=_extract_report_reason(rep),
            duration_s=float(getattr(rep, 'duration', 0.0)),
        )


def teardown_tier2_session(env: Tier2FaultEnv) -> list[str]:
    """Stop services, restore/verify proxies back to primary, flush reports, and return any cleanup errors."""
    errors: list[str] = []
    for svc in ('worker', 'reaper'):
        try:
            env.docker.ensure_stopped(svc)
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            errors.append(f'session stop {svc}: {type(exc).__name__}: {exc}')
    try:
        env.reset_toxiproxy_fresh()
        if not env.repoint_all_to_primary():
            errors.append('session repoint_all_to_primary: Toxiproxy read-back mismatch')
    except CLEANUP_OPERATIONAL_ERRORS as exc:
        errors.append(f'session repoint_all_to_primary: {type(exc).__name__}: {exc}')
    env.teardown_errors.extend(errors)
    env.reporter.flush()
    return errors


@pytest_asyncio.fixture(scope='session', loop_scope='session')
async def tier2_env() -> AsyncGenerator[Tier2FaultEnv, None]:
    primary_direct_db_url = os.environ['FAULT_PRIMARY_DIRECT_DB_URL']
    standby_direct_db_url = os.environ['FAULT_STANDBY_DIRECT_DB_URL']
    producer_proxy_db_url = os.environ['FAULT_PRODUCER_PROXY_DB_URL']
    toxiproxy_url = os.environ.get('FAULT_TOXIPROXY_URL', 'http://toxiproxy:8474')
    worker_metrics_url = os.environ.get('FAULT_WORKER_METRICS_URL', 'http://worker:9100')
    reaper_metrics_url = os.environ.get('FAULT_REAPER_METRICS_URL', 'http://reaper:9100')
    shared_dir = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
    report_dir = Path(os.environ.get('FAULT_REPORT_DIR', '/fault-out'))
    assert_all_green = os.environ.get('FAULT_ASSERT_ALL_GREEN', '0') == '1'

    timing = load_profile_timing()
    docker = DockerCtl()
    toxiproxy = ToxiproxyClient(toxiproxy_url)
    reporter = BaselineReporter(
        out_dir=report_dir,
        profile=timing.name,
        liveness_bounds_note=timing.liveness_bounds_note(),
        report_title=TIER2_REPORT_TITLE,
    )
    global _ACTIVE_ENV, _SESSION_REPORTER
    _SESSION_REPORTER = reporter

    toxiproxy.wait_ready(timeout_s=TOXIPROXY_READY_TIMEOUT_S)
    wait_postgres(primary_direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    set_current_database_idle_timeout(primary_direct_db_url)
    wait_postgres(standby_direct_db_url, timeout_s=STANDBY_READY_TIMEOUT_S)
    wait_sync_standby_ready(
        primary_direct_db_url,
        standby_app_name=SYNC_STANDBY_APP_NAME,
        timeout_s=SYNC_READY_TIMEOUT_S,
    )

    check_report = perennial.check(instance.definitions)
    if not isinstance(check_report, perennial.Ok):
        raise RuntimeError(f'App failed static check: {check_report}')

    env = Tier2FaultEnv(
        docker=docker,
        toxiproxy=toxiproxy,
        primary_direct_db_url=primary_direct_db_url,
        standby_direct_db_url=standby_direct_db_url,
        active_direct_db_url=primary_direct_db_url,
        producer_proxy_db_url=producer_proxy_db_url,
        timing=timing,
        reporter=reporter,
        shared_dir=shared_dir,
        assert_all_green=assert_all_green,
        worker_metrics_url=worker_metrics_url,
        reaper_metrics_url=reaper_metrics_url,
    )
    await env.install_schema_fresh()
    _ACTIVE_ENV = env
    try:
        yield env
    finally:
        _ACTIVE_ENV = None
        session_errors = teardown_tier2_session(env)
        if session_errors:
            raise RuntimeError(f'Tier 2 session teardown cleanup errors: {session_errors}')


@pytest_asyncio.fixture(autouse=True, loop_scope='session')
async def reset_between_tier2_tests(tier2_env: Tier2FaultEnv) -> AsyncGenerator[None, None]:
    """Ensure every Tier 2 test starts on a fresh timeline-1 primary with a streaming sync standby."""
    tier2_env.reset_fault_state()
    for svc in ('worker', 'reaper'):
        tier2_env.docker.ensure_stopped(svc)

    if tier2_env.shared_dir.exists():
        for entry in tier2_env.shared_dir.iterdir():
            if entry.name in (REINIT_PRIMARY_MARKER, REINIT_STANDBY_MARKER):
                continue
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                try:
                    entry.unlink()
                except OSError:
                    pass

    if tier2_env.cluster_needs_reinit:
        await tier2_env.reset_replication_cluster()
    else:
        if not tier2_env.repoint_all_to_primary():
            raise RuntimeError('Toxiproxy read-back failed after repointing all proxies to primary')
        tier2_env.active_direct_db_url = tier2_env.primary_direct_db_url
        wait_sync_standby_ready(
            tier2_env.primary_direct_db_url,
            standby_app_name=SYNC_STANDBY_APP_NAME,
            timeout_s=SYNC_READY_TIMEOUT_S,
        )

    yield

    post_errors: list[str] = []
    for svc in ('worker', 'reaper'):
        try:
            tier2_env.docker.ensure_stopped(svc)
        except CLEANUP_OPERATIONAL_ERRORS as exc:
            post_errors.append(f'reset stop {svc}: {type(exc).__name__}: {exc}')
    tier2_env.cluster_needs_reinit = True
    if post_errors:
        tier2_env.teardown_errors.extend(post_errors)
        raise RuntimeError(f'Tier 2 per-test teardown cleanup errors: {post_errors}')
