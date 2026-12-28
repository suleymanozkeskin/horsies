"""Pytest fixtures and shared lifecycle orchestration for the Tier 1 fault suite."""

from __future__ import annotations

import asyncio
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

import pytest
import pytest_asyncio

import perennial

from faults.tier1.app import instance
from faults.tier1.app.config import (
    DEFAULT_DB_URL,
    ProfileTiming,
    load_profile_timing,
    resolve_effective_session_url,
    validate_session_url_for_profile,
)
from faults.tier1.harness.db import (
    HogBackendsCleanupError,
    ServerKeepaliveResetError,
    ensure_external_tables,
    ensure_hog_backends_cleared,
    read_attempt_records,
    reset_server_tcp_keepalives,
    set_current_database_idle_timeout,
    truncate_all,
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
    check_worker_exits,
)
from faults.tier1.harness.public_api import wait_worker_state_published
from faults.tier1.harness.report import (
    PROOF_REQUIRED_VERDICTS,
    BaselineReporter,
    FailedRowTest,
    RowRecord,
    Verdict,
)
from faults.tier1.harness.toxiproxy import ToxiproxyClient

HEALTHCHECK_SLICE_MS: Final = 5_000
HEALTHCHECK_MIN_SLICE_MS: Final = 1_000
HEALTHCHECK_RETRY_SLEEP_S: Final = 0.5
SERVICE_CONNECT_SLICE_S: Final = 1.0
DEFAULT_KILL_EXIT_TIMEOUT_S: Final = 15.0
DEFAULT_MARKER_TIMEOUT_S: Final = 30.0
DEFAULT_JSONL_TIMEOUT_S: Final = 30.0
DEFAULT_HEALTHCHECK_TIMEOUT_S: Final = 45.0
DEFAULT_SERVICE_CONNECT_TIMEOUT_S: Final = 30.0
REAPER_READY_MIN_TIMEOUT_S: Final = 35.0
REAPER_READY_MARGIN_S: Final = 15.0
POSTGRES_READY_TIMEOUT_S: Final = 45.0
TOXIPROXY_READY_TIMEOUT_S: Final = 30.0
READY_CLOCK_SKEW_S: Final = 1.0
# Engine tuning: the lines of each container log that a row keeps. An outage fills a log with refused connections, and
# a short tail then loses the first events. More lines make a larger artifact; no verdict reads them.
DIAGNOSTIC_LOG_TAIL_LINES: Final = 20_000
SETUP_LOG_TAIL_LINES: Final = 120
HOOK_REASON_MAX_CHARS: Final = 240
OPTIONAL_CLIENT_SERVICES: Final[tuple[str, ...]] = (
    'worker-direct',
    'worker-oom',
    'client-direct',
    'worker-rust',
    'reaper-rust',
    'client-rust',
    'worker-ts',
    'reaper-ts',
    'client-ts',
    'web-python',
    'metrics-python',
    'web-rust',
    'metrics-rust',
    'web-ts',
    'metrics-ts',
)
DIRECT_NETWORK_SERVICES: Final[tuple[str, ...]] = (
    'worker-direct',
    'client-direct',
)


class DirectNetworkCleanupError(RuntimeError):
    """Raised when reconnecting detached direct-network services fails."""


def _ensure_direct_services_connected(docker: DockerCtl, *, phase: str) -> None:
    """Reconnect any detached direct-network containers; fail closed with cause."""
    errors: list[tuple[str, Exception]] = []
    for svc in DIRECT_NETWORK_SERVICES:
        try:
            if docker.has_service(svc):
                docker.ensure_connected_to_network(svc)
        except Exception as exc:
            errors.append((svc, exc))
    if errors:
        first_svc, first_exc = errors[0]
        summary = '; '.join(f'{svc}: {exc}' for svc, exc in errors)
        raise DirectNetworkCleanupError(
            f'Failed to reconnect direct-network services during {phase} '
            f'(first={first_svc!r}): {summary}',
        ) from first_exc


def _stop_optional_client_services(docker: DockerCtl) -> None:
    """Stop optional multi-client / direct containers when present in the Compose project."""
    for svc in OPTIONAL_CLIENT_SERVICES:
        try:
            if docker.has_service(svc):
                docker.ensure_stopped(svc)
        except Exception:
            pass


class PostgresUnpauseError(RuntimeError):
    """Raised when inspecting or unpausing the ``postgres`` container fails."""


class WorkerCpuResetError(RuntimeError):
    """Raised when resetting the ``worker`` container CPU quota fails."""


def _ensure_worker_cpu_unlimited(docker: DockerCtl, *, phase: str) -> None:
    """Reset ``worker`` container CPU quota to unlimited if active; fail closed with cause."""
    found_quota: int | None = None
    try:
        quota = docker.inspect_cpu_quota('worker')
        found_quota = quota.cpu_quota
        if quota.cpu_quota > 0:
            after = docker.reset_cpu_quota('worker')
            if after.cpu_quota > 0:
                raise RuntimeError(
                    f'CpuQuota remained {after.cpu_quota} after reset (found {found_quota})',
                )
    except Exception as exc:
        found_part = f' (found CpuQuota={found_quota})' if found_quota is not None else ''
        raise WorkerCpuResetError(
            f"Failed to reset container 'worker' CPU quota during {phase}{found_part}: {exc}",
        ) from exc


def _ensure_postgres_unpaused(docker: DockerCtl, *, phase: str) -> None:
    """Ensure ``postgres`` is not paused; fail closed with subject and cause."""
    try:
        state = docker.inspect('postgres')
        if state.paused:
            docker.unpause('postgres')
    except Exception as exc:
        raise PostgresUnpauseError(
            f"Failed to ensure container 'postgres' is unpaused during {phase}: {exc}",
        ) from exc


@dataclass
class FaultEnv:
    docker: DockerCtl
    toxiproxy: ToxiproxyClient
    direct_db_url: str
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

    def mark_fault_injected(self, label: str = '') -> None:
        """Mark that fault injection has completed (post-injection errors -> RED).

        Always call strictly *after* the fault injection API call returns so
        injection-tool errors stay ``SETUP_FAILED`` rather than product ``RED``.
        """
        self.fault_injected = True
        if label:
            self.fault_injection_label = label

    def clear_fault_injected(self) -> None:
        """Clear the active fault-injected flag before a later subcase's setup."""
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
        """Record a container exit once per ``(service, finished_at)`` for invariant 5."""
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
        """Stop ``service`` while recording its exit code (whether already exited or stopped now)."""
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

    def kill_service(
        self,
        service: str,
        *,
        signal_name: str = 'SIGKILL',
        timeout_s: float = DEFAULT_KILL_EXIT_TIMEOUT_S,
    ) -> ContainerState:
        """Send ``signal_name`` to ``service`` (must be running), wait for exit, and record it."""
        self.docker.kill(service, signal_name=signal_name, allow_not_running=False)
        exit_state = self.docker.wait_exit(service, timeout_s=timeout_s)
        if exit_state is None:
            raise TimeoutError(
                f'Service {service!r} did not exit within {timeout_s}s after {signal_name}',
            )
        expectation = (
            ExitExpectation.INJECTED_SIGKILL
            if signal_name == 'SIGKILL'
            else ExitExpectation.CLEAN_STOP
        )
        self.record_worker_exit(service, exit_state, expectation=expectation)
        return exit_state

    def register_keyed_send(
        self,
        key_label: str,
        task_ids: Sequence[str],
        *,
        replay_probe: Callable[[], Awaitable[str]] | None = None,
    ) -> None:
        """Register observed task IDs and optional public replay probe for invariant 6."""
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
        d = self.shared_dir / run_id
        d.mkdir(parents=True, exist_ok=True)
        tmp = d / f'.{gate_name}.tmp'
        tmp.write_text('go', encoding='utf-8')
        os.replace(tmp, d / gate_name)

    def wait_marker(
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
            time.sleep(poll_s)
        raise TimeoutError(f'Marker {path} did not appear within {timeout_s}s')

    def wait_all_markers(
        self,
        run_id: str,
        filenames: Sequence[str],
        *,
        timeout_s: float = DEFAULT_MARKER_TIMEOUT_S,
        poll_s: float = 0.05,
    ) -> dict[str, dict[str, Any]]:
        """Wait until every marker in ``filenames`` exists under ``run_id``."""
        found: dict[str, dict[str, Any]] = {}
        remaining = list(filenames)
        deadline = time.monotonic() + timeout_s
        while remaining and time.monotonic() < deadline:
            still_waiting: list[str] = []
            for name in remaining:
                path = self.marker_path(run_id, name)
                if path.exists():
                    found[name] = json.loads(path.read_text(encoding='utf-8'))
                else:
                    still_waiting.append(name)
            remaining = still_waiting
            if remaining:
                time.sleep(poll_s)
        if remaining:
            raise TimeoutError(
                f'Markers under {self.shared_dir / run_id} missing after {timeout_s}s: '
                f'{len(remaining)}/{len(filenames)} (sample={remaining[:5]})',
            )
        return found

    def read_marker_if_exists(self, run_id: str, filename: str) -> dict[str, Any] | None:
        path = self.marker_path(run_id, filename)
        if not path.exists():
            return None
        return json.loads(path.read_text(encoding='utf-8'))

    def read_jsonl(self, run_id: str, filename: str) -> list[dict[str, Any]]:
        path = self.marker_path(run_id, filename)
        if not path.exists():
            return []
        lines: list[dict[str, Any]] = []
        for raw in path.read_text(encoding='utf-8').splitlines():
            raw = raw.strip()
            if not raw:
                continue
            try:
                lines.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
        return lines

    def wait_jsonl_count(
        self,
        run_id: str,
        filename: str,
        *,
        min_count: int,
        timeout_s: float = DEFAULT_JSONL_TIMEOUT_S,
        poll_s: float = 0.1,
    ) -> list[dict[str, Any]]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            rows = self.read_jsonl(run_id, filename)
            if len(rows) >= min_count:
                return rows
            time.sleep(poll_s)
        rows = self.read_jsonl(run_id, filename)
        raise TimeoutError(
            f'JSONL {run_id}/{filename} reached {len(rows)} rows (wanted >= {min_count}) '
            f'within {timeout_s}s',
        )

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
                from faults.tier1.harness.public_api import db_uuid_of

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
        """Wait for ``service`` to connect to Postgres, failing fast if the container exits."""
        target_db_url = db_url or self.direct_db_url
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

    def _wait_service_connected(
        self,
        service: str,
        *,
        application_name: str,
        since_epoch: float | None = None,
        timeout_s: float = DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
    ) -> list[int]:
        return self.wait_service_connected(
            service,
            application_name=application_name,
            since_epoch=since_epoch,
            timeout_s=timeout_s,
        )

    async def start_worker_ready(
        self,
        *,
        prior_worker_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> None:
        """Start ``worker`` fresh (with ``reaper`` stopped) and prove readiness."""
        self.stop_service_recorded(
            'reaper',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        self.stop_service_recorded(
            'worker',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=prior_worker_expectation,
        )
        self.toxiproxy.reset_all()
        _ensure_postgres_unpaused(self.docker, phase='start_worker_ready')
        wait_postgres(self.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
        since_epoch = time.time() - READY_CLOCK_SKEW_S
        self.docker.ensure_running_fresh('worker')
        self.started_services.add('worker')
        self._wait_service_connected(
            'worker',
            application_name='fault_worker',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        self._wait_service_connected(
            'worker',
            application_name='fault_worker_session',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        await self.wait_healthcheck(timeout_s=DEFAULT_HEALTHCHECK_TIMEOUT_S)

    async def start_reaper_ready(self) -> str:
        """Start ``reaper`` fresh and wait until it connects and publishes worker state."""
        self.stop_service_recorded(
            'reaper',
            running_expectation=ExitExpectation.CLEAN_STOP,
            spontaneous_expectation=ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        )
        since_epoch = time.time() - READY_CLOCK_SKEW_S
        since_utc = datetime.now(timezone.utc) - timedelta(seconds=READY_CLOCK_SKEW_S)
        self.docker.ensure_running_fresh('reaper')
        self.started_services.add('reaper')
        reaper_state = self.docker.inspect('reaper')
        self._wait_service_connected(
            'reaper',
            application_name='fault_reaper',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        self._wait_service_connected(
            'reaper',
            application_name='fault_reaper_session',
            since_epoch=since_epoch,
            timeout_s=DEFAULT_SERVICE_CONNECT_TIMEOUT_S,
        )
        reaper_timeout_s = max(
            REAPER_READY_MIN_TIMEOUT_S,
            self.timing.worker_state_snapshot_interval_ms / 1000.0 + REAPER_READY_MARGIN_S,
        )
        return await wait_worker_state_published(
            instance.app,
            hostname=reaper_state.hostname,
            since_utc=since_utc,
            timeout_s=reaper_timeout_s,
        )

    def capture_logs(self, row_id: str) -> None:
        """Save container logs as diagnostic artifacts only (never used for verdicts)."""
        services = list(dict.fromkeys(['worker', 'reaper', *sorted(self.started_services)]))
        for svc in services:
            try:
                text = self.docker.diagnostic_logs(svc, tail=DIAGNOSTIC_LOG_TAIL_LINES)
            except Exception as exc:
                text = f'<log capture error for {svc}: {exc}>'
            self.reporter.write_log(f'{row_id.lower()}_{svc}.log', text)

    def _collect_final_worker_exits(
        self,
        *,
        default_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> None:
        """Inspect started worker/reaper containers for any exit not yet recorded."""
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
        """Record a ``NOT_EXERCISED`` row explicitly (missing host requirement or unbuilt row)."""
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

    def record_setup_failed(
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
        """Record a ``SETUP_FAILED`` row explicitly when pre-fault setup fails."""
        self.capture_logs(row)
        self.reporter.record(
            RowRecord(
                row=row,
                fault=fault,
                invariant=invariant,
                clients=clients,
                precondition=precondition,
                verdict=Verdict.SETUP_FAILED,
                calibrated=False,
                summary=reason,
                duration_s=round(duration_s, 2),
                invariants_ok=False,
                invariant_violations=[f'SETUP_FAILED: {reason}'],
                metrics=metrics or {},
            ),
        )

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
        """Run all shared invariants, record the row verdict, and enforce gates."""
        return await self.verify_and_record_many(
            (record,),
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            reaper_settle_s=reaper_settle_s,
            final_exit_expectation=final_exit_expectation,
            extra_violations=extra_violations,
        )

    async def verify_and_record_many(
        self,
        records: Sequence[RowRecord],
        *,
        expected_task_ids: Sequence[str] | None = None,
        expected_workflow_ids: Sequence[str] | None = None,
        reaper_settle_s: float = 0.0,
        final_exit_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
        extra_violations: Sequence[str] = (),
    ) -> InvariantReport:
        """Run shared invariants once and record every independent row verdict before asserting."""
        if not records:
            raise ValueError('verify_and_record_many requires at least one RowRecord')
        self._collect_final_worker_exits(default_expectation=final_exit_expectation)
        try:
            inv = await check_all_invariants(
                instance.app,
                self.direct_db_url,
                expected_task_ids=expected_task_ids,
                expected_workflow_ids=expected_workflow_ids,
                worker_exits=self.worker_exits,
                keyed_send_checks=self.keyed_send_checks,
                reaper_settle_s=reaper_settle_s,
            )
        except HarnessCheckError as exc:
            self.capture_logs(records[0].row)
            for rec in records:
                rec.verdict = Verdict.SETUP_FAILED
                rec.invariants_ok = False
                rec.invariant_violations = [f'HARNESS CHECK ERROR: {exc}']
                rec.summary = f'{rec.summary} | HARNESS CHECK ERROR: {exc}'
                self.reporter.record(rec)
            raise

        if extra_violations:
            inv.violations.extend(extra_violations)

        if expected_task_ids:
            records[0].metrics['attempt_records'] = read_attempt_records(self.direct_db_url, expected_task_ids)
        self.record_with_invariants(records, inv)
        return inv

    async def record_client_with_invariants(
        self,
        record: RowRecord,
        *,
        violations: Sequence[str] = (),
        final_exit_expectation: ExitExpectation = ExitExpectation.CLEAN_OR_FAIL_CLOSED,
    ) -> InvariantReport:
        """Record a client-family row from its own database and worker-exit facts.

        The shared Python database is not queried: a batch can run a client row
        before any Python worker installed its schema.
        """
        self._collect_final_worker_exits(default_expectation=final_exit_expectation)
        inv = InvariantReport(
            checked_worker_exit_count=len(self.worker_exits),
            violations=[*violations, *check_worker_exits(self.worker_exits)],
        )
        self.record_each_with_invariants([(record, inv)])
        return inv

    def record_with_invariants(
        self,
        records: Sequence[RowRecord],
        inv: InvariantReport,
    ) -> None:
        """Record every row verdict against ``inv``, a shared invariant report that
        the caller ran (on the shared database, or on a row database of its own),
        then enforce the gates."""
        if not records:
            raise ValueError('record_with_invariants requires at least one RowRecord')
        self.record_each_with_invariants([(rec, inv) for rec in records])

    def record_each_with_invariants(
        self,
        pairs: Sequence[tuple[RowRecord, InvariantReport]],
    ) -> None:
        """Record each row verdict against its own invariant report (sub-cases
        whose invariants differ, so that one never colors another), then enforce
        the gates once every record is written."""
        if not pairs:
            raise ValueError('record_each_with_invariants requires at least one RowRecord')
        self.capture_logs(pairs[0][0].row)
        for rec, inv in pairs:
            rec.invariants_ok = inv.ok
            rec.invariant_violations = list(inv.violations)
            if not inv.ok:
                # Only downgrade to RED when the row's fault was proven; never
                # fabricate a fault_proof or force RED on INCONCLUSIVE / unproven runs.
                if rec.verdict in PROOF_REQUIRED_VERDICTS and (rec.fault_proof or '').strip():
                    rec.verdict = Verdict.RED
                rec.summary = f'{rec.summary} | INVARIANT VIOLATIONS: {"; ".join(inv.violations)}'
            self.reporter.record(rec)

        failed = [(rec.row, inv.violations) for rec, inv in pairs if not inv.ok]
        row_names = ', '.join(row for row, _violations in failed)
        assert not failed, f'{row_names} violated shared invariants: {failed}'
        records = [rec for rec, _inv in pairs]
        if self.assert_all_green:
            non_green = [rec for rec in records if rec.verdict is not Verdict.GREEN]
            assert not non_green, (
                'Non-GREEN verdicts under FAULT_ASSERT_ALL_GREEN=1: '
                + '; '.join(f'{rec.row}={rec.verdict.value} ({rec.summary})' for rec in non_green)
            )


_ACTIVE_ENV: FaultEnv | None = None
_SESSION_REPORTER: BaselineReporter | None = None
"""The reporter of this session. It outlives `_ACTIVE_ENV`: the clean-up of the session can fail after that."""


def record_pytest_outcome(
    env: FaultEnv,
    *,
    row_id: str,
    item_name: str,
    when: str,
    failed: bool,
    skipped: bool,
    reason: str,
    duration_s: float,
) -> None:
    """Record ``NOT_EXERCISED``, ``SETUP_FAILED``, or post-fault ``RED`` from pytest hook."""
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
        env.reporter.record(
            RowRecord(
                row=row_id,
                fault=label,
                invariant='Post-fault recovery / completion check failed',
                clients='Python',
                precondition='Fault injected successfully; product recovery failed',
                verdict=Verdict.RED,
                calibrated=False,
                summary=f'POST-FAULT FAILURE ({label}): {reason[:HOOK_REASON_MAX_CHARS]}',
                duration_s=round(duration_s, 2),
                invariants_ok=False,
                fault_proof=f'fault_injected:{label}',
                invariant_violations=[f'POST-FAULT FAILURE: {reason[:HOOK_REASON_MAX_CHARS]}'],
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


def _extract_report_reason(rep: pytest.TestReport) -> str:
    if isinstance(rep.longrepr, tuple) and len(rep.longrepr) >= 3:
        return str(rep.longrepr[2])
    if rep.longrepr:
        lines = str(rep.longrepr).splitlines()
        return lines[-1] if lines else 'failure'
    return 'skipped' if rep.skipped else 'failure'


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[Any]) -> Any:
    """Record NOT_EXERCISED on skip, SETUP_FAILED pre-injection, and RED post-injection; name each failed phase."""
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
    reason = _extract_report_reason(rep)
    duration_s = float(getattr(rep, 'duration', 0.0))
    for row_id in row_ids:
        record_pytest_outcome(
            env,
            row_id=row_id,
            item_name=item.name,
            when=rep.when,
            failed=bool(rep.failed),
            skipped=bool(rep.skipped),
            reason=reason,
            duration_s=duration_s,
        )


@pytest_asyncio.fixture(scope='session', loop_scope='session')
async def fault_env() -> AsyncGenerator[FaultEnv, None]:
    direct_db_url = os.environ['FAULT_DIRECT_DB_URL']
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
    )
    global _ACTIVE_ENV, _SESSION_REPORTER
    _SESSION_REPORTER = reporter

    _ensure_postgres_unpaused(docker, phase='session_setup')
    wait_postgres(direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    set_current_database_idle_timeout(direct_db_url)
    toxiproxy.wait_ready(timeout_s=TOXIPROXY_READY_TIMEOUT_S)
    toxiproxy.reset_all()
    toxiproxy.ensure_proxy('worker-pg', listen='0.0.0.0:15432', upstream='postgres:5432')
    toxiproxy.ensure_proxy('producer-pg', listen='0.0.0.0:15433', upstream='postgres:5432')
    toxiproxy.ensure_proxy('worker-session-pg', listen='0.0.0.0:15434', upstream='postgres:5432')
    toxiproxy.ensure_proxy('web-pg', listen='0.0.0.0:15435', upstream='postgres:5432')

    check_report = perennial.check(instance.definitions)
    assert isinstance(check_report, perennial.Ok), f'App failed static check: {check_report}'
    ensure_external_tables(direct_db_url)

    env = FaultEnv(
        docker=docker,
        toxiproxy=toxiproxy,
        direct_db_url=direct_db_url,
        producer_proxy_db_url=producer_proxy_db_url,
        timing=timing,
        reporter=reporter,
        shared_dir=shared_dir,
        assert_all_green=assert_all_green,
        worker_metrics_url=worker_metrics_url,
        reaper_metrics_url=reaper_metrics_url,
    )
    _ACTIVE_ENV = env
    try:
        yield env
    finally:
        _ACTIVE_ENV = None
        unpause_err: PostgresUnpauseError | None = None
        net_err: DirectNetworkCleanupError | None = None
        ka_err: ServerKeepaliveResetError | None = None
        try:
            _ensure_postgres_unpaused(docker, phase='session_teardown')
        except PostgresUnpauseError as exc:
            unpause_err = exc
        try:
            _ensure_direct_services_connected(docker, phase='session_teardown')
        except DirectNetworkCleanupError as exc:
            net_err = exc
        for svc in ('worker', 'reaper'):
            try:
                docker.ensure_stopped(svc)
            except Exception:
                pass
        _stop_optional_client_services(docker)
        try:
            reset_server_tcp_keepalives(direct_db_url)
        except ServerKeepaliveResetError as exc:
            ka_err = exc
        try:
            toxiproxy.reset_all()
        except Exception:
            pass
        reporter.flush()
        if unpause_err is not None:
            raise unpause_err
        if net_err is not None:
            raise net_err
        if ka_err is not None:
            raise ka_err


@pytest_asyncio.fixture(autouse=True, loop_scope='session')
async def reset_between_tests(fault_env: FaultEnv) -> AsyncGenerator[None, None]:
    """Ensure clean containers, Toxiproxy, database, and marker volume around each test."""
    fault_env.reset_fault_state()
    runner_session_url = resolve_effective_session_url(fault_env.timing)
    validate_session_url_for_profile(
        runner_session_url,
        fault_env.timing,
        source='runner session URL',
    )
    worker_env = fault_env.docker.container_env('worker')
    worker_session_url = resolve_effective_session_url(
        fault_env.timing,
        db_url=worker_env.get('FAULT_DB_URL', DEFAULT_DB_URL),
        session_db_url=worker_env.get('FAULT_SESSION_DB_URL', ''),
    )
    validate_session_url_for_profile(
        worker_session_url,
        fault_env.timing,
        source='worker session URL',
    )
    _ensure_postgres_unpaused(fault_env.docker, phase='test_setup')
    _ensure_direct_services_connected(fault_env.docker, phase='test_setup')
    _ensure_worker_cpu_unlimited(fault_env.docker, phase='test_setup')
    fault_env.toxiproxy.reset_all()
    fault_env.docker.ensure_stopped('worker')
    fault_env.docker.ensure_stopped('reaper')
    _stop_optional_client_services(fault_env.docker)
    wait_postgres(fault_env.direct_db_url, timeout_s=POSTGRES_READY_TIMEOUT_S)
    ensure_hog_backends_cleared(fault_env.direct_db_url, phase='test_setup')
    reset_server_tcp_keepalives(fault_env.direct_db_url)
    truncate_all(fault_env.direct_db_url)
    if fault_env.shared_dir.exists():
        for child in fault_env.shared_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
    try:
        yield
    finally:
        unpause_err: PostgresUnpauseError | None = None
        net_err: DirectNetworkCleanupError | None = None
        ka_err: ServerKeepaliveResetError | None = None
        try:
            _ensure_postgres_unpaused(fault_env.docker, phase='test_teardown')
        except PostgresUnpauseError as exc:
            unpause_err = exc
        try:
            _ensure_direct_services_connected(fault_env.docker, phase='test_teardown')
        except DirectNetworkCleanupError as exc:
            net_err = exc
        fault_env.toxiproxy.reset_all()
        cpu_reset_err: WorkerCpuResetError | None = None
        try:
            _ensure_worker_cpu_unlimited(fault_env.docker, phase='test_teardown')
        except WorkerCpuResetError as exc:
            cpu_reset_err = exc
        fault_env.docker.ensure_stopped('worker')
        fault_env.docker.ensure_stopped('reaper')
        _stop_optional_client_services(fault_env.docker)
        hog_cleanup_err: HogBackendsCleanupError | None = None
        try:
            ensure_hog_backends_cleared(fault_env.direct_db_url, phase='test_teardown')
        except HogBackendsCleanupError as exc:
            hog_cleanup_err = exc
        try:
            reset_server_tcp_keepalives(fault_env.direct_db_url)
        except ServerKeepaliveResetError as exc:
            ka_err = exc
        if unpause_err is not None:
            raise unpause_err
        if net_err is not None:
            raise net_err
        if cpu_reset_err is not None:
            raise cpu_reset_err
        if hog_cleanup_err is not None:
            raise hog_cleanup_err
        if ka_err is not None:
            raise ka_err
