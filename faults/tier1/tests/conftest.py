"""Pytest fixtures and shared lifecycle orchestration for the Tier 1 fault suite."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncGenerator

import pytest
import pytest_asyncio

from horsies import Succeeded, is_ok

from faults.tier1.app import instance
from faults.tier1.app.config import ProfileTiming, load_profile_timing
from faults.tier1.harness.db import (
    ensure_external_tables,
    truncate_all,
    wait_for_app_connection,
    wait_for_worker_hostname_in_states,
    wait_postgres,
)
from faults.tier1.harness.docker_ctl import DockerCtl
from faults.tier1.harness.invariants import InvariantReport, check_all_invariants
from faults.tier1.harness.report import BaselineReporter, RowRecord
from faults.tier1.harness.toxiproxy import ToxiproxyClient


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
    fault_injected: bool = False
    fault_injection_label: str = ''

    def mark_fault_injected(self, label: str = '') -> None:
        """Mark that the test has entered fault injection (post-injection errors -> RED)."""
        self.fault_injected = True
        if label:
            self.fault_injection_label = label

    def reset_fault_state(self) -> None:
        self.fault_injected = False
        self.fault_injection_label = ''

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
        timeout_s: float = 30.0,
        poll_s: float = 0.05,
    ) -> dict[str, Any]:
        path = self.marker_path(run_id, filename)
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if path.exists():
                return json.loads(path.read_text(encoding='utf-8'))
            time.sleep(poll_s)
        raise TimeoutError(f'Marker {path} did not appear within {timeout_s}s')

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
        timeout_s: float = 30.0,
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
            f'within {timeout_s}s'
        )

    async def wait_healthcheck(self, *, timeout_s: float = 45.0) -> str:
        """Send ``fault_healthcheck`` and wait until a live worker completes it."""
        deadline = time.monotonic() + timeout_s
        last_err: object = None
        while time.monotonic() < deadline:
            sent = await instance.fault_healthcheck.send_async()
            if not is_ok(sent):
                last_err = sent.err_value
                await asyncio.sleep(0.5)
                continue
            handle = sent.ok_value
            remaining_ms = max(1_000, int((deadline - time.monotonic()) * 1000))
            read = await handle.get_async(wait_ms=min(5_000, remaining_ms))
            if is_ok(read) and isinstance(read.ok_value, Succeeded):
                return str(handle.task_id)
            last_err = read
            await asyncio.sleep(0.5)
        raise TimeoutError(f'Worker did not complete healthcheck within {timeout_s}s: {last_err}')

    def _wait_service_connected(
        self,
        service: str,
        *,
        application_name: str,
        since_epoch: float | None = None,
        timeout_s: float = 30.0,
    ) -> list[int]:
        """Wait for ``service`` to connect to Postgres, failing fast if the container exits."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            state = self.docker.inspect(service)
            if not state.running:
                logs = self.docker.logs(service, tail=120)
                raise RuntimeError(
                    f'Container {service!r} exited early with code {state.exit_code} '
                    f'before connecting with application_name={application_name!r}:\n{logs}'
                )
            try:
                return wait_for_app_connection(
                    self.direct_db_url,
                    application_name=application_name,
                    since_epoch=since_epoch,
                    timeout_s=1.0,
                )
            except RuntimeError:
                pass
        logs = self.docker.logs(service, tail=120)
        raise RuntimeError(
            f'No PostgreSQL connection with application_name={application_name!r} '
            f'from {service!r} within {timeout_s}s.\nRecent {service} logs:\n{logs}'
        )

    async def start_worker_ready(self) -> None:
        """Start ``worker`` fresh (with ``reaper`` stopped) and prove readiness."""
        self.docker.ensure_stopped('reaper')
        self.toxiproxy.reset_all()
        wait_postgres(self.direct_db_url)
        since_epoch = time.time() - 1.0
        self.docker.ensure_running_fresh('worker')
        self._wait_service_connected(
            'worker',
            application_name='fault_worker',
            since_epoch=since_epoch,
            timeout_s=30.0,
        )
        self._wait_service_connected(
            'worker',
            application_name='fault_worker_session',
            since_epoch=since_epoch,
            timeout_s=30.0,
        )
        await self.wait_healthcheck(timeout_s=45.0)

    def start_reaper_ready(self) -> str:
        """Start ``reaper`` fresh and wait until it connects and publishes state."""
        since_epoch = time.time() - 1.0
        self.docker.ensure_running_fresh('reaper')
        reaper_state = self.docker.inspect('reaper')
        self._wait_service_connected(
            'reaper',
            application_name='fault_reaper',
            since_epoch=since_epoch,
            timeout_s=30.0,
        )
        self._wait_service_connected(
            'reaper',
            application_name='fault_reaper_session',
            since_epoch=since_epoch,
            timeout_s=30.0,
        )
        return wait_for_worker_hostname_in_states(
            self.direct_db_url,
            hostname=reaper_state.hostname,
            since_epoch=since_epoch,
            timeout_s=max(35.0, self.timing.worker_state_snapshot_interval_ms / 1000.0 + 15.0),
        )

    def capture_logs(self, row_id: str) -> None:
        for svc in ('worker', 'reaper'):
            try:
                text = self.docker.logs(svc, tail=400)
            except Exception as exc:
                text = f'<log capture error for {svc}: {exc}>'
            self.reporter.write_log(f'{row_id.lower()}_{svc}.log', text)

    def verify_and_record(
        self,
        record: RowRecord,
        *,
        expected_task_ids: list[str] | None = None,
        expected_workflow_ids: list[str] | None = None,
        reaper_settle_s: float = 0.0,
    ) -> InvariantReport:
        """Run shared SQL invariants, record baseline entry, and enforce gates."""
        inv = check_all_invariants(
            self.direct_db_url,
            expected_task_ids=expected_task_ids,
            expected_workflow_ids=expected_workflow_ids,
            reaper_settle_s=reaper_settle_s,
        )
        record.invariants_ok = inv.ok
        record.invariant_violations = list(inv.violations)
        if not inv.ok:
            record.verdict = 'RED'
            record.summary = f'{record.summary} | INVARIANT VIOLATIONS: {"; ".join(inv.violations)}'

        self.capture_logs(record.row)
        self.reporter.record(record)

        assert inv.ok, f'{record.row} violated shared invariants: {inv.violations}'
        if self.assert_all_green:
            assert record.verdict == 'GREEN', (
                f'{record.row} verdict is {record.verdict} under FAULT_ASSERT_ALL_GREEN=1: '
                f'{record.summary}'
            )
        return inv


_ACTIVE_ENV: FaultEnv | None = None


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[Any]) -> Any:
    """Record SETUP_FAILED pre-injection and RED for uncaught post-injection failures."""
    outcome = yield
    rep = outcome.get_result()
    if not rep.failed or rep.when not in ('setup', 'call'):
        return
    env = _ACTIVE_ENV
    if env is None:
        return
    marker = item.get_closest_marker('fault_row')
    if marker is None or not marker.args:
        return
    row_id = str(marker.args[0])
    if env.reporter.has_row(row_id):
        return
    env.capture_logs(row_id)
    reason = str(rep.longrepr).splitlines()[-1] if rep.longrepr else 'failure'
    if rep.when == 'call' and env.fault_injected:
        label = env.fault_injection_label or item.name
        env.reporter.record(
            RowRecord(
                row=row_id,
                fault=label,
                invariant='Post-fault recovery / completion check failed',
                clients='Python',
                precondition='Fault injected successfully; product recovery failed',
                verdict='RED',
                calibrated=False,
                summary=f'POST-FAULT FAILURE ({label}): {reason[:240]}',
                duration_s=round(float(getattr(rep, 'duration', 0.0)), 2),
                invariants_ok=False,
                invariant_violations=[f'POST-FAULT FAILURE: {reason[:240]}'],
            )
        )
    else:
        env.reporter.record(
            RowRecord(
                row=row_id,
                fault=item.name,
                invariant='Fault injection did not start (pre-injection setup failure)',
                clients='Python',
                precondition='Harness setup succeeded before fault injection',
                verdict='SETUP_FAILED',
                calibrated=False,
                summary=f'SETUP_FAILED ({rep.when}, pre-fault): {reason[:240]}',
                duration_s=round(float(getattr(rep, 'duration', 0.0)), 2),
                invariants_ok=False,
                invariant_violations=[f'SETUP_FAILED during {rep.when} (pre-fault)'],
            )
        )


@pytest_asyncio.fixture(scope='session', loop_scope='session')
async def fault_env() -> AsyncGenerator[FaultEnv, None]:
    direct_db_url = os.environ['FAULT_DIRECT_DB_URL']
    producer_proxy_db_url = os.environ['FAULT_PRODUCER_PROXY_DB_URL']
    toxiproxy_url = os.environ.get('FAULT_TOXIPROXY_URL', 'http://toxiproxy:8474')
    shared_dir = Path(os.environ.get('FAULT_SHARED_DIR', '/fault-shared'))
    report_dir = Path(os.environ.get('FAULT_REPORT_DIR', '/fault-out'))
    assert_all_green = os.environ.get('FAULT_ASSERT_ALL_GREEN', '0') == '1'

    timing = load_profile_timing()
    docker = DockerCtl()
    toxiproxy = ToxiproxyClient(toxiproxy_url)
    reporter = BaselineReporter(out_dir=report_dir, profile=timing.name)

    wait_postgres(direct_db_url, timeout_s=45.0)
    toxiproxy.wait_ready(timeout_s=30.0)
    toxiproxy.reset_all()
    toxiproxy.ensure_proxy('worker-pg', listen='0.0.0.0:15432', upstream='postgres:5432')
    toxiproxy.ensure_proxy('producer-pg', listen='0.0.0.0:15433', upstream='postgres:5432')
    toxiproxy.ensure_proxy('worker-session-pg', listen='0.0.0.0:15434', upstream='postgres:5432')

    check_report = instance.app.check(live=False)
    assert not check_report.refusals, (
        f'App failed static check(live=False):\n{check_report.format_diagnostic()}'
    )

    broker = instance.app.get_broker()
    schema = await broker.ensure_schema_initialized()
    assert is_ok(schema), f'Failed to initialize Horsies schema: {schema}'
    ensure_external_tables(direct_db_url)

    global _ACTIVE_ENV
    env = FaultEnv(
        docker=docker,
        toxiproxy=toxiproxy,
        direct_db_url=direct_db_url,
        producer_proxy_db_url=producer_proxy_db_url,
        timing=timing,
        reporter=reporter,
        shared_dir=shared_dir,
        assert_all_green=assert_all_green,
    )
    _ACTIVE_ENV = env
    try:
        yield env
    finally:
        _ACTIVE_ENV = None
        for svc in ('worker', 'reaper'):
            try:
                docker.ensure_stopped(svc)
            except Exception:
                pass
        try:
            toxiproxy.reset_all()
        except Exception:
            pass
        try:
            await broker.close_async()
        except Exception:
            pass
        reporter.flush()


@pytest_asyncio.fixture(autouse=True, loop_scope='session')
async def reset_between_tests(fault_env: FaultEnv) -> AsyncGenerator[None, None]:
    """Ensure clean containers, Toxiproxy, database, and marker volume around each test."""
    fault_env.reset_fault_state()
    fault_env.toxiproxy.reset_all()
    fault_env.docker.ensure_stopped('worker')
    fault_env.docker.ensure_stopped('reaper')
    wait_postgres(fault_env.direct_db_url, timeout_s=45.0)
    truncate_all(fault_env.direct_db_url)
    if fault_env.shared_dir.exists():
        for child in fault_env.shared_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink()
                except OSError:
                    pass
    try:
        yield
    finally:
        fault_env.toxiproxy.reset_all()
        for svc in ('worker', 'reaper'):
            try:
                state = fault_env.docker.inspect(svc)
                if state.paused:
                    fault_env.docker.unpause(svc)
            except Exception:
                pass
        fault_env.docker.ensure_stopped('worker')
        fault_env.docker.ensure_stopped('reaper')
        wait_postgres(fault_env.direct_db_url, timeout_s=45.0)
        fault_env.reset_fault_state()
