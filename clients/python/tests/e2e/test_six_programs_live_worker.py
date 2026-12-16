"""Live-worker E2E tests: all six v9 standard programs, child-host runtime modes, hooks, cancel, CLI, and health."""

from __future__ import annotations

import asyncio
import contextlib
import os
import pathlib
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any

import psutil
import pytest

pytest.skip('v9 behaviour test: it asserts the v9 outcomes (Ok(Sent(...)), Refusal classes); its port to the v10 outcomes is the held old-test package', allow_module_level=True)


import horsies
from tests.e2e.worker_apps import (
    PROGRESS,
    REPAIR_DEFS,
    RUNTIME_MODES_DEFS,
    ctx_isolation_task,
    isolated_sleep_task,
    repair_live_flow,
    thread_gil_task,
)
from tests.v9_programs_support import install_all_fake_clients


_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]


@contextlib.asynccontextmanager
async def _running_worker(
    locator: str,
    db_url: str,
    *,
    extra_env: dict[str, str] | None = None,
) -> AsyncIterator[subprocess.Popen[str]]:
    """Launch a real `horsies.core.cli worker <locator>` subprocess and stop it cleanly on exit."""
    env = dict(os.environ)
    env['DATABASE_URL'] = db_url
    env['HORSIES_APP_LOCATOR'] = locator
    env['PYTHONPATH'] = str(_PY_ROOT)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    if extra_env:
        env.update(extra_env)

    proc = subprocess.Popen(
        [sys.executable, '-m', 'horsies.core.cli', 'worker', locator],
        cwd=str(_PY_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # Wait briefly and confirm the worker did not crash on boot.
        await asyncio.sleep(0.5)
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=5)
            raise AssertionError(f'worker exited early ({proc.returncode}): stdout={out!r} stderr={err!r}')
        yield proc
    finally:
        children: list[psutil.Process] = []
        with contextlib.suppress(psutil.NoSuchProcess):
            children = psutil.Process(proc.pid).children(recursive=True)
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        # Reap any unexpected lingering direct/recursive child PIDs we spawned, then assert clean shutdown.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            alive = [c for c in children if c.is_running() and c.status() != psutil.STATUS_ZOMBIE]
            if not alive:
                break
            await asyncio.sleep(0.1)
        still_alive = [c for c in children if c.is_running() and c.status() != psutil.STATUS_ZOMBIE]
        for child in still_alive:
            with contextlib.suppress(psutil.NoSuchProcess):
                child.kill()
        assert not still_alive, f'leaked worker child processes: {[c.pid for c in still_alive]}'


async def _wait_for_live_worker(app: horsies.AsyncHorsies, *, timeout_s: float = 15.0) -> None:
    """Wait until `app.ops.health()` reports at least one running worker connected to the database."""
    deadline = time.monotonic() + timeout_s
    last_err: object = None
    while time.monotonic() < deadline:
        res = await app.ops.health()
        if isinstance(res, horsies.Ok) and len(res.value.workers) >= 1:
            return
        last_err = res
        await asyncio.sleep(0.2)
    raise AssertionError(f'worker did not become visible in ops.health() within {timeout_s}s: {last_err}')


def _producer(defs: horsies.Definitions, db_url: str) -> horsies.AsyncHorsies:
    res = horsies.AsyncHorsies.create(defs, database=horsies.Database(url=db_url))
    assert isinstance(res, horsies.Ok), res
    return res.value


async def _send_ready(app: horsies.AsyncHorsies, task: Any, inp: Any, **kwargs: Any) -> Any:
    """Retry transient `ID_RANGE_NOT_OPEN` briefly while a fresh worker opens today's partition range."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.send(task, inp, **kwargs)
        if (
            isinstance(res, horsies.TransientError)
            and res.code is horsies.RefusalCode.ID_RANGE_NOT_OPEN
            and time.monotonic() < deadline
        ):
            await asyncio.sleep(0.2)
            continue
        return res


async def _start_ready(app: horsies.AsyncHorsies, wf: Any, inp: Any, **kwargs: Any) -> Any:
    """Retry transient `ID_RANGE_NOT_OPEN` briefly while a fresh worker opens today's partition range."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.start(wf, inp, **kwargs)
        if (
            isinstance(res, horsies.TransientError)
            and res.code is horsies.RefusalCode.ID_RANGE_NOT_OPEN
            and time.monotonic() < deadline
        ):
            await asyncio.sleep(0.2)
            continue
        return res


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_quick_start_and_keyed_send(db_url: str) -> None:
    """Programs 1 & 2 (`quick_start` and `keyed_send`) execute end-to-end on real live workers."""
    install_all_fake_clients(database_url=db_url)
    from quick_start.app import DEFINITIONS as QS_DEFS  # type: ignore[import-not-found]
    from quick_start.domain import WelcomeEmailInput  # type: ignore[import-not-found]
    from quick_start.tasks import send_welcome_email  # type: ignore[import-not-found]

    async with _running_worker('tests.e2e.worker_apps:quick_start_app', db_url):
        async with _producer(QS_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(
                app,
                send_welcome_email,
                WelcomeEmailInput(user_name='Grace Hopper', email='grace@example.test'),
            )
            assert isinstance(sent, horsies.Ok), sent
            out = await app.wait(sent.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, horsies.Ok), out
            assert 'grace@example.test' in out.value

    from keyed_send.app import DEFINITIONS as KS_DEFS  # type: ignore[import-not-found]
    from keyed_send.domain import ReportFormat, ReportInput  # type: ignore[import-not-found]
    from keyed_send.tasks import generate_report  # type: ignore[import-not-found]
    from tests.conftest import create_temp_database, drop_temp_database

    admin2, name2, url2 = create_temp_database()
    try:
        async with _running_worker('tests.e2e.worker_apps:keyed_send_app', url2):
            async with _producer(KS_DEFS, url2) as app:
                await _wait_for_live_worker(app)
                req = ReportInput(report_id='live-q4', report_format=ReportFormat.CSV)
                key = horsies.Once('live-report-q4', keep=timedelta(days=1))
                first = await _send_ready(app, generate_report, req, key=key)
                assert isinstance(first, horsies.Ok) and not first.value.replayed
                second = await _send_ready(app, generate_report, req, key=key)
                assert isinstance(second, horsies.Ok) and second.value.replayed
                assert second.value.run.id == first.value.run.id
                res = await app.wait(first.value.run, max_wait=timedelta(seconds=15))
                assert isinstance(res, horsies.Ok), res
                assert 'live-q4' in res.value.download_url
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_durable_order_and_operator_repair(
    db_url: str,
    tmp_path: pathlib.Path,
) -> None:
    """Programs 3 & 5 (`durable_order` and `operator_repair`) run on real live workers."""
    install_all_fake_clients(database_url=db_url)
    from durable_order.app import DEFINITIONS as DO_DEFS  # type: ignore[import-not-found]
    from durable_order.domain import OrderInput  # type: ignore[import-not-found]
    from durable_order.shared import PaymentConfirmed  # type: ignore[import-not-found]
    from durable_order.workflow import process_order  # type: ignore[import-not-found]

    # Program 3: live worker runs reserve_stock, receives PaymentConfirmed signal, and sends PaymentAck reply.
    async with _running_worker('tests.e2e.worker_apps:durable_order_app', db_url):
        async with _producer(DO_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            order = OrderInput(
                order_id='live-ord-1',
                sku='SKU-1',
                quantity=1,
                shipping_address='1 Main St',
                amount_cents=2_500,
            )
            started = await _start_ready(
                app,
                process_order,
                order,
                key=horsies.Once('live-order-1', keep=timedelta(days=1)),
            )
            assert isinstance(started, horsies.Ok), started
            wf_ref = started.value.run

            sig = await app.signal(
                wf_ref,
                PaymentConfirmed(payment_id='live-pay-1'),
                match_key='live-ord-1',
                dedup_key='live-pay-dedup-1',
            )
            assert isinstance(sig, horsies.Ok), sig
            ack = await app.wait_reply(sig.value, max_wait=timedelta(seconds=15))
            assert isinstance(ack, horsies.Ok), ack
            assert ack.value.order_id == 'live-ord-1'
            # Cancel before the 1-hour real wall-clock cool-off sleep.
            canceled = await app.cancel(
                wf_ref,
                running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS,
                reason='end live cool-off sleep',
            )
            assert isinstance(canceled, horsies.Ok), canceled

    # Program 5: quarantine on live worker v1 (buggy), deploy worker v2 (fixed), run operator_repair.main.repair_workflow.
    from operator_repair.domain import RepairAction  # type: ignore[import-not-found]
    from operator_repair.main import repair_workflow  # type: ignore[import-not-found]
    from tests.conftest import create_temp_database, drop_temp_database

    _ = tmp_path
    admin2, name2, url2 = create_temp_database()
    try:
        async with _producer(REPAIR_DEFS, url2) as app:
            async with _running_worker(
                'tests.e2e.worker_apps:repair_app',
                url2,
                extra_env={'HORSIES_REPAIR_FIXED': '0'},
            ):
                await _wait_for_live_worker(app)
                started2 = await _start_ready(app, repair_live_flow, 14)
                assert isinstance(started2, horsies.Ok), started2
                wf_ref2 = started2.value.run

                # Wait until live worker v1 quarantines the run.
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    st = await app.state(wf_ref2)
                    if isinstance(st, horsies.Ok) and st.value.state is horsies.WorkflowRunStateCode.QUARANTINED:
                        break
                    await asyncio.sleep(0.15)
                else:
                    raise AssertionError('repair_live_flow did not reach QUARANTINED on live worker')

            # Deploy fixed worker v2, then run the real v9 operator_repair program.
            async with _running_worker(
                'tests.e2e.worker_apps:repair_app',
                url2,
                extra_env={'HORSIES_REPAIR_FIXED': '1'},
            ):
                await _wait_for_live_worker(app)
                reports = await repair_workflow(app, 'repair_live_flow')
                assert len(reports) == 1
                assert reports[0].action is RepairAction.UNBLOCKED

                done = await app.wait(wf_ref2, max_wait=timedelta(seconds=15))
                assert isinstance(done, horsies.Ok) and done.value == 42
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_graph_fanout(db_url: str) -> None:
    """Programs 4 & 6 (`graph_fanout` and `acme-billing`) execute end-to-end on real live workers."""
    install_all_fake_clients(database_url=db_url)
    from graph_fanout.app import DEFINITIONS as GF_DEFS  # type: ignore[import-not-found]
    from graph_fanout.domain import BatchInput  # type: ignore[import-not-found]
    from graph_fanout.workflow import process_batch  # type: ignore[import-not-found]

    # Program 4: graph_fanout live worker.
    async with _running_worker('tests.e2e.worker_apps:graph_fanout_app', db_url):
        async with _producer(GF_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(
                app,
                process_batch,
                BatchInput(file_names=('a.csv', 'corrupt-b.csv', 'c.csv')),
            )
            assert isinstance(started, horsies.Ok), started
            res = await app.wait(started.value.run, max_wait=timedelta(seconds=20))
            assert isinstance(res, horsies.Ok), res
            assert res.value.good_files == 2
            assert res.value.corrupt_files == 1
            assert res.value.unfinished_files == 0

    # Program 6: acme-billing live worker (invoice_lifecycle approval + charge + end hook + nightly_reconcile graph).
    from billing.app import DEFINITIONS as AB_DEFS  # type: ignore[import-not-found]
    from billing.domain import InvoiceInput, ReconcileInput  # type: ignore[import-not-found]
    from billing.shared import FinanceApproval  # type: ignore[import-not-found]
    from billing.workflows.invoice_lifecycle import invoice_lifecycle  # type: ignore[import-not-found]
    from billing.workflows.nightly_reconcile import nightly_reconcile  # type: ignore[import-not-found]
    from tests.conftest import create_temp_database, drop_temp_database

    admin2, name2, url2 = create_temp_database()
    try:
        async with _running_worker('tests.e2e.worker_apps:acme_billing_app', url2):
            async with _producer(AB_DEFS, url2) as app:
                await _wait_for_live_worker(app)

                inv = InvoiceInput(
                    invoice_id='live-inv-500',
                    tenant_id='acme',
                    customer_id='cus_live',
                    customer_email='buyer@acme.test',
                    amount_cents=150_000,
                )
                s_inv = await _start_ready(app, invoice_lifecycle, inv)
                assert isinstance(s_inv, horsies.Ok), s_inv
                sig = await app.signal(
                    s_inv.value.run,
                    FinanceApproval(approved=True, reviewer='carol', note='live ok'),
                    match_key='live-inv-500',
                )
                assert isinstance(sig, horsies.Ok), sig
                ack = await app.wait_reply(sig.value, max_wait=timedelta(seconds=20))
                assert isinstance(ack, horsies.Ok) and ack.value.accepted
                receipt = await app.wait(s_inv.value.run, max_wait=timedelta(seconds=20))
                assert isinstance(receipt, horsies.Ok) and receipt.value.invoice_id == 'live-inv-500'

                s_rec = await _start_ready(
                    app,
                    nightly_reconcile,
                    ReconcileInput(tenant_id='acme', account_ids=('acc_1', 'acc_down_2', 'acc_3')),
                )
                assert isinstance(s_rec, horsies.Ok), s_rec
                rec_out = await app.wait(s_rec.value.run, max_wait=timedelta(seconds=20))
                assert isinstance(rec_out, horsies.Ok)
                assert rec_out.value.checked == 2
                assert rec_out.value.failed == 1
                assert rec_out.value.total_discrepancy_cents == 50
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_shared_async_and_contextvars(db_url: str) -> None:
    """`SHARED_ASYNC` runs concurrent seats in one child with zero `contextvars` leakage."""
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            tags = ('seat-a', 'seat-b', 'seat-c', 'seat-d')
            refs = []
            for tag in tags:
                sent = await _send_ready(app, ctx_isolation_task, tag)
                assert isinstance(sent, horsies.Ok), sent
                refs.append((tag, sent.value.run))

            results = await asyncio.gather(
                *(app.wait(ref, max_wait=timedelta(seconds=15)) for _, ref in refs)
            )
            pids = set()
            for (tag, _), res in zip(refs, results, strict=True):
                assert isinstance(res, horsies.Ok), res
                assert f'before=unset:after={tag}:att=1' in res.value
                pid_part = res.value.split(':', 1)[0]
                pids.add(pid_part)
            assert len(pids) == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_shared_thread_and_gil(db_url: str) -> None:
    """Proof 3b: `SHARED_THREAD` seats run concurrently in one child and release the GIL across core calls."""
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            s1 = await _send_ready(app, thread_gil_task, 't1')
            s2 = await _send_ready(app, thread_gil_task, 't2')
            assert isinstance(s1, horsies.Ok) and isinstance(s2, horsies.Ok)

            r1, r2 = await asyncio.gather(
                app.wait(s1.value.run, max_wait=timedelta(seconds=15)),
                app.wait(s2.value.run, max_wait=timedelta(seconds=15)),
            )
            assert isinstance(r1, horsies.Ok) and isinstance(r2, horsies.Ok)
            d1: dict[str, Any] = r1.value
            d2: dict[str, Any] = r2.value
            assert d1['pid'] == d2['pid']
            # Overlap proof: both threads ran concurrently inside the same child process.
            overlap = min(float(d1['end']), float(d2['end'])) - max(float(d1['start']), float(d2['start']))
            assert overlap > 0.05, f'expected concurrent overlap across SHARED_THREAD seats, got {d1} vs {d2}'

            pub1 = await app.published(s1.value.run, PROGRESS)
            assert isinstance(pub1, horsies.Ok) and pub1.value == 100


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_cancel_and_isolated_stop(db_url: str, tmp_path: pathlib.Path) -> None:
    """`ISOLATED` child runs a long task and stops cleanly when `app.cancel(..., INCLUDING_RUNNING)` arrives."""
    marker = tmp_path / 'isolated_started.txt'
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, isolated_sleep_task, str(marker))
            assert isinstance(sent, horsies.Ok), sent

            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not marker.exists():
                await asyncio.sleep(0.05)
            assert marker.exists(), 'isolated_sleep_task did not start within 15s'

            cmd = await app.cancel(
                sent.value.run,
                scope=horsies.CancelScope.STOP_IF_RUNNING,
                reason='e2e isolated cancel',
            )
            assert isinstance(cmd, horsies.Ok), cmd

            ended = await app.wait(sent.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(ended, horsies.Cancelled), ended


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_child_process_start_hook(db_url: str, tmp_path: pathlib.Path) -> None:
    """`ChildProcessStart` hook runs inside the spawned worker child process before handling tasks."""
    hook_marker = tmp_path / 'hook_ran.log'
    async with _running_worker(
        'tests.e2e.worker_apps:hook_app',
        db_url,
        extra_env={'HORSIES_HOOK_MARKER_FILE': str(hook_marker)},
    ):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, ctx_isolation_task, 'after-hook')
            assert isinstance(sent, horsies.Ok), sent
            out = await app.wait(sent.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, horsies.Ok), out
            assert hook_marker.exists(), 'ChildProcessStart hook marker file was not written'
            lines = hook_marker.read_text(encoding='utf-8').splitlines()
            assert len(lines) >= 1 and f'pid={os.getpid()} ' not in lines[0]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_cli_check_and_health(db_url: str) -> None:
    """CLI `horsies check` + `--live`, `ops.health()`, and read-only `ops.web_ui()` work against a live worker."""
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url) as proc:
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            health = await app.ops.health()
            assert isinstance(health, horsies.Ok), health
            assert len(health.value.workers) >= 1

            live_chk = await app.ops.check_live()
            assert isinstance(live_chk, (horsies.Ok, horsies.LiveCheckProblems)), live_chk
            if isinstance(live_chk, horsies.LiveCheckProblems):
                assert all(p.subject == 'server' for p in live_chk.problems), live_chk

            # Run CLI static + live checks in a real subprocess.
            env = dict(os.environ)
            env['DATABASE_URL'] = db_url
            env['PYTHONPATH'] = str(_PY_ROOT)
            env['PYTHONDONTWRITEBYTECODE'] = '1'
            p_static = subprocess.run(
                [sys.executable, '-m', 'horsies.core.cli', 'check', 'tests.e2e.worker_apps:runtime_modes_app'],
                cwd=str(_PY_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert p_static.returncode == 0, f'static check failed: {p_static.stdout} {p_static.stderr}'

            p_live = subprocess.run(
                [
                    sys.executable,
                    '-m',
                    'horsies.core.cli',
                    'check',
                    'tests.e2e.worker_apps:runtime_modes_app',
                    '--live',
                ],
                cwd=str(_PY_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert p_live.returncode in (0, 1, 2), f'live check unexpected exit: {p_live.returncode} {p_live.stderr}'
            if p_live.returncode != 0:
                assert '(server):' in p_live.stderr, p_live.stderr

            # Probe read-only ASGI web_ui against the live database.
            asgi = app.ops.web_ui(allow_commands=False)
            sent_messages: list[dict[str, Any]] = []

            async def _recv() -> dict[str, Any]:
                return {'type': 'http.request', 'body': b'', 'more_body': False}

            async def _send(msg: dict[str, Any]) -> None:
                sent_messages.append(dict(msg))

            await asgi(
                {
                    'type': 'http',
                    'method': 'GET',
                    'path': '/health',
                    'raw_path': b'/health',
                    'query_string': b'',
                    'headers': [],
                    'root_path': '',
                },
                _recv,
                _send,
            )
            assert any(m.get('type') == 'http.response.start' for m in sent_messages)
        # Keep worker handle alive until context exits and verifies clean SIGTERM + zero leaked children.
        assert proc.poll() is None
