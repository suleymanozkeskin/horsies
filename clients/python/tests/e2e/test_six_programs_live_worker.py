"""Live-worker E2E tests: all six v10 standard programs, child-host runtime modes, hooks, cancel, CLI, and health."""

from __future__ import annotations

import asyncio
import contextlib
import os
import pathlib
import signal
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, MutableMapping
from datetime import timedelta
from typing import Any, Never, overload

import psutil
import pytest


import perennial


import perennial.sets
from tests.e2e.worker_apps import (
    PROGRESS,
    REPAIR_DEFS,
    RUNTIME_MODES_DEFS,
    ctx_isolation_task,
    isolated_sleep_task,
    repair_live_flow,
    thread_gil_task,
)
from tests.spec_programs_support import install_all_fake_clients


_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]

type _AsgiMessage = MutableMapping[str, Any]  # SAFETY: an ASGI message is the ASGI 3.0 message mapping; each read narrows the value.


@contextlib.asynccontextmanager
async def _running_worker(
    locator: str,
    db_url: str,
    *,
    extra_env: dict[str, str] | None = None,
    own_process_group: bool = False,
) -> AsyncGenerator[subprocess.Popen[str]]:
    """Launch a real `perennial.core.cli worker <locator>` subprocess and stop it cleanly on exit.

    With `own_process_group` the worker leads a new process group, so a test can send a signal to the whole group."""
    env = dict(os.environ)
    env['DATABASE_URL'] = db_url
    env['PERENNIAL_APP_LOCATOR'] = locator
    env['PYTHONPATH'] = str(_PY_ROOT)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    if extra_env:
        env.update(extra_env)

    proc = await asyncio.to_thread(
        subprocess.Popen,
        [sys.executable, '-m', 'perennial.core.cli', 'worker', locator],
        cwd=str(_PY_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=own_process_group,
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
        # guarantee: R44p
        assert not still_alive, f'leaked worker child processes: {[c.pid for c in still_alive]}'


async def _wait_for_live_worker(app: perennial.AsyncPerennial, *, timeout_s: float = 15.0) -> None:
    """Wait until `app.ops.health()` reports at least one running worker connected to the database."""
    deadline = time.monotonic() + timeout_s
    last_err: object = None
    while time.monotonic() < deadline:
        res = await app.ops.health()
        if isinstance(res, perennial.Found) and len(res.value.workers) >= 1:
            return
        last_err = res
        await asyncio.sleep(0.2)
    raise AssertionError(f'worker did not become visible in ops.health() within {timeout_s}s: {last_err}')


def _producer(defs: perennial.Definitions, db_url: str) -> perennial.AsyncPerennial:
    res = perennial.AsyncPerennial.create(defs, database=perennial.Database(url=db_url))
    assert isinstance(res, perennial.Ok), res
    return res.value


def _id_range_not_open[R](
    res: perennial.sets.SendOutcome[R] | perennial.sets.KeyedSendOutcome[R] | perennial.sets.StartOutcome[R] | perennial.sets.KeyedStartOutcome[R],
) -> bool:
    """True when `res` is a refused write whose reason is the transient `ID_RANGE_NOT_OPEN`."""
    if not isinstance(res, (perennial.NotSent, perennial.NotStarted)):
        return False
    reason = res.reason
    return isinstance(reason, perennial.TransientError) and reason.code is perennial.TransientCode.ID_RANGE_NOT_OPEN


async def _send_ready[In, T, E](
    app: perennial.AsyncPerennial, task: perennial.Task[In, T, E], inp: In, **kwargs: Any
) -> perennial.sets.SendOutcome[perennial.TaskRunRef[In, T, E]]:
    """Retry transient `ID_RANGE_NOT_OPEN` briefly while a fresh worker opens today's partition range."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.send(task, inp, **kwargs)
        if _id_range_not_open(res) and time.monotonic() < deadline:
            await asyncio.sleep(0.2)
            continue
        return res


async def _send_ready_keyed[In, T, E](
    app: perennial.AsyncPerennial, task: perennial.Task[In, T, E], inp: In, *, key: perennial.Once
) -> perennial.sets.KeyedSendOutcome[perennial.TaskRunRef[In, T, E]]:
    """Like `_send_ready`, for a keyed send."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.send_keyed(task, inp, key=key)
        if _id_range_not_open(res) and time.monotonic() < deadline:
            await asyncio.sleep(0.2)
            continue
        return res


@overload
async def _start_ready_keyed[In, T, E](
    app: perennial.AsyncPerennial, wf: perennial.DurableFunction[In, T, E], inp: In, *, key: perennial.Once
) -> perennial.sets.KeyedStartOutcome[perennial.DurableRunRef[In, T, E]]: ...


@overload
async def _start_ready_keyed[In, T](
    app: perennial.AsyncPerennial, wf: perennial.Graph[In, T], inp: In, *, key: perennial.Once
) -> perennial.sets.KeyedStartOutcome[perennial.GraphRunRef[In, T]]: ...


async def _start_ready_keyed[In](
    app: perennial.AsyncPerennial,
    wf: perennial.DurableFunction[In, Any, Any] | perennial.Graph[In, Any],
    inp: In,
    *,
    key: perennial.Once,
) -> perennial.sets.KeyedStartOutcome[perennial.AnyWorkflowRunRef]:
    """Like `_start_ready`, for a keyed start."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.start_keyed(wf, inp, key=key)
        if _id_range_not_open(res) and time.monotonic() < deadline:
            await asyncio.sleep(0.2)
            continue
        return res


@overload
async def _start_ready[In, T, E](
    app: perennial.AsyncPerennial, wf: perennial.DurableFunction[In, T, E], inp: In, **kwargs: Any
) -> perennial.sets.StartOutcome[perennial.DurableRunRef[In, T, E]]: ...


@overload
async def _start_ready[In, T](
    app: perennial.AsyncPerennial, wf: perennial.Graph[In, T], inp: In, **kwargs: Any
) -> perennial.sets.StartOutcome[perennial.GraphRunRef[In, T]]: ...


async def _start_ready[In](
    app: perennial.AsyncPerennial,
    wf: perennial.DurableFunction[In, Any, Any] | perennial.Graph[In, Any],
    inp: In,
    **kwargs: Any,
) -> perennial.sets.StartOutcome[perennial.AnyWorkflowRunRef]:
    """Retry transient `ID_RANGE_NOT_OPEN` briefly while a fresh worker opens today's partition range."""
    deadline = time.monotonic() + 10.0
    while True:
        res = await app.start(wf, inp, **kwargs)
        if _id_range_not_open(res) and time.monotonic() < deadline:
            await asyncio.sleep(0.2)
            continue
        return res


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_quick_start_and_keyed_send(db_url: str) -> None:
    """Programs 1 & 2 (`quick_start` and `keyed_send`) execute end-to-end on real live workers."""
    install_all_fake_clients(database_url=db_url)
    from quick_start.app import DEFINITIONS as QS_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from quick_start.domain import WelcomeEmailInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from quick_start.tasks import send_welcome_email  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    async with _running_worker('tests.e2e.worker_apps:quick_start_app', db_url):
        async with _producer(QS_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(
                app,
                send_welcome_email,
                WelcomeEmailInput(user_name='Grace Hopper', email='grace@example.test'),
            )
            assert isinstance(sent, perennial.Sent), sent
            out = await app.wait(sent.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, perennial.Completed), out
            assert 'grace@example.test' in out.value

    from keyed_send.app import DEFINITIONS as KS_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from keyed_send.domain import ReportFormat, ReportInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from keyed_send.tasks import generate_report  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from tests.conftest import create_temp_database, drop_temp_database

    admin2, name2, url2 = create_temp_database()
    try:
        async with _running_worker('tests.e2e.worker_apps:keyed_send_app', url2):
            async with _producer(KS_DEFS, url2) as app:
                await _wait_for_live_worker(app)
                req = ReportInput(report_id='live-q4', report_format=ReportFormat.CSV)
                key = perennial.Once('live-report-q4', keep=timedelta(days=1))
                first = await _send_ready_keyed(app, generate_report, req, key=key)
                assert isinstance(first, perennial.Sent)
                second = await _send_ready_keyed(app, generate_report, req, key=key)
                assert isinstance(second, perennial.AlreadySent)
                assert second.run.id == first.run.id
                res = await app.wait(first.run, max_wait=timedelta(seconds=15))
                assert isinstance(res, perennial.Completed), res
                assert 'live-q4' in res.value.download_url
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_durable_order_and_operator_repair(
    db_url: str,
    tmp_path: pathlib.Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Programs 3 & 5 (`durable_order` and `operator_repair`) run on real live workers."""
    install_all_fake_clients(database_url=db_url)
    from durable_order.app import DEFINITIONS as DO_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.domain import OrderInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.shared import PaymentConfirmed  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from durable_order.workflow import process_order  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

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
            started = await _start_ready_keyed(
                app,
                process_order,
                order,
                key=perennial.Once('live-order-1', keep=timedelta(days=1)),
            )
            assert isinstance(started, perennial.Started), started
            wf_ref = started.run

            sig = await app.signal(
                wf_ref,
                PaymentConfirmed(payment_id='live-pay-1'),
                match_key='live-ord-1',
                dedup_key='live-pay-dedup-1',
            )
            assert isinstance(sig, perennial.Signaled), sig
            ack = await app.wait_reply(sig.sent, max_wait=timedelta(seconds=15))
            assert isinstance(ack, perennial.Replied), ack
            assert ack.value.order_id == 'live-ord-1'
            # Cancel before the 1-hour real wall-clock cool-off sleep.
            canceled = await app.cancel(
                wf_ref,
                running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS,
                reason='end live cool-off sleep',
            )
            assert isinstance(canceled, perennial.Applied), canceled

    # Program 5: quarantine on live worker v1 (buggy), deploy worker v2 (fixed), run operator_repair.main.repair_workflow.
    from operator_repair.domain import RepairAction  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from operator_repair.main import repair_workflow  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from tests.conftest import create_temp_database, drop_temp_database

    _ = tmp_path
    admin2, name2, url2 = create_temp_database()
    try:
        async with _producer(REPAIR_DEFS, url2) as app:
            async with _running_worker(
                'tests.e2e.worker_apps:repair_app',
                url2,
                extra_env={'PERENNIAL_REPAIR_FIXED': '0'},
            ):
                await _wait_for_live_worker(app)
                started2 = await _start_ready(app, repair_live_flow, 14)
                assert isinstance(started2, perennial.Started), started2
                wf_ref2 = started2.run

                # Wait until live worker v1 quarantines the run.
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    st = await app.state(wf_ref2)
                    if isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.WorkflowRunQuarantined):
                        break
                    await asyncio.sleep(0.15)
                else:
                    raise AssertionError('repair_live_flow did not reach QUARANTINED on live worker')

            # Deploy fixed worker v2, then run the real v10 operator_repair program.
            async with _running_worker(
                'tests.e2e.worker_apps:repair_app',
                url2,
                extra_env={'PERENNIAL_REPAIR_FIXED': '1'},
            ):
                await _wait_for_live_worker(app)
                capsys.readouterr()
                await repair_workflow(app, 'repair_live_flow')
                report_lines = [ln for ln in capsys.readouterr().out.splitlines() if f'{RepairAction.UNBLOCKED.value}' in ln]
                assert len(report_lines) == 1, report_lines
                assert report_lines[0].startswith(wf_ref2.id.to_text())

                done = await app.wait(wf_ref2, max_wait=timedelta(seconds=15))
                assert isinstance(done, perennial.Completed) and done.value == 42
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_graph_fanout(db_url: str) -> None:
    """Program 4 (`graph_fanout`): the batch graph runs on a live worker."""
    install_all_fake_clients(database_url=db_url)
    from graph_fanout.app import DEFINITIONS as GF_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from graph_fanout.domain import BatchInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from graph_fanout.workflow import process_batch  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs

    async with _running_worker('tests.e2e.worker_apps:graph_fanout_app', db_url):
        async with _producer(GF_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(
                app,
                process_batch,
                BatchInput(file_names=('a.csv', 'corrupt-b.csv', 'c.csv')),
            )
            assert isinstance(started, perennial.Started), started
            res = await app.wait(started.run, max_wait=timedelta(seconds=20))
            assert isinstance(res, perennial.Completed), res
            assert res.value.good_files == 2
            assert res.value.corrupt_files == 1
            assert res.value.unfinished_files == 0


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_acme_billing_invoice_lifecycle(db_url: str) -> None:
    """Program 6 (`acme-billing`): the invoice lifecycle (approval signal and reply, charge notice) runs on a live worker."""
    install_all_fake_clients(database_url=db_url)
    from billing.app import DEFINITIONS as AB_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.shared import InvoiceInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.shared import FinanceApproval  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.workflows.invoice_lifecycle import invoice_lifecycle  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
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
                assert isinstance(s_inv, perennial.Started), s_inv
                sig = await app.signal(
                    s_inv.run,
                    FinanceApproval(approved=True, reviewer='carol', note='live ok'),
                    match_key='live-inv-500',
                )
                assert isinstance(sig, perennial.Signaled), sig
                ack = await app.wait_reply(sig.sent, max_wait=timedelta(seconds=20))
                assert isinstance(ack, perennial.Replied) and ack.value.accepted
                # After the approval the v10 program sends the charge notice and sleeps for two days of wall-clock
                # time: the run is still open. The charge itself runs on `TestRuntime` (the clock can advance there).
                still = await app.wait(s_inv.run, max_wait=timedelta(seconds=3))
                assert isinstance(still, perennial.StillOpen), still
                canceled = await app.cancel(
                    s_inv.run,
                    running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS,
                    reason='end live charge-notice sleep',
                )
                assert isinstance(canceled, perennial.Applied), canceled
    finally:
        drop_temp_database(admin2, name2)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_acme_billing_nightly_reconcile_graph(db_url: str) -> None:
    """Program 6 (`acme-billing`): the `nightly_reconcile` graph runs on a live worker."""
    install_all_fake_clients(database_url=db_url)
    from billing.app import DEFINITIONS as AB_DEFS  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.shared import ReconcileInput  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from billing.workflows.nightly_reconcile import nightly_reconcile  # type: ignore[import-not-found]  # SAFETY: on sys.path since install_all_fake_clients; the frozen program has no stubs
    from tests.conftest import create_temp_database, drop_temp_database

    admin2, name2, url2 = create_temp_database()
    try:
        async with _running_worker('tests.e2e.worker_apps:acme_billing_app', url2):
            async with _producer(AB_DEFS, url2) as app:
                await _wait_for_live_worker(app)

                s_rec = await _start_ready(
                    app,
                    nightly_reconcile,
                    ReconcileInput(tenant_id='acme', account_ids=('acc_1', 'acc_down_2', 'acc_3')),
                )
                assert isinstance(s_rec, perennial.Started), s_rec
                rec_out = await app.wait(s_rec.run, max_wait=timedelta(seconds=20))
                assert isinstance(rec_out, perennial.Completed), rec_out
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
            refs: list[tuple[str, perennial.TaskRunRef[str, str, Never]]] = []
            for tag in tags:
                sent = await _send_ready(app, ctx_isolation_task, tag)
                assert isinstance(sent, perennial.Sent), sent
                refs.append((tag, sent.run))

            results = await asyncio.gather(
                *(app.wait(ref, max_wait=timedelta(seconds=15)) for _, ref in refs)
            )
            pids: set[str] = set()
            for (tag, _), res in zip(refs, results, strict=True):
                assert isinstance(res, perennial.Completed), res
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
            assert isinstance(s1, perennial.Sent) and isinstance(s2, perennial.Sent)

            r1, r2 = await asyncio.gather(
                app.wait(s1.run, max_wait=timedelta(seconds=15)),
                app.wait(s2.run, max_wait=timedelta(seconds=15)),
            )
            assert isinstance(r1, perennial.Completed) and isinstance(r2, perennial.Completed)
            d1 = r1.value
            d2 = r2.value
            assert d1.pid == d2.pid
            # Overlap proof: both threads ran concurrently inside the same child process.
            overlap = min(d1.end, d2.end) - max(d1.start, d2.start)
            assert overlap > 0.05, f'expected concurrent overlap across SHARED_THREAD seats, got {d1} vs {d2}'

            pub1 = await app.published(s1.run, PROGRESS)
            assert isinstance(pub1, perennial.Published) and pub1.value == 100


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_cancel_and_isolated_stop(db_url: str, tmp_path: pathlib.Path) -> None:
    """`ISOLATED` child runs a long task and stops cleanly when `app.cancel(..., INCLUDING_RUNNING)` arrives."""
    marker = tmp_path / 'isolated_started.txt'
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, isolated_sleep_task, str(marker))
            assert isinstance(sent, perennial.Sent), sent

            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not marker.exists():
                await asyncio.sleep(0.05)
            assert marker.exists(), 'isolated_sleep_task did not start within 15s'

            cmd = await app.cancel(
                sent.run,
                scope=perennial.CancelScope.STOP_IF_RUNNING,
                reason='e2e isolated cancel',
            )
            assert isinstance(cmd, perennial.Applied), cmd

            ended = await app.wait(sent.run, max_wait=timedelta(seconds=15))
            assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.Cancelled), ended


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_child_process_start_hook(db_url: str, tmp_path: pathlib.Path) -> None:
    """`ChildProcessStart` hook runs inside the spawned worker child process before handling tasks."""
    hook_marker = tmp_path / 'hook_ran.log'
    async with _running_worker(
        'tests.e2e.worker_apps:hook_app',
        db_url,
        extra_env={'PERENNIAL_HOOK_MARKER_FILE': str(hook_marker)},
    ):
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, ctx_isolation_task, 'after-hook')
            assert isinstance(sent, perennial.Sent), sent
            out = await app.wait(sent.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, perennial.Completed), out
            assert hook_marker.exists(), 'ChildProcessStart hook marker file was not written'
            lines = hook_marker.read_text(encoding='utf-8').splitlines()
            assert len(lines) >= 1 and f'pid={os.getpid()} ' not in lines[0]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_cli_check_and_health(db_url: str) -> None:
    """CLI `perennial check` + `--live`, `ops.health()`, and read-only `ops.web_ui()` work against a live worker."""
    async with _running_worker('tests.e2e.worker_apps:runtime_modes_app', db_url) as proc:
        async with _producer(RUNTIME_MODES_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            health = await app.ops.health()
            assert isinstance(health, perennial.Found), health
            assert len(health.value.workers) >= 1

            live_chk = await app.ops.check_live()
            assert isinstance(live_chk, (perennial.LiveCheckPassed, perennial.LiveCheckReport)), live_chk
            if isinstance(live_chk, perennial.LiveCheckReport):
                # Facts of the server alone: its settings, and its lock table, which is small with the default settings.
                of_the_server = {'server', 'lock table'}
                assert all(p.subject.text in of_the_server for p in (*live_chk.problems, *live_chk.findings)), live_chk

            # Run CLI static + live checks in a real subprocess.
            env = dict(os.environ)
            env['DATABASE_URL'] = db_url
            env['PYTHONPATH'] = str(_PY_ROOT)
            env['PYTHONDONTWRITEBYTECODE'] = '1'
            p_static = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, '-m', 'perennial.core.cli', 'check', 'tests.e2e.worker_apps:runtime_modes_app'],
                cwd=str(_PY_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert p_static.returncode == 0, f'static check failed: {p_static.stdout} {p_static.stderr}'

            p_live = await asyncio.to_thread(
                subprocess.run,
                [
                    sys.executable,
                    '-m',
                    'perennial.core.cli',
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
            assert p_live.returncode in (0, 7, 8), f'live check unexpected exit: {p_live.returncode} {p_live.stderr}'
            if p_live.returncode != 0:
                assert '(server):' in p_live.stderr, p_live.stderr

            # Probe read-only ASGI web_ui against the live database.
            asgi = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
            sent_messages: list[_AsgiMessage] = []

            async def _recv() -> _AsgiMessage:
                return {'type': 'http.request', 'body': b'', 'more_body': False}

            async def _send(msg: _AsgiMessage) -> None:
                sent_messages.append(dict(msg))

            await asgi(
                {
                    'type': 'http',
                    'method': 'GET',
                    'path': '/health',
                    'raw_path': b'/health',
                    'query_string': b'',
                    'headers': [(b'host', b'localhost')],
                    'root_path': '',
                },
                _recv,
                _send,
            )
            assert any(m.get('type') == 'http.response.start' for m in sent_messages)
        # Keep worker handle alive until context exits and verifies clean SIGTERM + zero leaked children.
        assert proc.poll() is None

# Public names of the shared live-worker helpers: other test modules import these.
producer = _producer
running_worker = _running_worker
send_ready = _send_ready
start_ready = _start_ready
wait_for_live_worker = _wait_for_live_worker
