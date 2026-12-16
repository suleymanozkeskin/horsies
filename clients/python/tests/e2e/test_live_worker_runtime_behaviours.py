"""Live-worker E2E tests: frozen v9 `attempt_calls`/`blocking_attempt`, fencing tokens, task timeout, `on_notice`, and database step tasks."""

from __future__ import annotations

import asyncio
import pathlib
import time
from datetime import timedelta

import pytest

pytest.skip('v9 behaviour test: it asserts the v9 outcomes (Ok(Sent(...)), Refusal classes); its port to the v10 outcomes is the held old-test package', allow_module_level=True)


import horsies
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _send_ready,
    _start_ready,
    _wait_for_live_worker,
)
from tests.e2e.worker_apps import (
    EXTRA_RUNTIME_DEFS,
    build_v9_context_live_definitions,
    ctx_isolation_task,
    e2e_db_step_flow,
    e2e_db_target_task,
    fencing_retry_task,
    timeout_e2e_task,
)



@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_v9_test_context_attempt_calls_and_blocking_attempt(db_url: str) -> None:
    """Frozen `api/v9/tests/python/test_context.py::attempt_calls` and `blocking_attempt` run verbatim on a live worker."""
    defs, fixtures, order_valid, v9_live_attempt_calls, v9_live_blocking_attempt = build_v9_context_live_definitions()
    async with _running_worker('tests.e2e.worker_apps:v9_context_worker_app', db_url):
        async with _producer(defs, db_url) as app:
            await _wait_for_live_worker(app)

            # Seed an order run and a pay run for `attempt_calls` and `blocking_attempt` to target.
            seed_order = await _start_ready(app, order_valid, fixtures.In(customer='seed-wf', amount=1))
            assert isinstance(seed_order, horsies.Ok), seed_order
            seed_pay = await _send_ready(app, fixtures.pay, fixtures.In(customer='seed-pay', amount=2))
            assert isinstance(seed_pay, horsies.Ok), seed_pay

            # 1. Async `test_context.attempt_calls` inside a live SHARED_ASYNC child process.
            s_async = await _send_ready(app, v9_live_attempt_calls, seed_order.value.run.id.to_text())
            assert isinstance(s_async, horsies.Ok), s_async
            res_async = await app.wait(s_async.value.run, max_wait=timedelta(seconds=20))
            assert res_async == horsies.Ok('attempt_calls_ok'), res_async

            # 2. Blocking `test_context.blocking_attempt` inside a live SHARED_THREAD child process.
            s_block = await _send_ready(app, v9_live_blocking_attempt, seed_pay.value.run.id.to_text())
            assert isinstance(s_block, horsies.Ok), s_block
            res_block = await app.wait(s_block.value.run, max_wait=timedelta(seconds=20))
            assert res_block == horsies.Ok('blocking_attempt_ok'), res_block


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_fencing_token_monotonic_and_task_timeout(db_url: str, tmp_path: pathlib.Path) -> None:
    """Live worker issues strictly increasing `fencing_token` across retries and enforces real `TASK_TIMEOUT`."""
    tok_log = tmp_path / 'fencing_tokens.log'
    async with _running_worker('tests.e2e.worker_apps:extra_runtime_app', db_url):
        async with _producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await _wait_for_live_worker(app)

            # 1. Fencing token increases across retry attempts.
            sent = await _send_ready(app, fencing_retry_task, str(tok_log))
            assert isinstance(sent, horsies.Ok), sent
            out = await app.wait(sent.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, horsies.Ok), out
            assert out.value['attempt'] == 2
            lines = [line.strip() for line in tok_log.read_text(encoding='utf-8').splitlines() if line.strip()]
            assert len(lines) == 2, lines
            tok1 = int(lines[0].split(':', 1)[1])
            tok2 = int(lines[1].split(':', 1)[1])
            assert tok2 > tok1, f'expected strictly increasing fencing token: {tok1} -> {tok2}'

            # 2. Task timeout kills an overrunning isolated attempt and records `TASK_TIMEOUT`.
            slow = await _send_ready(app, timeout_e2e_task, 10.0)
            assert isinstance(slow, horsies.Ok), slow
            ended = await app.wait(slow.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(ended, horsies.SystemFailure), ended
            assert ended.code is horsies.BuiltInCode.TASK_TIMEOUT


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_on_notice_receives_feed_events(db_url: str, tmp_path: pathlib.Path) -> None:
    """`app.ops.on_notice(...)` delivers real `FeedEvent` callbacks inside a live worker process."""
    notice_log = tmp_path / 'notices.log'
    async with _running_worker(
        'tests.e2e.worker_apps:notice_app',
        db_url,
        extra_env={'HORSIES_NOTICE_MARKER_FILE': str(notice_log)},
    ):
        async with _producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sent = await _send_ready(app, ctx_isolation_task, 'notice-probe')
            assert isinstance(sent, horsies.Ok), sent
            out = await app.wait(sent.value.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, horsies.Ok), out

            deadline = time.monotonic() + 10.0
            events: list[str] = []
            while time.monotonic() < deadline:
                if notice_log.exists():
                    events = [ln.strip() for ln in notice_log.read_text(encoding='utf-8').splitlines() if ln.strip()]
                    if events:
                        break
                await asyncio.sleep(0.1)
            assert events, 'expected at least one FeedEvent via app.ops.on_notice on live worker'
            assert any('Event' in ev for ev in events), events


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_database_step_task_in_durable_workflow(db_url: str) -> None:
    """`@database_step_task` executes SQL + `tx.send` atomically inside a durable workflow on a live worker."""
    async with _running_worker('tests.e2e.worker_apps:extra_runtime_app', db_url):
        async with _producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, e2e_db_step_flow, 13)
            assert isinstance(started, horsies.Ok), started
            wf_out = await app.wait(started.value.run, max_wait=timedelta(seconds=20))
            assert isinstance(wf_out, horsies.Ok), wf_out
            assert wf_out.value['computed'] == 20

            sent_id = horsies.TaskRunId.parse(str(wf_out.value['sent_task_id']))
            assert isinstance(sent_id, horsies.Ok), wf_out.value
            child_out = await app.wait(e2e_db_target_task.ref(sent_id.value), max_wait=timedelta(seconds=15))
            assert child_out == horsies.Ok(200)
