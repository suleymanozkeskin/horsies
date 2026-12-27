"""Live-worker E2E tests: fencing tokens, task timeout, `on_notice`, and database step tasks."""

from __future__ import annotations

import asyncio
import pathlib
import signal
import time
from datetime import timedelta

import pytest


import perennial
from tests.e2e.test_six_programs_live_worker import (
    producer,
    running_worker,
    send_ready,
    start_ready,
    wait_for_live_worker,
)
from tests.e2e.worker_apps import (
    EXTRA_RUNTIME_DEFS,
    ctx_isolation_task,
    e2e_db_step_flow,
    e2e_db_target_task,
    fencing_retry_task,
    timeout_e2e_task,
)



@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_fencing_token_monotonic_and_task_timeout(db_url: str, tmp_path: pathlib.Path) -> None:
    """Live worker issues strictly increasing `fencing_token` across retries and enforces real `TASK_TIMEOUT`."""
    tok_log = tmp_path / 'fencing_tokens.log'
    async with running_worker('tests.e2e.worker_apps:extra_runtime_app', db_url):
        async with producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await wait_for_live_worker(app)

            # 1. Fencing token increases across retry attempts.
            sent = await send_ready(app, fencing_retry_task, str(tok_log))
            # guarantee: C19
            assert isinstance(sent, perennial.Sent), sent
            out = await app.wait(sent.run, max_wait=timedelta(seconds=15))
            # guarantee: O3
            assert isinstance(out, perennial.Completed), out
            # guarantee: O05p
            assert out.value['attempt'] == 2
            lines = [line.strip() for line in tok_log.read_text(encoding='utf-8').splitlines() if line.strip()]
            assert len(lines) == 2, lines
            tok1 = int(lines[0].split(':', 1)[1])
            tok2 = int(lines[1].split(':', 1)[1])
            assert tok2 > tok1, f'expected strictly increasing fencing token: {tok1} -> {tok2}'

            # 2. Task timeout kills an overrunning isolated attempt and records `TASK_TIMEOUT`.
            slow = await send_ready(app, timeout_e2e_task, 10.0)
            assert isinstance(slow, perennial.Sent), slow
            ended = await app.wait(slow.run, max_wait=timedelta(seconds=15))
            assert isinstance(ended, perennial.NotCompleted) and isinstance(ended.reason, perennial.BuiltInFailure), ended
            assert ended.reason.code is perennial.BuiltInCode.TASK_TIMEOUT


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_on_notice_receives_feed_events(db_url: str, tmp_path: pathlib.Path) -> None:
    """`app.ops.on_notice(...)` delivers real `FeedEvent` callbacks inside a live worker process."""
    notice_log = tmp_path / 'notices.log'
    async with running_worker(
        'tests.e2e.worker_apps:notice_app',
        db_url,
        extra_env={'PERENNIAL_NOTICE_MARKER_FILE': str(notice_log)},
    ):
        async with producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            sent = await send_ready(app, ctx_isolation_task, 'notice-probe')
            assert isinstance(sent, perennial.Sent), sent
            out = await app.wait(sent.run, max_wait=timedelta(seconds=15))
            assert isinstance(out, perennial.Completed), out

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
    """`@database_step_task` executes SQL + `tx.now.send` atomically inside a durable workflow on a live worker."""
    async with running_worker('tests.e2e.worker_apps:extra_runtime_app', db_url):
        async with producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            started = await start_ready(app, e2e_db_step_flow, 13)
            assert isinstance(started, perennial.Started), started
            wf_out = await app.wait(started.run, max_wait=timedelta(seconds=20))
            assert isinstance(wf_out, perennial.Completed), wf_out
            assert wf_out.value['computed'] == 20

            sent_id = perennial.TaskRunId.parse(str(wf_out.value['sent_task_id']))
            assert isinstance(sent_id, perennial.Ok), wf_out.value
            child_out = await app.wait(e2e_db_target_task.ref(sent_id.value), max_wait=timedelta(seconds=15))
            assert child_out == perennial.Completed(200)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_live_worker_that_stops_cleanly_reads_stopped_in_health_at_once(db_url: str) -> None:
    """A worker that gets SIGTERM and ends its drain reads `STOPPED` in `app.ops.health()`, not `LIVE`."""
    async with running_worker('tests.e2e.worker_apps:extra_runtime_app', db_url) as proc:
        async with producer(EXTRA_RUNTIME_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            proc.send_signal(signal.SIGTERM)
            exit_code = await asyncio.to_thread(proc.wait, 30)
            assert exit_code == 0, exit_code
            health = await app.ops.health()
            assert isinstance(health, perennial.Found), health
            states = [worker.state for worker in health.value.workers]
            assert states == [perennial.WorkerStateCode.STOPPED], states
