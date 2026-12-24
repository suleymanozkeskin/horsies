# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live tests on a real worker and a real Postgres: what a cancel does to a read and to a write, the target that a
refusal names when the database does not answer, and the queues that the definitions declare."""

from __future__ import annotations

import asyncio
import os
import pathlib
import subprocess
import sys
import time
from datetime import timedelta

import pytest

import horsies
from tests.e2e import call_kind_apps as apps
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker
from tests.extension.test_extension_bridge_invariants import _run_py

PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
UNREACHABLE_URL = 'postgresql://postgres@127.0.0.1:1/horsies_closed?connect_timeout=1'
# Nothing listens on port 1: each try is refused at once, so the first refusal comes long before this bound. The bound
# only ends the retries.
CLOSED_PORT_GIVE_UP = timedelta(milliseconds=100)
LOCATOR = 'tests.e2e.call_kind_apps:cck_app'
BAD_PRIORITY_LOCATOR = 'tests.e2e.call_kind_apps:cck_bad_priority_app'


async def _until_visible(app: horsies.AsyncHorsies, *, seconds: float = 30) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        health = await app.ops.health()
        if isinstance(health, horsies.Found) and len(health.value.workers) >= 1:
            await asyncio.sleep(1.0)
            return
        await asyncio.sleep(0.2)
    raise AssertionError(f'no worker became visible in {seconds}s')


async def _sent[In, T, E](
    app: horsies.AsyncHorsies, task: horsies.Task[In, T, E], value: In
) -> horsies.TaskRunRef[In, T, E]:
    deadline = time.monotonic() + 20
    while True:
        sent = await app.send(task, value)
        if isinstance(sent, horsies.Sent):
            return sent.run
        reason = sent.reason
        opening = isinstance(reason, horsies.TransientError) and reason.code is horsies.TransientCode.ID_RANGE_NOT_OPEN
        assert opening and time.monotonic() < deadline, sent
        await asyncio.sleep(0.2)


_CANCEL_SCRIPT = """
import asyncio, time
from datetime import timedelta
import horsies
from tests.e2e import call_kind_apps as apps

async def main():
    created = horsies.AsyncHorsies.create(apps.CCK_DEFS, database=horsies.Database(url={url!r}))
    assert isinstance(created, horsies.Ok), created
    app = created.value
    deadline = time.monotonic() + 20
    while True:
        sent = await app.send(apps.hold, 4.0)
        if isinstance(sent, horsies.Sent):
            break
        assert time.monotonic() < deadline, sent
        await asyncio.sleep(0.2)
    reads = [
        asyncio.create_task(app.wait(sent.run, max_wait=timedelta(seconds=40))),
        asyncio.create_task(app.wait(sent.run, max_wait=timedelta(seconds=40))),
    ]
    await asyncio.sleep(0.5)
    started = time.monotonic()
    for read in reads:
        read.cancel()
    for read in reads:
        try:
            await read
        except asyncio.CancelledError:
            pass
    print('READS_CANCELLED_IN', round(time.monotonic() - started, 2), flush=True)
    key = horsies.Once('cck-cancelled-write', keep=timedelta(minutes=5))
    write = asyncio.create_task(app.send_keyed(apps.quick_highest, 40, key=key))
    await asyncio.sleep(0)
    write.cancel()
    try:
        await write
    except asyncio.CancelledError:
        print('WRITE_CANCELLED', flush=True)
    keyed = None
    for _ in range(100):
        found = await app.run_for_key(apps.quick_highest, 'cck-cancelled-write')
        if isinstance(found, horsies.Found):
            keyed = found.value.run
            break
        await asyncio.sleep(0.2)
    assert keyed is not None, 'the cancelled write was never written'
    end = await app.wait(keyed, max_wait=timedelta(seconds=30))
    print('KEYED_END', type(end).__name__, getattr(end, 'value', None), flush=True)
    held = await app.wait(sent.run, max_wait=timedelta(seconds=30))
    print('HELD_END', type(held).__name__, flush=True)
    closing = time.monotonic()
    await app.close()
    print('CLOSED_IN', round(time.monotonic() - closing, 2), flush=True)

asyncio.run(main())
"""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_on_a_live_worker_a_cancelled_wait_is_dropped_and_a_cancelled_keyed_send_is_still_written_and_run(
    db_url: str,
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.CCK_DEFS, db_url) as watcher:
            await _until_visible(watcher)
            proc = await asyncio.to_thread(_run_py, _CANCEL_SCRIPT.format(url=db_url), timeout=120.0)
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    fields = {line.split()[0]: line.split()[1:] for line in proc.stdout.splitlines() if line.strip()}
    assert float(fields['READS_CANCELLED_IN'][0]) < 2.0, proc.stdout
    assert 'WRITE_CANCELLED' in fields, proc.stdout
    assert fields['KEYED_END'][:2] == ['Completed', '42'], proc.stdout
    assert fields['HELD_END'][0] == 'Completed', proc.stdout
    assert float(fields['CLOSED_IN'][0]) < 5.0, proc.stdout
    assert 'in flight' not in proc.stderr, proc.stderr


def _subject_of(outcome: object) -> horsies.ReasonSubject:  # SAFETY: the outcome of any call of the app, each call with its own outcome type
    reason = getattr(outcome, 'reason', None)
    assert isinstance(reason, horsies.TransientError), outcome
    assert reason.code is horsies.TransientCode.DATABASE_UNREACHABLE, outcome
    return reason.subject


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_on_a_live_worker_the_calls_of_an_app_whose_database_does_not_answer_name_their_run_task_or_queue(
    db_url: str,
) -> None:
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.CCK_DEFS, db_url) as live:
            await _until_visible(live)
            run = await _sent(live, apps.quick_lowest, 6)
            end = await live.wait(run, max_wait=timedelta(seconds=30))
            assert isinstance(end, horsies.Completed) and end.value == 7, end
            created = horsies.AsyncHorsies.create(
                apps.CCK_DEFS, database=horsies.Database(url=UNREACHABLE_URL), give_up_after=CLOSED_PORT_GIVE_UP
            )
            assert isinstance(created, horsies.Ok), created
            async with created.value as dark:
                answers = {
                    'state': await dark.state(run),
                    'attempts': await dark.attempts(run),
                    'wait': await dark.wait(run, max_wait=timedelta(seconds=2)),
                    'cancel': await dark.cancel(run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='x'),
                    'rerun': await dark.rerun(run, reason='again'),
                    'send': await dark.send(apps.quick_highest, 1),
                    'queue_state': await dark.queues.state('cck_lowest'),
                    'queue_pause': await dark.queues.pause('cck_lowest', reason='x'),
                }
            after = await live.state(run)
    for name in ('state', 'attempts', 'wait', 'cancel', 'rerun'):
        assert _subject_of(answers[name]).target == run.id, (name, answers[name])
    named = _subject_of(answers['send']).target
    assert named == horsies.NamedTarget(horsies.NameKind.TASK, 'cck_quick_highest'), named
    for name in ('queue_state', 'queue_pause'):
        target = _subject_of(answers[name]).target
        assert target == horsies.NamedTarget(horsies.NameKind.QUEUE, 'cck_lowest'), (name, target)
    assert isinstance(after, horsies.Found), after


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('priority', [0, 101, -1, 2**70, -(2**70)])
async def test_a_queue_priority_outside_1_to_100_is_one_problem_with_and_without_a_worker_while_the_bounds_run_on_a_live_worker(
    db_url: str, priority: int
) -> None:
    definitions = apps.definitions_with_queue_priority(priority)
    producer_only = horsies.AsyncHorsies.create(definitions, database=horsies.Database(url=UNREACHABLE_URL))
    with_worker = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=UNREACHABLE_URL),
        worker=horsies.Worker('cck-refused', isolated=horsies.IsolatedProcesses(count=1)),
    )
    # The check of the core owns the bound of a priority of any width (spec: 1..100); a worker serves the queues of the
    # definitions and holds no copy of a priority, so the cause is one problem of the queue with or without a worker.
    queue_problem = (
        horsies.CheckProblemCode.VALUE_OUT_OF_BOUND,
        'queue cck_probe',
        f'`priority` is {priority}; the bound is 1..=100',
    )
    for created in (producer_only, with_worker):
        assert isinstance(created, horsies.Err) and isinstance(created.error, horsies.InvalidConfig), created
        problems = created.error.problems
        assert [(p.code, p.subject.text, p.detail) for p in problems] == [queue_problem], problems
    env = dict(os.environ, DATABASE_URL=db_url, HORSIES_APP_LOCATOR=BAD_PRIORITY_LOCATOR, CCK_PRIORITY=str(priority))
    env['PYTHONPATH'] = str(PY_ROOT)
    refused = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, '-m', 'horsies.core.cli', 'worker', BAD_PRIORITY_LOCATOR],
        cwd=str(PY_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert refused.returncode != 0, (refused.stdout, refused.stderr)
    assert 'VALUE_OUT_OF_BOUND' in refused.stderr and 'cck_probe' in refused.stderr, refused.stderr
    async with _running_worker(LOCATOR, db_url):
        async with _producer(apps.CCK_DEFS, db_url) as app:
            await _until_visible(app)
            lowest = await _sent(app, apps.quick_lowest, 1)
            highest = await _sent(app, apps.quick_highest, 1)
            ends = [await app.wait(run, max_wait=timedelta(seconds=30)) for run in (lowest, highest)]
    assert [getattr(end, 'value', None) for end in ends] == [2, 3], ends
