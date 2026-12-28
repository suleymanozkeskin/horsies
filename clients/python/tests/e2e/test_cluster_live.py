# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""Live tests of several worker processes on one database: spread, caps, crashes, claims and leases."""

from __future__ import annotations

import asyncio
import contextlib
import pathlib
import subprocess
import time
from collections.abc import AsyncGenerator
from typing import Any

import psutil
import pytest

import perennial

import perennial.sets
from tests.e2e import integration_behaviour_apps as apps
from tests.e2e.test_six_programs_live_worker import _id_range_not_open, _producer, _running_worker
from tests.e2e.test_task_processes_live import _end, _until


ID_RANGE_WAIT_SECONDS = 60.0
"""How long a send may meet `ID_RANGE_NOT_OPEN`: a worker on a loaded machine opens the id range of a fresh database late."""


async def _sent[In, T, E](
    app: perennial.AsyncPerennial, task: perennial.Task[In, T, E], value: In, **kwargs: Any
) -> perennial.TaskRunRef[In, T, E]:
    """The run of a send; a send that meets `ID_RANGE_NOT_OPEN` is made again for up to `ID_RANGE_WAIT_SECONDS`."""
    deadline = time.monotonic() + ID_RANGE_WAIT_SECONDS
    while True:
        sent = await app.send(task, value, **kwargs)
        if isinstance(sent, perennial.Sent):
            return sent.run
        # guarantee: C1
        assert _id_range_not_open(sent) and time.monotonic() < deadline, sent
        await asyncio.sleep(0.2)


def _locator(name: str) -> str:
    return f'tests.e2e.integration_behaviour_apps:{name}'


@contextlib.asynccontextmanager
async def _workers(db_url: str, *names: str) -> AsyncGenerator[list[subprocess.Popen[str]]]:
    """Several worker processes on one database, one per app name."""
    async with contextlib.AsyncExitStack() as stack:
        processes = [await stack.enter_async_context(_running_worker(_locator(name), db_url)) for name in names]
        yield processes


async def _wait_for_workers(app: perennial.AsyncPerennial, count: int, *, seconds: float = 30) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        health = await app.ops.health()
        if isinstance(health, perennial.Found) and len(health.value.workers) >= count:
            await asyncio.sleep(1.0)  # the workers open their claim loops
            return
        await asyncio.sleep(0.2)
    raise AssertionError(f'fewer than {count} workers became visible in {seconds}s')


def _kill_tree(process: subprocess.Popen[str]) -> None:
    """SIGKILL a worker and all its descendants: no graceful stop, no release of any claim."""
    members = psutil.Process(process.pid).children(recursive=True)
    process.kill()
    for member in members:
        with contextlib.suppress(psutil.NoSuchProcess):
            member.kill()
    process.wait(timeout=10)


def _spans(path: pathlib.Path) -> list[tuple[float, float]]:
    """`(start, end)` unix times of every body that finished, from the lines that `slow` tasks write."""
    starts: list[float] = []
    ends: list[float] = []
    for line in path.read_text(encoding='utf-8').split():
        kind, _, stamp = line.partition(':')
        (starts if kind == 'start' else ends).append(float(stamp))
    return list(zip(sorted(starts), sorted(ends), strict=False))


def _max_overlap(spans: list[tuple[float, float]]) -> int:
    edges = sorted([(start, 1) for start, _ in spans] + [(end, -1) for _, end in spans], key=lambda e: (e[0], e[1]))
    running = peak = 0
    for _, step in edges:
        running += step
        peak = max(peak, running)
    return peak


async def _worker_ids(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> list[str]:
    found = await app.attempts(run)
    # guarantee: C4
    assert isinstance(found, perennial.Found), found
    return [attempt.worker.to_text() for attempt in found.value]


async def _wait_all[In, T, E](
    app: perennial.AsyncPerennial, runs: list[perennial.TaskRunRef[In, T, E]], *, seconds: float = 60
) -> list[perennial.sets.TaskWaitOutcome[T, E]]:
    return [await _end(app, run, seconds=seconds) for run in runs]


# --- spread and caps


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_two_workers_both_claim_some_of_ten_tasks_and_every_task_completes(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_one_child_app', 'ig_one_child_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            runs = [await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=0.5)) for _ in range(10)]
            outs = await _wait_all(app, runs)
            workers = {w for run in runs for w in await _worker_ids(app, run)}
    # guarantee: C5
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    # guarantee: C19
    assert len(workers) == 2, f'one worker claimed every task: {workers}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_cluster_cap_holds_the_number_of_running_tasks_across_two_workers(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_cluster_cap_two_app', 'ig_cluster_cap_two_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            runs = [await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=1.0)) for _ in range(6)]
            outs = await _wait_all(app, runs)
    # guarantee: R7
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    spans = _spans(path)
    # guarantee: R10
    assert len(spans) == 6
    # guarantee: C7
    assert _max_overlap(spans) == 2, 'the cap is 2: two tasks run at once, never three (four children are free)'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_queue_cap_holds_the_number_of_running_tasks_of_that_queue_across_two_workers(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_two_children_app', 'ig_two_children_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            runs = [await _sent(app, apps.slow_cap_two, apps.Slow(path=str(path), seconds=1.0)) for _ in range(6)]
            outs = await _wait_all(app, runs)
    # guarantee: C9
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    spans = _spans(path)
    assert len(spans) == 6
    assert _max_overlap(spans) == 2, 'the queue cap is 2: two run at once, never three (four children are free)'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_two_queues_with_their_own_caps_run_at_the_same_time_and_each_stays_at_its_cap(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    one, two = tmp_path / 'one', tmp_path / 'two'
    async with _workers(db_url, 'ig_two_children_app', 'ig_two_children_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            runs = [await _sent(app, apps.slow_cap_one, apps.Slow(path=str(one), seconds=1.0)) for _ in range(3)]
            runs += [await _sent(app, apps.slow_cap_two, apps.Slow(path=str(two), seconds=1.0)) for _ in range(4)]
            outs = await _wait_all(app, runs)
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    spans_one, spans_two = _spans(one), _spans(two)
    assert (len(spans_one), len(spans_two)) == (3, 4)
    assert _max_overlap(spans_one) == 1 and _max_overlap(spans_two) == 2
    assert _max_overlap(spans_one + spans_two) == 3, 'the two queues did not run at the same time'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_tasks_that_fail_free_their_cluster_cap_places_and_later_tasks_run(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_cluster_cap_one_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            failing = [await _sent(app, apps.fail_cluster_cap, apps.Slow(path=str(path), seconds=0)) for _ in range(3)]
            failed = await _wait_all(app, failing)
            later = [await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=0.3)) for _ in range(3)]
            completed = await _wait_all(app, later)
    assert all(isinstance(out, apps.Boom) for out in failed), failed
    assert all(isinstance(out, perennial.Completed) for out in completed), completed
    assert _max_overlap(_spans(path)) == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sends_made_while_other_tasks_run_also_complete(db_url: str, tmp_path: pathlib.Path) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_two_children_app', 'ig_two_children_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            first = [await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=1.5)) for _ in range(4)]
            await _until(lambda: path.exists() and path.read_text().count('start:') >= 2, seconds=20, what='tasks run')
            during = [await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=0.3)) for _ in range(4)]
            outs = await _wait_all(app, first + during)
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    assert len(_spans(path)) == 8


# --- retries, crashes and claims


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_uses_its_retry_budget_on_two_workers_is_attempted_by_both(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    # The workers serve one after the other: two live workers race for each retry, and one can win every race.
    async with _producer(apps.IG_DEFS, db_url) as app:
        async with _workers(db_url, 'ig_one_child_app'):
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.always_fails, apps.Slow(path=str(path), seconds=0))
            deadline = time.monotonic() + 30
            # With a second attempt, the first one has ended on this worker.
            while len(await _worker_ids(app, run)) < 2:
                assert time.monotonic() < deadline, 'the first attempt was not retried'
                await asyncio.sleep(0.1)
        async with _workers(db_url, 'ig_one_child_app'):
            out = await _end(app, run, seconds=90)
            workers = await _worker_ids(app, run)
    assert isinstance(out, apps.Boom), out
    assert len(workers) == 10, workers
    assert len(set(workers)) == 2, f'the two workers did not share the attempts: {workers}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_ran_when_its_worker_was_killed_fails_as_a_lost_attempt(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_short_lease_app') as (first,):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.slow, apps.Slow(path=str(path), seconds=60))
            await _until(lambda: path.exists(), seconds=20, what='the task runs')
            _kill_tree(first)
            async with _workers(db_url, 'ig_short_lease_app'):
                out = await _end(app, run, seconds=120)
                facts = await app.attempts(run)
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), (out, facts)
    assert out.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, out


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_claimed_ahead_by_a_worker_that_is_killed_is_taken_by_a_live_worker_and_runs_once(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'tokens'
    async with _workers(db_url, 'ig_short_lease_prefetch_app') as (first,):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            blocker = await _sent(app, apps.token_task, apps.Token(path=str(path), token='blocker', seconds=120))
            await _until(lambda: path.exists(), seconds=20, what='the blocker runs')
            ahead = await _sent(app, apps.token_task, apps.Token(path=str(path), token='ahead', seconds=0.2))

            async def _claimed() -> bool:
                found = await app.attempts(ahead)
                return isinstance(found, perennial.Found) and len(found.value) == 1

            deadline = time.monotonic() + 20
            while not await _claimed() and time.monotonic() < deadline:
                await asyncio.sleep(0.2)
            assert await _claimed(), 'the first worker did not claim the second task ahead'
            first_worker = (await _worker_ids(app, ahead))[0]
            _kill_tree(first)
            async with _workers(db_url, 'ig_short_lease_app'):
                out = await _end(app, ahead, seconds=60)
                workers = await _worker_ids(app, ahead)
            _ = blocker
    assert out == perennial.Completed('ahead'), out
    assert len([line for line in path.read_text().split() if line.startswith('ahead')]) == 1, 'the body ran twice'
    assert workers[-1] != first_worker, workers


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_a_killed_worker_was_running_completes_on_another_worker_when_the_loss_is_retried(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_short_lease_app') as (first,):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            run = await _sent(app, apps.slow_retried_when_lost, apps.Slow(path=str(path), seconds=6))
            await _until(lambda: path.exists(), seconds=20, what='the task runs')
            first_worker = (await _worker_ids(app, run))[0]
            _kill_tree(first)
            async with _workers(db_url, 'ig_short_lease_app'):
                out = await _end(app, run, seconds=90)
                workers = await _worker_ids(app, run)
    assert isinstance(out, perennial.Completed), out
    assert workers[0] == first_worker and workers[-1] != first_worker, workers


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_never_runs_twice_when_leases_are_short_and_two_workers_claim_ahead(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'tokens'
    tokens = [f'once_{n}' for n in range(6)]
    async with _workers(db_url, 'ig_short_lease_prefetch_app', 'ig_short_lease_prefetch_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 2)
            runs = [await _sent(app, apps.token_task, apps.Token(path=str(path), token=t, seconds=1.5)) for t in tokens]
            outs = await _wait_all(app, runs)
    assert outs == [perennial.Completed(t) for t in tokens], outs
    seen = [line.split(':')[0] for line in path.read_text().split()]
    assert sorted(seen) == sorted(tokens), f'a body ran twice or not at all: {seen}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_second_worker_that_starts_while_the_first_holds_a_claim_ahead_does_not_run_the_body_again(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'tokens'
    async with _workers(db_url, 'ig_short_lease_prefetch_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            blocker = await _sent(app, apps.token_task, apps.Token(path=str(path), token='blocker', seconds=5))
            await _until(lambda: path.exists(), seconds=20, what='the blocker runs')
            ahead = await _sent(app, apps.token_task, apps.Token(path=str(path), token='ahead', seconds=0.2))
            await asyncio.sleep(3.5)  # longer than the 3 s claim lease: the claim lives by its renewals
            async with _workers(db_url, 'ig_short_lease_app'):
                outs = [await _end(app, blocker, seconds=60), await _end(app, ahead, seconds=60)]
                workers = await _worker_ids(app, ahead)
    assert outs == [perennial.Completed('blocker'), perennial.Completed('ahead')], outs
    assert len([line for line in path.read_text().split() if line.startswith('ahead')]) == 1, 'the body ran twice'
    assert len(workers) == 1, workers


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_killing_one_of_three_workers_does_not_stop_the_others_and_more_than_one_worker_finishes_tasks(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'spans'
    async with _workers(db_url, 'ig_short_lease_app', 'ig_short_lease_app', 'ig_short_lease_app') as processes:
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 3)
            runs = [
                await _sent(app, apps.slow_retried_when_lost, apps.Slow(path=str(path), seconds=1.5)) for _ in range(12)
            ]
            await _until(lambda: path.exists(), seconds=20, what='tasks run')
            _kill_tree(processes[0])
            outs = await _wait_all(app, runs, seconds=120)
            finished_by = {(await _worker_ids(app, run))[-1] for run in runs}
    assert all(isinstance(out, perennial.Completed) for out in outs), outs
    assert len(finished_by) >= 2, finished_by


# --- other live-worker facts


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run(db_url: str) -> None:
    tasks = (apps.fence_isolated_def, apps.fence_isolated_async, apps.fence_shared_async, apps.fence_shared_thread)
    async with _workers(db_url, 'ig_all_seats_app'):
        async with _producer(apps.IG_DEFS, db_url) as app:
            await _wait_for_workers(app, 1)
            runs = [await _sent(app, task, 0) for task in tasks]
            outs = await _wait_all(app, runs)
    assert outs == [perennial.Completed(1)] * 4, outs
