# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Reruns of failed task runs, the order of attempts, and sends from the blocking client."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import psycopg
import pytest

import perennial

import perennial.sets
from tests.task_support import WEEK, shared_task

RERUN_QUEUE_PRIORITY = 7
Q_RERUN = perennial.Queue('rr_queue', priority=RERUN_QUEUE_PRIORITY)

type _IntSendOutcome = perennial.sets.SendOutcome[perennial.TaskRunRef[int, int, Never]]


class Failed(perennial.Error, code='RR_FAILED'):
    seen: str


@dataclass(frozen=True)
class Payload:
    label: str
    numbers: list[int]


@shared_task('rr_fails_and_names_its_origin', queue=Q_RERUN, retention=WEEK)
async def _fails(attempt: perennial.AsyncAttempt, value: Payload) -> perennial.TaskResult[int, Failed]:
    root = attempt.root_origin
    root_text = f'{type(root).__name__}:{getattr(root, "source", None)}'
    return perennial.Err(Failed(seen=f'{type(attempt.origin).__name__}|{root_text}|{value.label}'))


@shared_task(
    'rr_retries_three_times',
    retry=perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(Failed,)),
    retention=WEEK,
)
async def _retries(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int, Failed]:
    _ = value
    return perennial.Err(Failed(seen=f'attempt {attempt.number}'))


@shared_task('rr_doubles', retention=WEEK)
async def _double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.graph(
    'rr_one_step_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(1,),
)
def _graph(g: perennial.GraphBuilder, data: int) -> perennial.GraphEnd[int]:
    only = g.task('only', _double, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


@perennial.task(
    'rr_keeps_fourteen_days',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(14),
)
async def _keeps_fourteen(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.task(
    'rr_keeps_forever',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.forever(),
)
async def _keeps_forever(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


DEFS = perennial.Definitions(tasks=(_fails, _retries, _double, _keeps_fourteen, _keeps_forever), workflows=(_graph,))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _idle(rt: perennial.TestRuntime) -> None:
    result = await rt.run_until_idle(max_items=500)
    assert isinstance(result, perennial.Ok), result


# --- reruns


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_failed_task_keeps_its_input_has_the_queue_and_the_priority_of_its_task_and_names_the_source_as_its_origin_and_root(
    db_url: str,
) -> None:
    payload = Payload(label='first', numbers=[3, 1, 2])
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, payload, priority=11)
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        first_end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        rerun = await rt.app.rerun(sent.run, reason='after the fix')
        assert isinstance(rerun, perennial.Rerun), rerun
        await _idle(rt)
        end = await rt.app.wait(rerun.run, max_wait=timedelta(seconds=5))
        state = await rt.app.state(rerun.run)
        input_read = await rt.app.input(rerun.run)
        source_state = await rt.app.state(sent.run)
    assert isinstance(first_end, Failed) and first_end.seen.startswith('SentByCaller|SentByCaller'), first_end
    assert isinstance(state, perennial.Found), state
    assert state.value.origin == perennial.RerunOf(source=sent.run.id), state.value.origin
    assert (state.value.task_name, state.value.priority) == ('rr_fails_and_names_its_origin', RERUN_QUEUE_PRIORITY), state.value
    assert getattr(state.value.queue, 'name', None) == 'rr_queue', state.value
    assert isinstance(input_read, perennial.Found) and input_read.value == payload, input_read
    assert isinstance(end, Failed), end
    assert isinstance(source_state, perennial.Found), 'the source run stays as it was'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_body_of_a_rerun_sees_the_source_as_its_origin(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='o', numbers=[]))
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        rerun = await rt.app.rerun(sent.run, reason='origin')
        assert isinstance(rerun, perennial.Rerun), rerun
        await _idle(rt)
        end = await rt.app.wait(rerun.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, Failed) and end.seen.startswith('RerunOf|'), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_rerun_names_the_failed_rerun_as_its_origin_and_as_its_root_origin(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='x', numbers=[]))
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        first = await rt.app.rerun(sent.run, reason='one')
        assert isinstance(first, perennial.Rerun), first
        await _idle(rt)
        second = await rt.app.rerun(first.run, reason='two')
        assert isinstance(second, perennial.Rerun), second
        await _idle(rt)
        state = await rt.app.state(second.run)
        end = await rt.app.wait(second.run, max_wait=timedelta(seconds=5))
    assert isinstance(state, perennial.Found) and state.value.origin == perennial.RerunOf(source=first.run.id), state
    # A rerun starts a new tree: its root origin is the run that it repeats, not the send of the first run.
    assert isinstance(end, Failed) and end.seen == f'RerunOf|RerunOf:{first.run.id}|x', end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_that_is_the_step_of_a_graph_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_graph, 1)
        assert isinstance(started, perennial.Started), started
        await _idle(rt)
        step = await rt.app.step(started.run, 'only', _double)
        assert isinstance(step, perennial.Found), step
        facts = step.value.facts
        assert isinstance(facts, perennial.StepEnded) and isinstance(facts.run, perennial.StepHasRun), step
        assert isinstance(facts.run.run_id, perennial.TaskRunId), step
        step_run = perennial.TaskRunRef.of_id(facts.run.run_id)
        refused = await rt.app.rerun(step_run, reason='a step is not a plain task')
    assert isinstance(refused, perennial.NotRerun), refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_whose_record_retention_dropped_is_refused_as_dropped(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='old', numbers=[]))
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(days=60)), perennial.Ok)
        await _idle(rt)
        refused = await rt.app.rerun(sent.run, reason='too late')
    assert isinstance(refused, perennial.NotRerun) and isinstance(refused.reason, perennial.RunDroppedByRetention), refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_in_a_database_of_another_client_family_is_refused_naming_both_families_and_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='f', numbers=[]))
        assert isinstance(sent, perennial.Sent), sent
        await _idle(rt)
        with psycopg.connect(db_url, autocommit=True) as connection:
            connection.execute("UPDATE perennial.perennial_client_family SET family = 'RUST'")
        created = perennial.AsyncPerennial.create(DEFS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as second_handle:
            refused = await second_handle.rerun(sent.run, reason='other family')
        with psycopg.connect(db_url) as connection:
            runs = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchall()
    assert isinstance(refused, perennial.NotRerun) and isinstance(refused.reason, perennial.DeployError), refused
    assert refused.reason.code is perennial.DeployCode.DATABASE_OF_OTHER_CLIENT_FAMILY, refused
    assert 'RUST' in refused.reason.detail and 'PYTHON' in refused.reason.detail, refused.reason.detail
    assert runs == [(1,)]


# --- attempts


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_attempts_of_a_retried_task_are_listed_in_attempt_order_while_it_waits_and_after_it_ended(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_retries, 1)
        assert isinstance(sent, perennial.Sent), sent
        while_waiting = await rt.app.attempts(sent.run)
        for _ in range(20):
            stepped = await rt.run_next()
            assert isinstance(stepped, perennial.Ok), stepped
            while_waiting = await rt.app.attempts(sent.run)
            if isinstance(while_waiting, perennial.Found) and while_waiting.value:
                break
        for _ in range(3):
            await _idle(rt)
            assert isinstance(await rt.clock.advance(timedelta(seconds=3)), perennial.Ok)
        await _idle(rt)
        ended = await rt.app.attempts(sent.run)
        end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(while_waiting, perennial.Found) and isinstance(ended, perennial.Found), (while_waiting, ended)
    assert [attempt.number for attempt in while_waiting.value] == [1]
    assert [attempt.number for attempt in ended.value] == [1, 2, 3]
    assert all(isinstance(attempt, perennial.AttemptEnded) for attempt in ended.value), ended
    assert isinstance(end, Failed) and end.seen == 'attempt 3', end


# --- sends from the blocking client


def _blocking_app(db_url: str) -> perennial.Perennial:
    created = perennial.Perennial.create(DEFS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    return created.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_blocking_send_stores_the_retention_class_of_its_task_for_seven_days_fourteen_days_and_forever(
    db_url: str,
) -> None:
    async with await _open(db_url):

        def blocking() -> list[_IntSendOutcome]:
            with _blocking_app(db_url) as sync_app:
                return [
                    sync_app.send(_double, 1),
                    sync_app.send(_keeps_fourteen, 2),
                    sync_app.send(_keeps_forever, 3),
                ]

        sent = await asyncio.to_thread(blocking)
        assert all(isinstance(s, perennial.Sent) for s in sent), sent
        with psycopg.connect(db_url) as connection:
            rows = connection.execute(
                'SELECT r.id, c.period_days FROM perennial.perennial_task_runs r '  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
                'JOIN perennial.perennial_retention_classes c USING (retention_class_id) ORDER BY r.sent_at'
            ).fetchall()
    assert [row[1] for row in rows] == [7, 14, None], rows


@pytest.mark.integration
@pytest.mark.asyncio
async def test_threads_that_send_through_one_blocking_client_each_write_their_own_runs_with_unique_ids(
    db_url: str,
) -> None:
    threads, per_thread = 6, 5
    async with await _open(db_url):

        def send_from_threads() -> list[_IntSendOutcome]:
            from concurrent.futures import ThreadPoolExecutor

            with _blocking_app(db_url) as sync_app:

                def one(index: int) -> list[_IntSendOutcome]:
                    return [sync_app.send(_double, index * 100 + n) for n in range(per_thread)]

                with ThreadPoolExecutor(max_workers=threads) as pool:
                    return [outcome for batch in pool.map(one, range(threads)) for outcome in batch]

        outcomes = await asyncio.to_thread(send_from_threads)
        with psycopg.connect(db_url) as connection:
            ((rows,),) = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchall()
    assert all(isinstance(o, perennial.Sent) for o in outcomes), outcomes
    ids = {o.run.id.to_text() for o in outcomes if isinstance(o, perennial.Sent)}
    assert len(ids) == threads * per_thread and rows == threads * per_thread


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_blocking_read_of_a_run_that_does_not_exist_is_not_read_and_later_blocking_calls_still_work(
    db_url: str,
) -> None:
    async with await _open(db_url):

        def blocking() -> tuple[
            perennial.sets.StateReadOutcome[perennial.TaskRunFacts],
            perennial.sets.StateReadOutcome[perennial.TaskRunFacts],
            perennial.sets.DatabaseTimeOutcome,
        ]:
            with _blocking_app(db_url) as sync_app:
                ghost_run: perennial.TaskRunRef[int, int, Never] | None = None
                with psycopg.connect(db_url) as connection:
                    with pytest.raises(RuntimeError):
                        with connection.transaction():
                            ghost = sync_app.transaction(connection).now.send(_double, 1)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # SAFETY: the test calls the send of a transaction the way an application does; the checker cannot match the driver connection or the task to the declared parameter types
                            assert isinstance(ghost, perennial.SentOnCommit), ghost
                            ghost_run = ghost.run
                            raise RuntimeError('roll back: the run never exists')
                kept = sync_app.send(_double, 2)
                assert isinstance(ghost_run, perennial.TaskRunRef) and isinstance(kept, perennial.Sent), (ghost_run, kept)
                return sync_app.state(ghost_run), sync_app.state(kept.run), sync_app.ops.database_time()

        missing, state, database_time = await asyncio.to_thread(blocking)
    assert isinstance(missing, perennial.NotRead), missing
    assert isinstance(state, perennial.Found) and isinstance(database_time, perennial.Found), (state, database_time)
