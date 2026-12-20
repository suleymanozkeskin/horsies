# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Reruns of failed task runs, the order of attempts, and sends from the blocking client."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import psycopg
import pytest

import horsies
from tests.task_support import WEEK, shared_task

Q_RERUN = horsies.Queue('rr_queue', priority=7)

type _IntSendOutcome = horsies.SendOutcome[horsies.TaskRunRef[int, int, Never]]


class Failed(horsies.Error, code='RR_FAILED'):
    seen: str


@dataclass(frozen=True)
class Payload:
    label: str
    numbers: list[int]


@shared_task('rr_fails_and_names_its_origin', queue=Q_RERUN, retention=WEEK)
async def _fails(attempt: horsies.AsyncAttempt, value: Payload) -> horsies.TaskResult[int, Failed]:
    root = attempt.root_origin
    root_text = f'{type(root).__name__}:{getattr(root, "source", None)}'
    return horsies.Err(Failed(seen=f'{type(attempt.origin).__name__}|{root_text}|{value.label}'))


@shared_task(
    'rr_retries_three_times',
    retry=horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=(Failed,)),
    retention=WEEK,
)
async def _retries(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int, Failed]:
    _ = value
    return horsies.Err(Failed(seen=f'attempt {attempt.number}'))


@shared_task('rr_doubles', retention=WEEK)
async def _double(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value * 2)


@horsies.graph(
    'rr_one_step_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=30),
    retention=horsies.Retention.days(7),
    check_inputs=(1,),
)
def _graph(g: horsies.GraphBuilder, data: int) -> horsies.GraphEnd[int]:
    only = g.task('only', _double, data)
    return g.end(output=only, completes_when=horsies.AllOf(only))


@horsies.task(
    'rr_keeps_fourteen_days',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(14),
)
async def _keeps_fourteen(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


@horsies.task(
    'rr_keeps_forever',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.forever(),
)
async def _keeps_forever(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


DEFS = horsies.Definitions(tasks=(_fails, _retries, _double, _keeps_fourteen, _keeps_forever), workflows=(_graph,))


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _idle(rt: horsies.TestRuntime) -> None:
    result = await rt.run_until_idle(max_steps=500)
    assert isinstance(result, horsies.Ok), result


# --- reruns


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_failed_task_keeps_its_input_queue_and_priority_and_names_the_source_as_its_origin_and_root(
    db_url: str,
) -> None:
    payload = Payload(label='first', numbers=[3, 1, 2])
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, payload, priority=11)
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        first_end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
        rerun = await rt.app.rerun(sent.run, reason='after the fix')
        assert isinstance(rerun, horsies.Rerun), rerun
        await _idle(rt)
        end = await rt.app.wait(rerun.run, max_wait=timedelta(seconds=5))
        state = await rt.app.state(rerun.run)
        input_read = await rt.app.input(rerun.run)
        source_state = await rt.app.state(sent.run)
    assert isinstance(first_end, Failed) and first_end.seen.startswith('SentByCaller|SentByCaller'), first_end
    assert isinstance(state, horsies.Found), state
    assert state.value.origin == horsies.RerunOf(source=sent.run.id), state.value.origin
    assert (state.value.task_name, state.value.priority) == ('rr_fails_and_names_its_origin', 11), state.value
    assert getattr(state.value.queue, 'name', None) == 'rr_queue', state.value
    assert isinstance(input_read, horsies.Found) and input_read.value == payload, input_read
    assert isinstance(end, Failed), end
    assert isinstance(source_state, horsies.Found), 'the source run stays as it was'


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason='origin of a rerun: app.state(rerun).origin is RerunOf(source), but attempt.origin in the body of the '
    'rerun is SentByCaller (and root_origin SentByCaller with no source)',
)
async def test_the_body_of_a_rerun_sees_the_source_as_its_origin(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='o', numbers=[]))
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        rerun = await rt.app.rerun(sent.run, reason='origin')
        assert isinstance(rerun, horsies.Rerun), rerun
        await _idle(rt)
        end = await rt.app.wait(rerun.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, Failed) and end.seen.startswith('RerunOf|'), end


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason='rerun of a rerun: the rerun call answers Rerun, then run_until_idle raises HorsiesDefect '
    '"TestRuntimeStepFailed" (a core panic); the rerun of the first failed run, made after it, runs',
)
async def test_a_rerun_of_a_rerun_names_the_failed_rerun_as_its_origin_and_keeps_the_first_origin_as_its_root(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='x', numbers=[]))
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        first = await rt.app.rerun(sent.run, reason='one')
        assert isinstance(first, horsies.Rerun), first
        await _idle(rt)
        second = await rt.app.rerun(first.run, reason='two')
        assert isinstance(second, horsies.Rerun), second
        await _idle(rt)
        state = await rt.app.state(second.run)
        end = await rt.app.wait(second.run, max_wait=timedelta(seconds=5))
    assert isinstance(state, horsies.Found) and state.value.origin == horsies.RerunOf(source=first.run.id), state
    assert isinstance(end, Failed) and end.seen.startswith('RerunOf|SentByCaller'), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_that_is_the_step_of_a_graph_is_refused(db_url: str) -> None:
    async with await _open(db_url) as rt:
        started = await rt.app.start(_graph, 1)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        step = await rt.app.step(started.run, 'only', _double)
        assert isinstance(step, horsies.Found), step
        facts = step.value.facts
        assert isinstance(facts, horsies.StepEnded) and isinstance(facts.run, horsies.StepHasRun), step
        assert isinstance(facts.run.run, horsies.TaskRunId), step
        step_run = horsies.TaskRunRef.of_id(facts.run.run)
        refused = await rt.app.rerun(step_run, reason='a step is not a plain task')
    assert isinstance(refused, horsies.NotRerun), refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_whose_record_retention_dropped_is_refused_as_dropped(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='old', numbers=[]))
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(days=60)), horsies.Ok)
        await _idle(rt)
        refused = await rt.app.rerun(sent.run, reason='too late')
    assert isinstance(refused, horsies.NotRerun) and isinstance(refused.reason, horsies.RunDroppedByRetention), refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_in_a_database_of_another_client_family_is_refused_naming_both_families_and_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_fails, Payload(label='f', numbers=[]))
        assert isinstance(sent, horsies.Sent), sent
        await _idle(rt)
        with psycopg.connect(db_url, autocommit=True) as connection:
            connection.execute("UPDATE horsies.horsies_client_family SET family = 'RUST'")
        created = horsies.AsyncHorsies.create(DEFS, database=horsies.Database(url=db_url))
        assert isinstance(created, horsies.Ok), created
        async with created.value as second_handle:
            refused = await second_handle.rerun(sent.run, reason='other family')
        with psycopg.connect(db_url) as connection:
            runs = connection.execute('SELECT count(*) FROM horsies.horsies_task_runs').fetchall()
    assert isinstance(refused, horsies.NotRerun) and isinstance(refused.reason, horsies.DeployError), refused
    assert refused.reason.code is horsies.DeployCode.DATABASE_OF_OTHER_CLIENT_FAMILY, refused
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
        assert isinstance(sent, horsies.Sent), sent
        while_waiting = await rt.app.attempts(sent.run)
        for _ in range(20):
            stepped = await rt.step()
            assert isinstance(stepped, horsies.Ok), stepped
            while_waiting = await rt.app.attempts(sent.run)
            if isinstance(while_waiting, horsies.Found) and while_waiting.value:
                break
        for _ in range(3):
            await _idle(rt)
            assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        ended = await rt.app.attempts(sent.run)
        end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(while_waiting, horsies.Found) and isinstance(ended, horsies.Found), (while_waiting, ended)
    assert [attempt.number for attempt in while_waiting.value] == [1]
    assert [attempt.number for attempt in ended.value] == [1, 2, 3]
    assert all(isinstance(attempt, horsies.AttemptEnded) for attempt in ended.value), ended
    assert isinstance(end, Failed) and end.seen == 'attempt 3', end


# --- sends from the blocking client


def _blocking_app(db_url: str) -> horsies.Horsies:
    created = horsies.Horsies.create(DEFS, database=horsies.Database(url=db_url))
    assert isinstance(created, horsies.Ok), created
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
        assert all(isinstance(s, horsies.Sent) for s in sent), sent
        with psycopg.connect(db_url) as connection:
            rows = connection.execute(
                'SELECT r.id, c.period_days FROM horsies.horsies_task_runs r '  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
                'JOIN horsies.horsies_retention_classes c USING (retention_class_id) ORDER BY r.sent_at'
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
            ((rows,),) = connection.execute('SELECT count(*) FROM horsies.horsies_task_runs').fetchall()
    assert all(isinstance(o, horsies.Sent) for o in outcomes), outcomes
    ids = {o.run.id.to_text() for o in outcomes if isinstance(o, horsies.Sent)}
    assert len(ids) == threads * per_thread and rows == threads * per_thread


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_blocking_read_of_a_run_that_does_not_exist_is_not_read_and_later_blocking_calls_still_work(
    db_url: str,
) -> None:
    async with await _open(db_url):

        def blocking() -> tuple[
            horsies.StateReadOutcome[horsies.TaskRunState],
            horsies.StateReadOutcome[horsies.TaskRunState],
            horsies.DatabaseTimeOutcome,
        ]:
            with _blocking_app(db_url) as sync_app:
                ghost_run: horsies.TaskRunRef[int, int, Never] | None = None
                with psycopg.connect(db_url) as connection:
                    with pytest.raises(RuntimeError):
                        with connection.transaction():
                            ghost = sync_app.transaction(connection).send(_double, 1)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # SAFETY: the test calls the send of a transaction the way an application does; the checker cannot match the driver connection or the task to the declared parameter types
                            assert isinstance(ghost, horsies.SentOnCommit), ghost
                            ghost_run = ghost.run
                            raise RuntimeError('roll back: the run never exists')
                kept = sync_app.send(_double, 2)
                assert isinstance(ghost_run, horsies.TaskRunRef) and isinstance(kept, horsies.Sent), (ghost_run, kept)
                return sync_app.state(ghost_run), sync_app.state(kept.run), sync_app.ops.database_time()

        missing, state, database_time = await asyncio.to_thread(blocking)
    assert isinstance(missing, horsies.NotRead), missing
    assert isinstance(state, horsies.Found) and isinstance(database_time, horsies.Found), (state, database_time)
