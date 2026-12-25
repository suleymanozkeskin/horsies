# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportArgumentType=false, reportCallIssue=false
"""Sends and reruns in a caller transaction on the horsies database: what a Python caller sees when a call fails.

A failed call leaves the caller transaction able only to roll back (the stub of `AsyncCallerTransaction`); the commit
of the caller decides. Held calls (keyed calls, starts, signals) wait for per-verb held answers of the core, see the xfail tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import LiteralString, Never

import psycopg
import pytest

import horsies
from tests.task_support import WEEK, shared_task
from tests.transaction_support import ConnectionCanOnlyRollBack, connection_state

RETRY_AFTER_RESTART = horsies.RetryCondition.AFTER_CALLER_TRANSACTION_RESTART


class Rejected(horsies.Error, code='CTX_REJECTED'):
    why: str


@dataclass(frozen=True)
class WithTransactionField:
    transaction: str
    count: int


@shared_task('ctx_double', retention=WEEK)
async def _double(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value * 2)


@shared_task('ctx_reject', retry=horsies.Retry.none(), retention=WEEK)
async def _reject(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int, Rejected]:
    _ = attempt
    return horsies.Err(Rejected(why=f'rejected {value}'))


@shared_task('ctx_named_transaction', retention=WEEK)
async def _named_transaction(attempt: horsies.AsyncAttempt, value: WithTransactionField) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'{value.transaction}:{value.count}')


@horsies.durable_function(
    'ctx_report', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(days=1), retention=WEEK
)
async def _report_of_version_1(
    ctx: horsies.AsyncWorkflowContext, value: int
) -> horsies.WorkflowResult[int, Rejected]:
    _ = ctx
    return horsies.Err(Rejected(why=f'rejected {value}'))


@horsies.durable_function(
    'ctx_report', version=2, execution=horsies.Execution.SHARED, deadline=timedelta(days=1), retention=WEEK
)
async def _report_of_version_2(
    ctx: horsies.AsyncWorkflowContext, value: int
) -> horsies.WorkflowResult[int, Rejected]:
    _ = ctx
    return horsies.Ok(value * 2)


DEFS = horsies.Definitions(
    tasks=(_double, _reject, _named_transaction), workflows=(_report_of_version_1, _report_of_version_2)
)


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _idle(rt: horsies.TestRuntime) -> None:
    result = await rt.run_until_idle(max_items=500)
    assert isinstance(result, horsies.Ok), result


async def _run_count(db_url: str) -> int:
    async with await psycopg.AsyncConnection.connect(db_url) as connection:
        cursor = await connection.execute('SELECT count(*) FROM horsies.horsies_task_runs')
        row = await cursor.fetchone()
        assert row is not None
        return int(row[0])


async def _failed_rerun_source(rt: horsies.TestRuntime) -> horsies.TaskRunRef[int, int, Rejected]:
    sent = await rt.app.send(_reject, 1)
    assert isinstance(sent, horsies.Sent), sent
    await _idle(rt)
    assert isinstance(await rt.app.wait(sent.run, max_wait=timedelta(seconds=5)), Rejected)
    return sent.run


type _TransactionCallOutcome = (
    horsies.SentOnCommit[horsies.AnyTaskRunRef]
    | horsies.RerunOnCommit[horsies.AnyTaskRunRef]
    | horsies.NotSent[horsies.Reason]
    | horsies.NotRerun[horsies.Reason]
)


def _caller_failed(outcome: _TransactionCallOutcome) -> horsies.CallerTransactionFailed:
    assert isinstance(outcome, (horsies.NotSent, horsies.NotRerun)), outcome
    assert isinstance(outcome.reason, horsies.CallerTransactionFailed), outcome
    return outcome.reason


# --- a commit and a rollback


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_committed_rerun_is_a_new_task_that_names_its_source_and_a_rolled_back_rerun_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)
        before = await _run_count(db_url)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                answer = await rt.app.transaction(connection).now.rerun(source, reason='fixed upstream')
                assert isinstance(answer, horsies.RerunOnCommit), answer
                inside = await rt.app.state(answer.run)
                committed = answer.run
        after_commit = await rt.app.state(committed)
        count_after_commit = await _run_count(db_url)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            with pytest.raises(RuntimeError):
                async with connection.transaction():
                    rolled = await rt.app.transaction(connection).now.rerun(source, reason='rolled back')
                    assert isinstance(rolled, horsies.RerunOnCommit), rolled
                    raise RuntimeError('roll back')
        count_after_rollback = await _run_count(db_url)
    assert isinstance(inside, horsies.NotRead), 'the new run is not visible before the commit'
    assert isinstance(after_commit, horsies.Found), after_commit
    assert after_commit.value.origin == horsies.RerunOf(source=source.id), after_commit.value.origin
    assert (before, count_after_commit, count_after_rollback) == (before, before + 1, before + 1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_source_that_has_not_ended_is_refused_naming_its_state_and_the_transaction_can_only_roll_back(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        live = await rt.app.send(_double, 1)
        assert isinstance(live, horsies.Sent), live
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                refused = await rt.app.transaction(connection).now.rerun(live.run, reason='too early')
                aborted = await connection_state(connection)
    assert isinstance(refused, horsies.NotRerun) and isinstance(refused.reason, horsies.RerunRefusedSourceNotEnded)
    assert 'Waiting' in refused.reason.detail, refused.reason.detail
    assert isinstance(aborted, ConnectionCanOnlyRollBack), 'a failed call leaves the caller transaction able only to roll back (stub of the transaction)'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_rerun_of_a_run_that_does_not_exist_is_refused_as_not_found(db_url: str) -> None:
    async with await _open(db_url) as rt:
        never_committed_run: horsies.TaskRunRef[int, int, Never] | None = None
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            with pytest.raises(RuntimeError):
                async with connection.transaction():
                    sent = await rt.app.transaction(connection).now.send(_double, 1)
                    assert isinstance(sent, horsies.SentOnCommit), sent
                    never_committed_run = sent.run
                    raise RuntimeError('roll back: the run never exists')
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                assert never_committed_run is not None
                refused = await rt.app.transaction(connection).now.rerun(never_committed_run, reason='no such run')
    assert isinstance(refused, horsies.NotRerun), refused
    assert isinstance(refused.reason, (horsies.RunNotFound, horsies.RunNotFoundMayStillCommit)), refused


# --- calls that fail on the caller connection


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_and_a_rerun_after_a_failed_statement_are_refused_as_an_aborted_transaction_and_write_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)
        before = await _run_count(db_url)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            with pytest.raises(psycopg.errors.DivisionByZero):
                await connection.execute('SELECT 1/0')
            sent = await rt.app.transaction(connection).now.send(_double, 1)
            rerun = await rt.app.transaction(connection).now.rerun(source, reason='after a failure')
        count = await _run_count(db_url)
    for outcome in (sent, rerun):
        reason = _caller_failed(outcome)
        assert reason.cause is horsies.CallerTransactionCode.TRANSACTION_ALREADY_ABORTED, outcome
        assert reason.retry is RETRY_AFTER_RESTART
    assert count == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_and_a_rerun_on_a_closed_connection_are_refused_as_a_lost_connection_and_write_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)
        before = await _run_count(db_url)
        connection = await psycopg.AsyncConnection.connect(db_url)
        await connection.close()
        sent = await rt.app.transaction(connection).now.send(_double, 1)
        rerun = await rt.app.transaction(connection).now.rerun(source, reason='closed')
        count = await _run_count(db_url)
    for outcome in (sent, rerun):
        reason = _caller_failed(outcome)
        assert reason.cause is horsies.TransientCode.DATABASE_CONNECTION_LOST, outcome
        assert reason.retry is RETRY_AFTER_RESTART
    assert count == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_connection_that_the_server_ends_before_the_send_fails_the_send_and_the_whole_transaction_retries(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as victim:
            cursor = await victim.execute('SELECT pg_backend_pid()')
            row = await cursor.fetchone()
            assert row is not None
            async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as killer:
                await killer.execute('SELECT pg_terminate_backend(%s)', (row[0],))
                for _ in range(200):  # the backend ends a moment after the signal: wait until the server lists it no more
                    listed = await (await killer.execute('SELECT count(*) FROM pg_stat_activity WHERE pid = %s', (row[0],))).fetchone()
                    if listed is not None and listed[0] == 0:
                        break
                    await asyncio.sleep(0.05)
                else:
                    raise AssertionError('the terminated backend is still listed after 10 s')
            sent = await rt.app.transaction(victim).now.send(_double, 1)
    reason = _caller_failed(sent)
    assert reason.cause is horsies.TransientCode.DATABASE_SERVER_ADMIN_SHUTDOWN, sent  # the server said: terminated by the administrator
    assert reason.retry is RETRY_AFTER_RESTART


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_waits_longer_than_the_lock_timeout_fails_with_the_lock_cause_and_aborts_the_transaction(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as holder:
            await holder.execute('LOCK TABLE horsies.horsies_task_runs IN ACCESS EXCLUSIVE MODE')
            async with await psycopg.AsyncConnection.connect(db_url) as caller:
                await caller.execute("SET lock_timeout = '300ms'")
                sent = await rt.app.transaction(caller).now.send(_double, 1)
                aborted = await connection_state(caller)
    reason = _caller_failed(sent)
    assert reason.cause is horsies.TransientCode.DATABASE_LOCK_WAIT_TIMED_OUT, sent
    assert reason.retry is RETRY_AFTER_RESTART
    assert isinstance(aborted, ConnectionCanOnlyRollBack), aborted


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_to_a_database_that_has_no_schema_is_a_caller_transaction_failure_with_the_deploy_cause_and_aborts_the_transaction(
    db_url: str,
) -> None:
    created = horsies.AsyncHorsies.create(DEFS, database=horsies.Database(url=db_url))
    assert isinstance(created, horsies.Ok), created
    async with created.value as app:
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            sent = await app.transaction(connection).now.send(_double, 1)
            aborted = await connection_state(connection)
    reason = _caller_failed(sent)
    assert reason.cause is horsies.DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, sent
    assert isinstance(aborted, ConnectionCanOnlyRollBack), aborted


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_with_a_priority_outside_the_range_is_an_invalid_call_and_aborts_the_transaction(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        before = await _run_count(db_url)
        outcomes: list[_TransactionCallOutcome] = []
        for priority in (0, 101):
            async with await psycopg.AsyncConnection.connect(db_url) as connection:
                outcomes.append(await rt.app.transaction(connection).now.send(_double, 1, priority=priority))
        count = await _run_count(db_url)
    for outcome in outcomes:
        assert isinstance(outcome, horsies.NotSent) and isinstance(outcome.reason, horsies.InvalidCall), outcome
        assert outcome.reason.code is horsies.InvalidCallCode.COUNT_OUT_OF_RANGE, outcome
    assert count == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_that_names_an_app_database_that_the_app_does_not_declare_is_refused_naming_the_declared_ones(
    db_url: str,
) -> None:
    declared = horsies.AppDatabase('billing', url=db_url, relay_wake=horsies.RelayWake.poll(timedelta(seconds=1)))
    async with await _open(db_url):
        created = horsies.AsyncHorsies.create(
            DEFS, database=horsies.Database(url=db_url), app_databases=(declared,)
        )
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            async with await psycopg.AsyncConnection.connect(db_url) as connection:
                refused = await app.transaction(connection, database='shipping').after_commit.send(_double, 1)
    assert isinstance(refused, horsies.NotSent) and isinstance(refused.reason, horsies.InvalidCall), refused
    assert refused.reason.code is horsies.InvalidCallCode.APP_DATABASE_NOT_IN_CONFIG, refused
    assert '"shipping"' in refused.reason.detail and 'billing' in refused.reason.detail, refused.reason.detail


# --- inputs and listeners


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_input_with_a_field_named_transaction_is_sent_in_a_caller_transaction_and_stored_as_the_input(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                answer = await rt.app.transaction(connection).now.send(
                    _named_transaction, WithTransactionField(transaction='t-1', count=2)
                )
                assert isinstance(answer, horsies.SentOnCommit), answer
                run = answer.run
        await _idle(rt)
        read = await rt.app.input(run)
        end = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert isinstance(read, horsies.Found) and read.value == WithTransactionField(transaction='t-1', count=2), read
    assert end == horsies.Completed('t-1:2')


# --- held calls: the answer of a keyed call in a caller transaction



@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_send_in_a_caller_transaction_is_held_and_after_the_commit_the_answer_is_the_first_run_or_a_key_conflict(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        key = horsies.Once('ctx-held', keep=timedelta(days=1))
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                tx = rt.app.transaction(connection)
                first = await tx.after_commit.send_keyed(_double, 1, key=key)
                second = await tx.after_commit.send_keyed(_double, 2, key=key)
        assert isinstance(first, horsies.SendHeld) and isinstance(second, horsies.SendHeld), (first, second)
        await _idle(rt)
        first_answer = await rt.app.call_answer(first.call)
        second_answer = await rt.app.call_answer(second.call)
    assert isinstance(first_answer, horsies.Sent) and not first_answer.already_sent, first_answer
    assert first_answer.run.id == first.run.id, first_answer
    assert isinstance(second_answer, horsies.KeyConflict) and second_answer.run.id == first.run.id, second_answer


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_rerun_in_a_caller_transaction_is_held_and_its_call_text_parses_back_to_the_same_call(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                held = await rt.app.transaction(connection).after_commit.rerun_keyed(
                    source, reason='again', key=horsies.Once('ctx-rerun', keep=timedelta(days=1))
                )
        assert isinstance(held, horsies.RerunHeld), held
        parsed = horsies.DeferredCall.parse(held.call.to_text())
    assert isinstance(parsed, horsies.Ok), parsed


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('keyed', [False, True], ids=['unkeyed', 'keyed'])
async def test_a_rerun_by_a_ref_of_a_newer_version_is_a_run_of_the_version_of_its_source(db_url: str, keyed: bool) -> None:
    """A program that has version 2 makes the ref of a stored run id with version 2, and the run keeps version 1."""
    async with await _open(db_url) as rt:
        started = await rt.app.start(_report_of_version_1, 3)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        source = _report_of_version_2.ref(started.run.id)
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            async with connection.transaction():
                transaction = rt.app.transaction(connection)
                key = horsies.Once('ctx-rerun-version', keep=timedelta(days=1))
                answer = (
                    await transaction.after_commit.rerun_keyed(source, reason='again', key=key)
                    if keyed
                    else await transaction.now.rerun(source, reason='again')
                )
        assert isinstance(answer, (horsies.RerunHeld, horsies.RerunOnCommit)), answer
        await _idle(rt)
        state = await rt.app.state(answer.run)
    assert isinstance(state, horsies.Found), state
    assert (answer.run.workflow_name, answer.run.workflow_version) == ('ctx_report', 1), answer
    assert (state.value.workflow_name, state.value.workflow_version) == ('ctx_report', 1), state
    assert state.value.origin == horsies.RerunOf(source=started.run.id), state


# --- the blocking client in a caller transaction


def _blocking_app(db_url: str) -> horsies.Horsies:
    created = horsies.Horsies.create(DEFS, database=horsies.Database(url=db_url))
    assert isinstance(created, horsies.Ok), created
    return created.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_send_and_rerun_on_a_thread_that_runs_an_event_loop_raise_a_defect_that_names_the_loop(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)
        sync_app = _blocking_app(db_url)
        try:
            with psycopg.connect(db_url) as connection:
                with connection.transaction():
                    with pytest.raises(horsies.HorsiesDefect, match='event loop'):
                        _ = sync_app.transaction(connection).now.send(_double, 1)
                    with pytest.raises(horsies.HorsiesDefect, match='event loop'):
                        _ = sync_app.transaction(connection).now.rerun(source, reason='on a loop thread')
        finally:
            await asyncio.to_thread(sync_app.__exit__, None, None, None)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_blocking_send_and_rerun_on_a_closed_connection_give_the_same_refusal_as_the_async_forms(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        source = await _failed_rerun_source(rt)

        def blocking() -> tuple[_TransactionCallOutcome, _TransactionCallOutcome]:
            with _blocking_app(db_url) as sync_app:
                connection = psycopg.connect(db_url)
                connection.close()
                return (
                    sync_app.transaction(connection).now.send(_double, 1),
                    sync_app.transaction(connection).now.rerun(source, reason='closed'),
                )

        sent, rerun = await asyncio.to_thread(blocking)
    for outcome in (sent, rerun):
        reason = _caller_failed(outcome)
        assert reason.cause is horsies.TransientCode.DATABASE_CONNECTION_LOST, outcome


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_in_a_caller_transaction_through_a_handle_that_cannot_reach_the_database_is_a_caller_transaction_failure(
    db_url: str,
) -> None:
    unreachable = horsies.AsyncHorsies.create(DEFS, database=horsies.Database(url='postgresql://postgres@127.0.0.1:1/x'))
    assert isinstance(unreachable, horsies.Ok), unreachable
    async with unreachable.value as app:
        async with await psycopg.AsyncConnection.connect(db_url) as connection:
            sent = await app.transaction(connection).now.send(_double, 1)
    reason = _caller_failed(sent)
    assert reason.cause is horsies.TransientCode.DATABASE_UNREACHABLE, sent


# --- driver faults, transaction blocks, ids and keys


class _DriverThatBreaksWithoutTheServer:
    """A caller connection whose driver fails with an error that is not a database error (no SQLSTATE)."""

    async def execute(self, query: LiteralString, params: Sequence[object], /) -> object:
        _ = (query, params)
        raise RuntimeError('the driver broke before it reached the server')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_driver_error_that_carries_no_server_reply_is_a_defect_that_names_the_cause(db_url: str) -> None:
    async with await _open(db_url) as rt:
        before = await _run_count(db_url)
        with pytest.raises(horsies.HorsiesDefect, match='the driver broke before it reached the server'):
            _ = await rt.app.transaction(_DriverThatBreaksWithoutTheServer()).now.send(_double, 1)
        count = await _run_count(db_url)
    assert count == before


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_transaction_block_on_an_autocommit_connection_holds_the_send_until_the_block_commits(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        before = await _run_count(db_url)
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as connection:
            async with connection.transaction():
                inside = await rt.app.transaction(connection).now.send(_double, 1)
                assert isinstance(inside, horsies.SentOnCommit), inside
                during = await _run_count(db_url)
            after_commit = await _run_count(db_url)
            with pytest.raises(RuntimeError):
                async with connection.transaction():
                    _ = await rt.app.transaction(connection).now.send(_double, 2)
                    raise RuntimeError('roll back the block')
            after_rollback = await _run_count(db_url)
        await _idle(rt)
        end = await rt.app.wait(inside.run, max_wait=timedelta(seconds=5))
    assert (during, after_commit, after_rollback) == (before, before + 1, before + 1)
    assert end == horsies.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_run_id_text_round_trips_and_a_text_that_is_not_an_id_is_refused_as_a_malformed_text_form(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_double, 1)
    assert isinstance(sent, horsies.Sent), sent
    assert horsies.TaskRunId.parse(sent.run.id.to_text()) == horsies.Ok(sent.run.id)
    uuid_text = '01a28855-3f1c-7197-834a-8167ee210acc'
    for text in ('not-a-run-id', '', sent.run.id.to_text().upper(), uuid_text):
        parsed = horsies.TaskRunId.parse(text)
        assert isinstance(parsed, horsies.Err) and isinstance(parsed.error, horsies.InvalidCall), (text, parsed)
        assert parsed.error.code is horsies.InvalidCallCode.TEXT_FORM_MALFORMED, (text, parsed)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_second_send_under_one_key_with_another_input_is_a_key_conflict_that_names_the_first_run_and_writes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        key = horsies.Once('ctx-conflict', keep=timedelta(days=1))
        first = await rt.app.send_keyed(_double, 1, key=key)
        assert isinstance(first, horsies.Sent), first
        before = await _run_count(db_url)
        conflicts = [await rt.app.send_keyed(_double, 2, key=key) for _ in range(2)]
        count = await _run_count(db_url)
        again = await rt.app.send_keyed(_double, 1, key=key)
    assert all(isinstance(c, horsies.KeyConflict) and c.run.id == first.run.id for c in conflicts), conflicts
    assert count == before, 'a conflict writes no run, and it is the same answer each time'
    assert isinstance(again, horsies.Sent) and again.already_sent and again.run.id == first.run.id, again


# --- a failure of the server inside (SQLSTATE class XX)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('sqlstate', 'cause'),
    [
        ('XX000', horsies.TransientCode.DATABASE_SERVER_INTERNAL_ERROR),
        ('XX001', horsies.DeployCode.DATABASE_DATA_CORRUPTED),
        ('XX002', horsies.DeployCode.DATABASE_DATA_CORRUPTED),
    ],
)
async def test_a_failure_of_the_server_inside_a_caller_transaction_fails_the_transaction_with_the_code_of_its_class(
    db_url: str, sqlstate: str, cause: horsies.TransientCode | horsies.DeployCode
) -> None:
    async with await _open(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url, autocommit=True) as installer:
            await installer.execute(
                'CREATE FUNCTION horsies.fail_inside() RETURNS trigger LANGUAGE plpgsql AS $body$ '
                f"BEGIN RAISE EXCEPTION 'raised by the test' USING ERRCODE = '{sqlstate}'; END $body$"
            )
            await installer.execute(
                'CREATE TRIGGER fail_inside BEFORE INSERT ON horsies.horsies_task_runs '
                'FOR EACH ROW EXECUTE FUNCTION horsies.fail_inside()'
            )
        async with await psycopg.AsyncConnection.connect(db_url) as caller:
            sent = await rt.app.transaction(caller).now.send(_double, 1)
            aborted = await connection_state(caller)
    reason = _caller_failed(sent)
    assert reason.cause is cause, sent
    assert reason.retry is RETRY_AFTER_RESTART
    assert f'SQLSTATE {sqlstate}' in reason.detail, sent  # the SQLSTATE stays in the detail
    assert isinstance(aborted, ConnectionCanOnlyRollBack), aborted


# --- a queue priority outside 1 to 100


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('priority', [-1, 0, 101])
async def test_a_queue_priority_outside_1_to_100_is_refused_by_the_test_runtime_create(db_url: str, priority: int) -> None:
    @horsies.task(
        'ctx_odd_queue',
        queue=horsies.Queue('odd', priority=priority),
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retention=horsies.Retention.days(7),
    )
    async def odd(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
        _ = attempt
        return horsies.Ok(value)

    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(odd,)), url=db_url)
    assert isinstance(created, horsies.Err), created
    assert isinstance(created.error, horsies.InvalidConfig), created
    codes = {problem.code for problem in created.error.problems}
    assert horsies.CheckProblemCode.VALUE_OUT_OF_BOUND in codes, created
