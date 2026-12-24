"""Real-PostgreSQL integration tests on `TestRuntime`, blocking `Horsies`, and `in_caller_transaction`."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import psycopg
import pytest

import horsies

Q_MAIN = horsies.Queue('main', priority=1)
Q_WF = horsies.Queue('wf', priority=2)
PROGRESS = horsies.PublishedValue('progress', int)
CAP_REFUSE = horsies.RunLimit('cap_refuse', initial_max_open=1, when_full=horsies.WhenFull.REFUSE)


class _TempErr(horsies.Error, code='TEMP_ERR'):
    reason: str


class _PermErr(horsies.Error, code='PERM_ERR'):
    number: int


@horsies.signal('test.approve', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class _ApproveSignal(horsies.Signal[str]):
    reviewer: str


@dataclass(frozen=True)
class _SumIn:
    values: tuple[int, ...]


@dataclass(frozen=True)
class _OutcomeSumIn:
    outcomes: tuple[horsies.NodeOutcome[int, _PermErr], ...]


@horsies.task(
    'echo_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    published=(PROGRESS,),
)
async def _echo_task(attempt: horsies.AsyncAttempt, text: str) -> horsies.TaskResult[str]:
    await attempt.publish(PROGRESS, 50)
    await attempt.output.write(f'chunk:{text}'.encode('utf-8'))
    await attempt.publish(PROGRESS, 100)
    return horsies.Ok(f'echo:{text}:att={attempt.number}:tok={attempt.fencing_token}')


@horsies.task(
    'flaky_retry_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.fixed(
        max_attempts=3,
        delay=timedelta(seconds=2, milliseconds=500),
        on=(_TempErr, *horsies.PROCESS_LOSS_CODES),
    ),
    retention=horsies.Retention.days(7),
)
async def _flaky_retry_task(attempt: horsies.AsyncAttempt, fail_until: int) -> horsies.TaskResult[int, _TempErr]:
    if attempt.number < fail_until:
        return horsies.Err(_TempErr(reason=f'fail-{attempt.number}'))
    return horsies.Ok(attempt.number)


_RERUN_ATTEMPTS: list[int] = []


@horsies.task(
    'fail_once_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _fail_once_task(attempt: horsies.AsyncAttempt, token: str) -> horsies.TaskResult[str, _PermErr]:
    _ = attempt
    _RERUN_ATTEMPTS.append(1)
    if len(_RERUN_ATTEMPTS) == 1:
        return horsies.Err(_PermErr(number=422))
    return horsies.Ok(f'recovered:{token}')


@horsies.task(
    'limited_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    run_limit=CAP_REFUSE,
)
async def _limited_task(attempt: horsies.AsyncAttempt, val: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(val)


@horsies.task(
    'double_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _double_task(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _PermErr]:
    _ = attempt
    if x < 0:
        return horsies.Err(_PermErr(number=400))
    return horsies.Ok(x * 2)


@horsies.task(
    'sum_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _sum_task(attempt: horsies.AsyncAttempt, data: _SumIn) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(sum(data.values))


@horsies.task(
    'sum_outcomes_task',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _sum_outcomes_task(attempt: horsies.AsyncAttempt, data: _OutcomeSumIn) -> horsies.TaskResult[int]:
    _ = attempt
    total = 0
    for item in data.outcomes:
        if isinstance(item, horsies.Completed):
            total += item.value
    return horsies.Ok(total)


@horsies.database_step_task(
    'db_step_add',
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
)
async def _db_step_add(tx: horsies.AsyncCallerTransaction, x: int) -> horsies.TaskResult[int]:
    rows = await tx.connection.execute('SELECT $1::int + 100', (x,))
    # SAFETY: the executed SELECT on a plain connection returns its rows as a list of tuples
    rows_list = cast('list[tuple[object, ...]]', rows)
    assert len(rows_list) == 1
    # SAFETY: the one row of `SELECT $1::int + 100` holds one int column
    value = cast('int', rows_list[0][0])
    return horsies.Ok(int(value))


@horsies.durable_function(
    'child_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _child_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    res = await ctx.run_step(_double_task, x)
    assert isinstance(res, horsies.Completed), res
    return horsies.Ok(res.value + 1)


@horsies.durable_function(
    'parent_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    signals=(_ApproveSignal,),
    published=(PROGRESS,),
    patches=(horsies.Patch('v1-extra'),),
)
async def _parent_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[str]:
    await ctx.publish(PROGRESS, 10)
    db_res = await ctx.run_database_step(_db_step_add, x)
    assert isinstance(db_res, horsies.Completed), db_res
    rec = await ctx.record(lambda: f'rec-{x}')
    assert isinstance(rec, horsies.Ok)
    patched = await ctx.patch_applies(horsies.Patch('v1-extra'))
    child_res = await ctx.run_child(_child_flow, x, deadline=timedelta(minutes=5))
    assert isinstance(child_res, horsies.Completed), child_res
    match await ctx.wait_first(_ApproveSignal.arrival(match_key=f'k-{x}'), until=timedelta(hours=2)):
        case horsies.First(horsies.SignalReceived(payload=_ApproveSignal(reviewer=rev)) as sig):
            await ctx.reply(sig, f'ack:{rev}')
        case _:
            return horsies.Ok('timed-out')
    await ctx.sleep(timedelta(minutes=5))
    await ctx.publish(PROGRESS, 100)
    return horsies.Ok(f'db={db_res.value}:child={child_res.value}:rec={rec.value}:p={patched}:rev={rev}')


@horsies.graph(
    'fanout_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    check_inputs=(_SumIn(values=(1, 2)),),
)
def _fanout_graph(b: horsies.GraphBuilder, data: _SumIn) -> horsies.GraphEnd[int]:
    nodes = [
        b.task(
            f'item_{i}',
            _double_task,
            v,
            deadline=horsies.Deadline.first_attempt(timedelta(minutes=5)),
        )
        for i, v in enumerate(data.values)
    ]
    agg = b.task(
        'agg',
        _sum_outcomes_task,
        _OutcomeSumIn(outcomes=horsies.outcomes_of(nodes)),
        waits_for=horsies.AllOf(*(n.ended() for n in nodes)) if nodes else None,
    )
    return b.end(output=agg, completes_when=horsies.AllOf(agg))


@dataclass(frozen=True)
class _DbTxCallIn:
    commit: bool


@dataclass(frozen=True)
class _DbTxCallOut:
    sent_task_id: str


_ROLLED_BACK_DB_STEP_IDS: list[str] = []


@horsies.database_step_task(
    'db_step_caller_ops',
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
)
async def _db_step_caller_ops(
    tx: horsies.AsyncCallerTransaction, data: _DbTxCallIn
) -> horsies.TaskResult[_DbTxCallOut, _PermErr]:
    rows = await tx.connection.execute('SELECT 1', ())
    # SAFETY: the executed SELECT on a plain connection returns its rows as a list with one row
    rows_list = cast('list[tuple[object, ...]]', rows)
    assert len(rows_list) == 1
    sent = await tx.now.send(_double_task, 17)
    assert isinstance(sent, horsies.SentOnCommit), f'tx.now.send failed: {sent}'
    sent_id = sent.run.id.to_text()

    if not data.commit:
        _ROLLED_BACK_DB_STEP_IDS.append(sent_id)
        return horsies.Err(_PermErr(number=503))
    return horsies.Ok(_DbTxCallOut(sent_task_id=sent_id))


@horsies.durable_function(
    'db_step_tx_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _db_step_tx_flow(
    ctx: horsies.AsyncWorkflowContext, data: _DbTxCallIn
) -> horsies.WorkflowResult[_DbTxCallOut | None]:
    res = await ctx.run_database_step(_db_step_caller_ops, data)
    match res:
        case horsies.Completed(value):
            return horsies.Ok(value)
        case _PermErr():
            return horsies.Ok(None)
        case horsies.NotCompleted() as failure:
            return failure


@horsies.durable_function(
    'observer_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    waits_on=(_echo_task,),
)
async def _observer_flow(ctx: horsies.AsyncWorkflowContext, tag: str) -> horsies.WorkflowResult[str]:
    sent = await ctx.send(_echo_task, tag, retention=horsies.Retention.days(7))
    assert isinstance(sent, horsies.Sent), f'ctx.send failed: {sent}'
    run_ref = sent.run
    ended = await ctx.wait_first(horsies.ChangeOf.end(run_ref), until=timedelta(minutes=5))
    assert isinstance(ended, horsies.First) and isinstance(ended.value, horsies.Completed), f'ChangeOf.end failed: {ended}'
    st = await ctx.state(run_ref)
    assert isinstance(st, horsies.Found) and isinstance(st.value.state, horsies.RunEnded)
    pub = await ctx.published(run_ref, PROGRESS)
    assert isinstance(pub, horsies.Published) and pub.value == 100
    return horsies.Ok(f'obs={ended.value.value}:pub={pub.value}')


@horsies.graph(
    'nested_join_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    check_inputs=(_SumIn(values=(1, 2, 3)),),
)
def _nested_join_graph(b: horsies.GraphBuilder, data: _SumIn) -> horsies.GraphEnd[int]:
    n0 = b.task('n0', _double_task, data.values[0])
    n1 = b.task('n1', _double_task, data.values[1])
    n2 = b.task('n2', _double_task, data.values[2])
    agg = b.task(
        'agg',
        _double_task,
        8,
        waits_for=horsies.AllOf(horsies.AnyOf(n0, n1), n2),
    )
    gate = b.join(
        'gate',
        horsies.QuorumOf(2, horsies.AnyOf(n0, n1), horsies.AllOf(n1, n2), agg),
    )
    return b.end(output=agg, completes_when=horsies.AllOf(agg, gate))


_ALL_DEFS = horsies.Definitions(
    tasks=(
        _echo_task,
        _flaky_retry_task,
        _fail_once_task,
        _limited_task,
        _double_task,
        _sum_task,
        _sum_outcomes_task,
        _db_step_add,
        _db_step_caller_ops,
    ),
    workflows=(_child_flow, _parent_flow, _fanout_graph, _nested_join_graph, _db_step_tx_flow, _observer_flow),
)


async def _open_rt(db_url: str, defs: horsies.Definitions = _ALL_DEFS) -> horsies.TestRuntime:
    res = await horsies.TestRuntime.create(defs, url=db_url)
    assert isinstance(res, horsies.Ok), f'TestRuntime.create failed: {res}'
    return res.value


async def _quarantine_detail(rt: horsies.TestRuntime, run: horsies.AnyWorkflowRunRef) -> str:
    """The quarantine reason and detail of a workflow run, for an assertion message; empty when it is not quarantined."""
    state = await rt.app.state(run)
    if not isinstance(state, horsies.Found):
        return f'state not read: {state!r}'
    status = state.value.state
    if isinstance(status, (horsies.WorkflowRunQuarantined, horsies.WorkflowRunQuarantinedWhilePaused)):
        return f'{status.quarantine.reason}: {status.quarantine.detail}'
    return ''


async def _idle(rt: horsies.TestRuntime) -> None:
    res = await rt.run_until_idle(max_items=500)
    assert isinstance(res, horsies.Ok), f'run_until_idle failed: {res}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_task_send_wait_state_and_once(db_url: str) -> None:
    """Task send, wait, state, input, `Once` replay, `KeyConflict`, `run_for_key`, and `send_batch` work on PG."""
    async with await _open_rt(db_url) as rt:
        key = horsies.Once('echo-key-1', keep=timedelta(minutes=5))
        s1 = await rt.app.send_keyed(_echo_task, 'hello', key=key)
        assert isinstance(s1, horsies.Sent) and not s1.already_sent
        run_ref = s1.run

        # Same key + same input -> the same run, `already_sent`.
        s2 = await rt.app.send_keyed(_echo_task, 'hello', key=key)
        assert isinstance(s2, horsies.Sent) and s2.already_sent
        assert s2.run.id == run_ref.id

        # Same key + different input -> KeyConflict.
        s3 = await rt.app.send_keyed(_echo_task, 'different', key=key)
        assert isinstance(s3, horsies.KeyConflict)
        assert s3.run.id == run_ref.id

        # Lookup by key.
        found = await rt.app.run_for_key(_echo_task, 'echo-key-1')
        assert isinstance(found, horsies.Found) and found.value.run.id == run_ref.id

        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Completed) and res.value.startswith('echo:hello:att=1:')

        st = await rt.app.state(run_ref)
        assert isinstance(st, horsies.Found) and isinstance(st.value.state, horsies.RunEnded)
        inp = await rt.app.input(run_ref)
        assert isinstance(inp, horsies.Found) and inp.value == 'hello'

        # Batch send.
        batch_res = await rt.app.send_batch(
            _double_task,
            (
                horsies.SendItem(3),
                horsies.SendItem(4),
            ),
        )
        assert isinstance(batch_res, horsies.BatchSent)
        await _idle(rt)
        w0 = await rt.app.wait(batch_res.answers[0].run, max_wait=timedelta(seconds=5))
        w1 = await rt.app.wait(batch_res.answers[1].run, max_wait=timedelta(seconds=5))
        assert isinstance(w0, horsies.Completed) and w0.value == 6
        assert isinstance(w1, horsies.Completed) and w1.value == 8


@pytest.mark.integration
@pytest.mark.asyncio
async def test_attempt_facts_output_and_publish(db_url: str) -> None:
    """Attempt facts, published values, and streamed output chunks are readable via `AsyncHorsies`."""
    async with await _open_rt(db_url) as rt:
        sent = await rt.app.send(_echo_task, 'stream')
        assert isinstance(sent, horsies.Sent)
        run_ref = sent.run
        await _idle(rt)

        pub = await rt.app.published(run_ref, PROGRESS)
        assert isinstance(pub, horsies.Published) and pub.value == 100

        out = await rt.app.wait_output(run_ref, after=None, max_wait=timedelta(seconds=5))
        assert isinstance(out, horsies.OutputRead), out
        assert any(chunk.data == b'chunk:stream' for chunk in out.chunks)

        attempts = await rt.app.attempts(run_ref)
        assert isinstance(attempts, horsies.Found)
        assert len(attempts.value) == 1
        assert attempts.value[0].number == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_task_retries_deadlines_and_limits(db_url: str) -> None:
    """Microsecond retries advance on virtual clock, deadlines expire, and `REFUSE` run limits reject."""
    async with await _open_rt(db_url) as rt:
        # Microsecond retry: fails attempt 1 and 2, succeeds attempt 3.
        sent = await rt.app.send(_flaky_retry_task, 3)
        assert isinstance(sent, horsies.Sent)
        run_ref = sent.run
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=3)), horsies.Ok)
        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Completed) and res.value == 3

        # RunLimit REFUSE: 1st waits while not executed, 2nd is refused with RunLimitFull.
        l1 = await rt.app.send(_limited_task, 1)
        assert isinstance(l1, horsies.Sent)
        l2 = await rt.app.send(_limited_task, 2)
        assert isinstance(l2, horsies.NotSent) and isinstance(l2.reason, horsies.RunLimitFull)
        await _idle(rt)

        # Deadline expiry when queue is paused and clock jumps past deadline.
        assert isinstance(await rt.app.queues.pause('main', reason='test deadline'), horsies.Applied)
        dl_sent = await rt.app.send(
            _double_task,
            5,
            deadline=horsies.Deadline.first_attempt(timedelta(seconds=10)),
        )
        assert isinstance(dl_sent, horsies.Sent)
        assert isinstance(await rt.clock.advance(timedelta(seconds=20)), horsies.Ok)
        await _idle(rt)
        dl_res = await rt.app.wait(dl_sent.run, max_wait=timedelta(seconds=5))
        assert isinstance(dl_res, horsies.NotCompleted) and isinstance(dl_res.reason, horsies.DeadlinePassed)
        assert isinstance(await rt.app.queues.resume('main', reason='done'), horsies.Applied)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fault_that_never_happened_is_a_defect_at_the_end_of_the_runtime(db_url: str) -> None:
    with pytest.raises(horsies.HorsiesDefect, match='crash point AFTER_QUARANTINE_COMMIT; no SIGNAL call lost its reply'):
        async with await _open_rt(db_url) as rt:
            rt.crash_at(horsies.CrashPoint.AFTER_QUARANTINE_COMMIT)
            rt.lose_next_reply(horsies.CallName.SIGNAL)
            assert isinstance(await rt.app.send(_double_task, 5), horsies.Sent)
            await _idle(rt)
    replaced = await _open_rt(db_url)
    replaced.crash_at(horsies.CrashPoint.AFTER_QUARANTINE_COMMIT)
    replaced.crash_at(horsies.CrashPoint.AFTER_CLAIM_COMMIT)
    assert isinstance(await replaced.app.send(_double_task, 5), horsies.Sent)
    await _idle(replaced)
    with pytest.raises(horsies.HorsiesDefect, match='the crash point AFTER_QUARANTINE_COMMIT') as raised:
        await replaced.close()
    assert 'AFTER_CLAIM_COMMIT' not in raised.value.cause
    await replaced.close()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_test_that_failed_keeps_its_own_exception_when_a_fault_never_happened(
    db_url: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(AssertionError, match='planned'):
        async with await _open_rt(db_url) as rt:
            rt.crash_at(horsies.CrashPoint.AFTER_QUARANTINE_COMMIT)
            raise AssertionError('planned')
    assert 'the crash point AFTER_QUARANTINE_COMMIT' in capsys.readouterr().err


@pytest.mark.integration
@pytest.mark.asyncio
async def test_crash_and_lost_reply_repeat(db_url: str) -> None:
    """`crash_at`, `lose_next_reply` (repaired in the call), `lose_worker`, and `with_body` stand-ins work end-to-end."""
    async with await _open_rt(db_url) as rt:
        rt.crash_at(horsies.CrashPoint.AFTER_CLAIM_COMMIT)
        rt.lose_next_reply(horsies.CallName.SEND)
        s = await rt.app.send(_flaky_retry_task, 1)
        # The reply is lost once: the in-call repair repeats the call and the
        # app sees the success.
        assert isinstance(s, horsies.Sent), s
        run_ref = s.run

        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=5)), horsies.Ok)
        await _idle(rt)
        assert isinstance(await rt.lose_worker(), horsies.Ok)
        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Completed) and res.value >= 1

        # Stand-in body override.
        async def _stand_in(attempt: horsies.AsyncAttempt, text: str) -> horsies.TaskResult[str]:
            _ = attempt
            return horsies.Ok(f'stub:{text}')

        rt.with_body(_echo_task, _stand_in)
        s2 = await rt.app.send(_echo_task, 'abc')
        assert isinstance(s2, horsies.Sent)
        await _idle(rt)
        r2 = await rt.app.wait(s2.run, max_wait=timedelta(seconds=5))
        assert isinstance(r2, horsies.Completed) and r2.value == 'stub:abc'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_workflow_features(db_url: str) -> None:
    """Durable workflow executes db step, record, patch, child workflow, signal + reply, publish, and sleep."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_parent_flow, 7)
        assert isinstance(started, horsies.Started)
        wf_ref = started.run
        await _idle(rt)

        sig_res = await rt.app.signal(wf_ref, _ApproveSignal(reviewer='alice'), match_key='k-7')
        assert isinstance(sig_res, horsies.Signaled)
        await _idle(rt)

        reply = await rt.app.wait_reply(sig_res.sent, max_wait=timedelta(seconds=5))
        assert isinstance(reply, horsies.Replied), await _quarantine_detail(rt, wf_ref)
        assert reply.value == 'ack:alice'

        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), horsies.Ok)
        await _idle(rt)

        wf_end = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(wf_end, horsies.Completed)
        assert wf_end.value == 'db=107:child=15:rec=rec-7:p=True:rev=alice'

        pub = await rt.app.published(wf_ref, PROGRESS)
        assert isinstance(pub, horsies.Published) and pub.value == 100


@pytest.mark.integration
@pytest.mark.asyncio
async def test_graph_workflow_features(db_url: str) -> None:
    """Graph workflow fans out tasks with deadlines and fans in mixed `Ok` and `Err` outcomes."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_fanout_graph, _SumIn(values=(3, -1, 5)))
        assert isinstance(started, horsies.Started)
        wf_ref = started.run
        await _idle(rt)

        wf_end = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(wf_end, horsies.Completed)
        # 3*2 + (err ignored) + 5*2 = 16
        assert wf_end.value == 16

        # Nested join tree: AllOf(AnyOf(n0, n1), n2) + QuorumOf JoinNode: n0 fails (-1), n1 & n2 succeed -> Ok(16).
        nested_ok = await rt.app.start(_nested_join_graph, _SumIn(values=(-1, 3, 5)))
        assert isinstance(nested_ok, horsies.Started)
        await _idle(rt)
        nested_ok_end = await rt.app.wait(nested_ok.run, max_wait=timedelta(seconds=5))
        assert isinstance(nested_ok_end, horsies.Completed)
        assert nested_ok_end.value == 16

        # Nested join tree failure propagation: n0 and n1 both fail -> AnyOf fails -> agg skipped -> EndJoinNotMet.
        nested_fail = await rt.app.start(_nested_join_graph, _SumIn(values=(-1, -2, 5)))
        assert isinstance(nested_fail, horsies.Started)
        await _idle(rt)
        nested_fail_end = await rt.app.wait(nested_fail.run, max_wait=timedelta(seconds=5))
        assert isinstance(nested_fail_end, horsies.NotCompleted)
        assert isinstance(nested_fail_end.reason, horsies.EndJoinNotMet)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_queues_limits_schedules_and_feed(db_url: str) -> None:
    """Ops reads, queues, limits, schedules, and feed register/read/unregister work end-to-end."""
    async with await _open_rt(db_url) as rt:
        now_res = await rt.app.ops.database_time()
        assert isinstance(now_res, horsies.Found)

        reg = await rt.app.feed.register('reader-1', start=horsies.FeedStart.OLDEST, max_lag=timedelta(hours=1))
        assert isinstance(reg, horsies.ReaderRegistered)

        sent = await rt.app.send(_double_task, 9)
        assert isinstance(sent, horsies.Sent)
        await _idle(rt)

        pos = await rt.app.feed.current_position()
        assert isinstance(pos, horsies.Found)

        win = await rt.app.feed.read('reader-1', after=reg.position, max_wait=timedelta(seconds=2))
        assert isinstance(win, (horsies.FeedWindow, horsies.FeedEmpty))
        if isinstance(win, horsies.FeedWindow):
            assert len(win.events) >= 1

        unreg = await rt.app.feed.unregister('reader-1')
        assert isinstance(unreg, horsies.ReaderRemoved)

        # Queues pause / state / resume.
        assert isinstance(await rt.app.queues.pause('main', reason='maint'), horsies.Applied)
        qs = await rt.app.queues.state('main')
        assert isinstance(qs, horsies.Found) and qs.value.state is horsies.QueueStateCode.PAUSED
        assert isinstance(await rt.app.queues.resume('main', reason='done'), horsies.Applied)

        # Limits set_max_open & list_runs.
        changed = await rt.app.limits.set_max_open('cap_refuse', max_open=3, reason='bump')
        assert isinstance(changed, horsies.MaxOpenChanged) and changed.max_open == 3
        lr = await rt.app.limits.list_runs('cap_refuse', key=None, page_size=10)
        assert isinstance(lr, horsies.Found)

        # Schedules create / pause / resume / fire / remove.
        sc = await rt.app.schedules.create(
            'dyn-sched',
            _double_task,
            4,
            pattern=horsies.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='create-test',
        )
        assert isinstance(sc, horsies.ScheduleCreated)
        assert isinstance(await rt.app.schedules.pause('dyn-sched', reason='hold'), horsies.Applied)
        assert isinstance(await rt.app.schedules.resume('dyn-sched', reason='go'), horsies.Applied)
        fired = await rt.app.schedules.fire('dyn-sched', fire_time=sc.first_fire_at, reason='manual')
        assert isinstance(fired, horsies.Fired)
        assert isinstance(await rt.app.schedules.remove('dyn-sched', reason='cleanup'), horsies.Applied)

        # Send a failing task so RunFilter.task_runs (open + not-completed) returns it.
        failed_sent = await rt.app.send(_double_task, -5)
        assert isinstance(failed_sent, horsies.Sent)
        await _idle(rt)

        # Ops list_runs & health.
        now2 = await rt.app.ops.database_time()
        assert isinstance(now2, horsies.Found)
        listed = await rt.app.ops.list_runs(
            horsies.RunFilter.task_runs(task=_double_task, before=now2.value + timedelta(seconds=1)),
            page_size=20,
        )
        assert isinstance(listed, horsies.Found)
        assert len(listed.value.items) >= 1

        health = await rt.app.ops.health()
        assert isinstance(health, horsies.Found)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rerun_and_blocking_client_parity(db_url: str) -> None:
    """`app.rerun` reruns a failed task and blocking `Horsies` client sends & waits from a worker thread."""
    _RERUN_ATTEMPTS.clear()
    async with await _open_rt(db_url) as rt:
        s1 = await rt.app.send(_fail_once_task, 't1')
        assert isinstance(s1, horsies.Sent)
        await _idle(rt)
        r1 = await rt.app.wait(s1.run, max_wait=timedelta(seconds=5))
        assert isinstance(r1, _PermErr) and (r1.code, r1.number) == ('PERM_ERR', 422)

        rr = await rt.app.rerun(s1.run, reason='retry-after-fix')
        assert isinstance(rr, horsies.Rerun)
        await _idle(rt)
        r2 = await rt.app.wait(rr.run, max_wait=timedelta(seconds=5))
        assert isinstance(r2, horsies.Completed) and r2.value == 'recovered:t1'

        # Blocking `Horsies` client parity (runs in a background thread against the same PG database).
        def _blocking_send_and_state() -> horsies.TaskRunRef[int, int, _PermErr]:
            created = horsies.Horsies.create(
                _ALL_DEFS,
                database=horsies.Database(url=db_url),
            )
            assert isinstance(created, horsies.Ok), created
            with created.value as sync_app:
                bs = sync_app.send(_double_task, 11)
                assert isinstance(bs, horsies.Sent)
                bst = sync_app.state(bs.run)
                assert isinstance(bst, horsies.Found)
                return bs.run

        blocking_run = await asyncio.to_thread(_blocking_send_and_state)
        await _idle(rt)
        bw = await rt.app.wait(blocking_run, max_wait=timedelta(seconds=5))
        assert isinstance(bw, horsies.Completed) and bw.value == 22


@pytest.mark.integration
@pytest.mark.asyncio
async def test_caller_transaction_send_start_and_rerun(db_url: str) -> None:
    """A send in a caller transaction commits atomically with caller SQL and leaves no run behind on rollback."""
    async with await _open_rt(db_url) as rt:
        # 1. Committed transaction: send is visible after commit.
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                tx = rt.app.transaction(conn)
                res = await tx.now.send(_double_task, 21)
                assert isinstance(res, horsies.SentOnCommit)
                committed_ref = res.run
        await _idle(rt)
        w = await rt.app.wait(committed_ref, max_wait=timedelta(seconds=5))
        assert isinstance(w, horsies.Completed) and w.value == 42

        # 2. Rolled-back transaction: nothing committed.
        rolled_back_ref: horsies.TaskRunRef[int, int, _PermErr] | None = None
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    tx = rt.app.transaction(conn)
                    res2 = await tx.now.send(_double_task, 99)
                    assert isinstance(res2, horsies.SentOnCommit)
                    rolled_back_ref = res2.run
                    raise RuntimeError('force rollback')
        assert rolled_back_ref is not None
        st = await rt.app.state(rolled_back_ref)
        assert isinstance(st, horsies.NotRead)
        assert isinstance(st.reason, (horsies.RunNotFound, horsies.RunNotFoundMayStillCommit))
        # Verify directly in PostgreSQL that only the committed run exists.
        async with await psycopg.AsyncConnection.connect(db_url) as verify_conn:
            cur = await verify_conn.execute('SELECT count(*) FROM horsies.horsies_task_runs')
            row = await cur.fetchone()
            assert row is not None and row[0] == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_unkeyed_start_in_a_caller_transaction_exists_at_the_commit_and_never_after_a_rollback(db_url: str) -> None:
    """`tx.now.start` and `tx.now.start_batch` give the runs of the transaction. The runs are readable at the commit,
    before any worker acts, and they complete. After a rollback no run exists."""
    async with await _open_rt(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                tx = rt.app.transaction(conn)
                started = await tx.now.start(_child_flow, 6)
                batch = await tx.now.start_batch(_child_flow, [horsies.StartItem(7), horsies.StartItem(8)])
                assert isinstance(started, horsies.StartedOnCommit), started
                assert isinstance(batch, horsies.BatchStartedOnCommit), batch
                before = await rt.app.state(started.run)
                assert isinstance(before, horsies.NotRead), before
                assert isinstance(before.reason, horsies.RunNotFoundMayStillCommit), before
        runs = (started.run, *batch.runs)
        for run in runs:
            assert isinstance(await rt.app.state(run), horsies.Found), run
        await _idle(rt)
        ends = [await rt.app.wait(run, max_wait=timedelta(seconds=5)) for run in runs]
        assert ends == [horsies.Completed(13), horsies.Completed(15), horsies.Completed(17)], ends

        rolled_back: list[horsies.DurableRunRef[int, int, Any]] = []
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    tx = rt.app.transaction(conn)
                    alone = await tx.now.start(_child_flow, 9)
                    together = await tx.now.start_batch(_child_flow, [horsies.StartItem(10)])
                    assert isinstance(alone, horsies.StartedOnCommit), alone
                    assert isinstance(together, horsies.BatchStartedOnCommit), together
                    rolled_back = [alone.run, *together.runs]
                    raise RuntimeError('force rollback')
        await _idle(rt)
        assert len(rolled_back) == 2
        for run in rolled_back:
            assert isinstance(await rt.app.state(run), horsies.NotRead), run


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_start_in_a_caller_transaction_is_held_then_applied_after_commit_and_never_after_rollback(db_url: str) -> None:
    """A keyed start in a caller transaction is `StartHeld`; `call_answer` reads `Started` after a commit and `CallNotCommitted` after a rollback."""
    async with await _open_rt(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                held = await rt.app.transaction(conn).after_commit.start_keyed(_child_flow, 6, key=horsies.Once.forever('held-start-6'))
                assert isinstance(held, horsies.StartHeld)
                committed = held
        await _idle(rt)
        answer = await rt.app.call_answer(committed.call)
        assert isinstance(answer, horsies.Started), answer
        end = await rt.app.wait(answer.run, max_wait=timedelta(seconds=5))
        assert isinstance(end, horsies.Completed) and end.value == 13

        rolled_back: horsies.StartHeld[Any, Any] | None = None
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    held2 = await rt.app.transaction(conn).after_commit.start_keyed(_child_flow, 7, key=horsies.Once.forever('held-start-7'))
                    assert isinstance(held2, horsies.StartHeld)
                    rolled_back = held2
                    raise RuntimeError('force rollback')
        assert rolled_back is not None
        await _idle(rt)
        # SAFETY: the held call of the rolled-back transaction is the held start answer that `StartHeld` carries
        answer2 = await rt.app.call_answer(cast('horsies.StartHeld[horsies.GraphRunRef[int, int]]', rolled_back).call)
        assert isinstance(answer2, (horsies.CallNotCommitted, horsies.CallNotCommittedYet)), answer2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_database_step_caller_tx_and_context_named_wire(db_url: str) -> None:
    """`DatabaseStepTask` `tx.now.send` commits or rolls back atomically, and context wire resolves named retention/published values."""
    _ROLLED_BACK_DB_STEP_IDS.clear()
    async with await _open_rt(db_url) as rt:
        # 1. Start parent_flow waiting for signal k-42.
        parent_started = await rt.app.start(_parent_flow, 42)
        assert isinstance(parent_started, horsies.Started)
        parent_ref = parent_started.run
        await _idle(rt)

        # 2. Run database step that commits SQL + tx.now.send + tx.after_commit.start + tx.after_commit.signal.
        flow_ok = await rt.app.start(
            _db_step_tx_flow,
            _DbTxCallIn(commit=True),
        )
        assert isinstance(flow_ok, horsies.Started)
        await _idle(rt)

        out = await rt.app.wait(flow_ok.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, horsies.Completed), (out, await _quarantine_detail(rt, flow_ok.run))
        assert out.value is not None
        step_out = out.value

        # Verify tx.now.send committed and completed (17 * 2 = 34).
        sent_id = horsies.TaskRunId.parse(step_out.sent_task_id)
        assert isinstance(sent_id, horsies.Ok)
        sent_end = await rt.app.wait(_double_task.ref(sent_id.value), max_wait=timedelta(seconds=5))
        assert isinstance(sent_end, horsies.Completed) and sent_end.value == 34


        # 3. Run database step that returns Err -> savepoint rolls back tx.now.send and tx.after_commit.start.
        flow_err = await rt.app.start(
            _db_step_tx_flow,
            _DbTxCallIn(commit=False),
        )
        assert isinstance(flow_err, horsies.Started)
        await _idle(rt)
        err_out = await rt.app.wait(flow_err.run, max_wait=timedelta(seconds=5))
        assert isinstance(err_out, horsies.Completed), (err_out, await _quarantine_detail(rt, flow_err.run))
        assert err_out.value is None
        assert len(_ROLLED_BACK_DB_STEP_IDS) == 1
        rb_task_text = _ROLLED_BACK_DB_STEP_IDS[0]
        rb_task_id = horsies.TaskRunId.parse(rb_task_text)
        assert isinstance(rb_task_id, horsies.Ok)
        rb_state = await rt.app.state(_double_task.ref(rb_task_id.value))
        assert isinstance(rb_state, horsies.NotRead)
        assert isinstance(rb_state.reason, (horsies.RunNotFound, horsies.RunNotFoundMayStillCommit))

        # 4. Context wire named retention and published value name resolution (ctx.send + ChangeOf.end + ctx.state + ctx.published).
        obs = await rt.app.start(_observer_flow, 'named-wire')
        assert isinstance(obs, horsies.Started)
        await _idle(rt)
        obs_end = await rt.app.wait(obs.run, max_wait=timedelta(seconds=5))
        assert isinstance(obs_end, horsies.Completed), (obs_end, await _quarantine_detail(rt, obs.run))
        assert obs_end.value.endswith(':pub=100')

        # Signal parent_flow (waiting for k-42), then let it finish its sleep.
        sig = await rt.app.signal(parent_ref, _ApproveSignal(reviewer='dbstep'), match_key='k-42')
        assert isinstance(sig, horsies.Signaled)
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), horsies.Ok)
        await _idle(rt)
        parent_end = await rt.app.wait(parent_ref, max_wait=timedelta(seconds=5))
        assert isinstance(parent_end, horsies.Completed) and 'rev=dbstep' in parent_end.value


@dataclass(frozen=True)
class _DbSignalIn:
    parent: str
    key: str
    commit: bool


@horsies.database_step_task(
    'db_step_signal_ops',
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
)
async def _db_step_signal_ops(
    tx: horsies.AsyncCallerTransaction, data: _DbSignalIn
) -> horsies.TaskResult[str, _PermErr]:
    parent = horsies.WorkflowRunId.parse(data.parent)
    assert isinstance(parent, horsies.Ok), parent
    held = await tx.after_commit.signal(_parent_flow.ref(parent.value), _ApproveSignal(reviewer='dbstep-signal'), match_key=data.key)
    assert isinstance(held, horsies.SignalHeld), f'tx.after_commit.signal failed: {held}'
    if not data.commit:
        return horsies.Err(_PermErr(number=409))
    return horsies.Ok('signaled')


@horsies.durable_function(
    'db_step_signal_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _db_step_signal_flow(
    ctx: horsies.AsyncWorkflowContext, data: _DbSignalIn
) -> horsies.WorkflowResult[str | None]:
    res = await ctx.run_database_step(_db_step_signal_ops, data)
    match res:
        case horsies.Completed(value):
            return horsies.Ok(value)
        case _PermErr():
            return horsies.Ok(None)
        case horsies.NotCompleted() as failure:
            return failure


_SIGNAL_DEFS = horsies.Definitions(
    tasks=(_db_step_add, _double_task, _db_step_signal_ops),
    workflows=(_child_flow, _parent_flow, _db_step_signal_flow),
)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_database_step_tx_signal_is_delivered_after_the_commit_and_never_after_a_rollback(db_url: str) -> None:
    """`tx.after_commit.signal` in a database step is held in the step transaction: the waiting run gets it when the step commits and
    never gets it when the step rolls back."""
    async with await _open_rt(db_url, _SIGNAL_DEFS) as rt:
        delivered = await rt.app.start(_parent_flow, 7)
        withheld = await rt.app.start(_parent_flow, 8)
        assert isinstance(delivered, horsies.Started) and isinstance(withheld, horsies.Started)
        await _idle(rt)

        committed = await rt.app.start(
            _db_step_signal_flow, _DbSignalIn(parent=delivered.run.id.to_text(), key='k-7', commit=True)
        )
        rolled_back = await rt.app.start(
            _db_step_signal_flow, _DbSignalIn(parent=withheld.run.id.to_text(), key='k-8', commit=False)
        )
        assert isinstance(committed, horsies.Started) and isinstance(rolled_back, horsies.Started)
        await _idle(rt)
        step_ok = await rt.app.wait(committed.run, max_wait=timedelta(seconds=5))
        assert isinstance(step_ok, horsies.Completed) and step_ok.value == 'signaled', step_ok
        step_err = await rt.app.wait(rolled_back.run, max_wait=timedelta(seconds=5))
        assert isinstance(step_err, horsies.Completed) and step_err.value is None, step_err

        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), horsies.Ok)
        await _idle(rt)
        first = await rt.app.wait(delivered.run, max_wait=timedelta(seconds=5))
        assert isinstance(first, horsies.Completed) and 'rev=dbstep-signal' in first.value, first
        state = await rt.app.state(withheld.run)
        assert isinstance(state, horsies.Found) and not isinstance(state.value.state, horsies.RunEnded), state


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_held_call_text_parses_back_to_the_call_of_its_verb_and_gives_the_same_answer(db_url: str) -> None:
    """`DeferredCall.parse(call.to_text())` of a held keyed start and a held keyed send gives the deferred call of the same verb;
    `call_answer` of the parsed call reads the same answer, with refs that carry the recorded definition."""
    async with await _open_rt(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                tx = rt.app.transaction(conn)
                started = await tx.after_commit.start_keyed(_child_flow, 4, key=horsies.Once('parse-start', keep=timedelta(days=1)))
                sent = await tx.after_commit.send_keyed(_double_task, 5, key=horsies.Once('parse-key', keep=timedelta(days=1)))
                assert isinstance(started, horsies.StartHeld) and isinstance(sent, horsies.SendHeld)
        parsed_start = horsies.DeferredCall.parse(started.call.to_text())
        parsed_send = horsies.DeferredCall.parse(sent.call.to_text())
        assert isinstance(parsed_start, horsies.Ok) and isinstance(parsed_send, horsies.Ok)
        assert isinstance(parsed_start.value, horsies.DeferredStartKeyed)
        assert isinstance(parsed_send.value, horsies.DeferredSendKeyed)
        assert parsed_start.value == started.call and parsed_send.value == sent.call
        await _idle(rt)
        start_answer = await rt.app.call_answer(parsed_start.value)
        assert isinstance(start_answer, horsies.Started), start_answer
        assert isinstance(start_answer.run, horsies.DurableRunRef)
        assert (start_answer.run.workflow_name, start_answer.run.workflow_version) == ('child_flow', 1)
        assert start_answer.run.id == started.run.id
        send_answer = await rt.app.call_answer(parsed_send.value)
        assert isinstance(send_answer, horsies.Sent), send_answer
        assert send_answer.run.task_name == 'double_task' and send_answer.run.id == sent.run.id
