"""Real-PostgreSQL integration tests on `TestRuntime`, blocking `Perennial`, and `in_caller_transaction`."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

import psycopg
import pytest

import perennial

import perennial.sets

Q_MAIN = perennial.Queue('main', priority=1)
Q_WF = perennial.Queue('wf', priority=2)
PROGRESS = perennial.PublishedValue('progress', int)
CAP_REFUSE = perennial.RunLimit('cap_refuse', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)


class _TempErr(perennial.Error, code='TEMP_ERR'):
    reason: str


class _PermErr(perennial.Error, code='PERM_ERR'):
    number: int


@perennial.signal('test.approve', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class _ApproveSignal(perennial.Signal[str]):
    reviewer: str


@dataclass(frozen=True)
class _SumIn:
    values: tuple[int, ...]


@dataclass(frozen=True)
class _OutcomeSumIn:
    outcomes: tuple[perennial.sets.NodeOutcome[int, _PermErr], ...]


@perennial.task(
    'echo_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    published=(PROGRESS,),
)
async def _echo_task(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
    await attempt.publish(PROGRESS, 50)
    await attempt.output.write(f'chunk:{text}'.encode('utf-8'))
    await attempt.publish(PROGRESS, 100)
    return perennial.Ok(f'echo:{text}:att={attempt.number}:tok={attempt.fencing_token}')


@perennial.task(
    'flaky_retry_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.fixed(
        max_attempts=3,
        delay=timedelta(seconds=2, milliseconds=500),
        on=(_TempErr, *perennial.PROCESS_LOSS_CODES),
    ),
    retention=perennial.Retention.days(7),
)
async def _flaky_retry_task(attempt: perennial.AsyncAttempt, fail_until: int) -> perennial.TaskResult[int, _TempErr]:
    if attempt.number < fail_until:
        return perennial.Err(_TempErr(reason=f'fail-{attempt.number}'))
    return perennial.Ok(attempt.number)


_RERUN_ATTEMPTS: list[int] = []


@perennial.task(
    'fail_once_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _fail_once_task(attempt: perennial.AsyncAttempt, token: str) -> perennial.TaskResult[str, _PermErr]:
    _ = attempt
    _RERUN_ATTEMPTS.append(1)
    if len(_RERUN_ATTEMPTS) == 1:
        return perennial.Err(_PermErr(number=422))
    return perennial.Ok(f'recovered:{token}')


@perennial.task(
    'limited_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    run_limit=CAP_REFUSE,
)
async def _limited_task(attempt: perennial.AsyncAttempt, val: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(val)


@perennial.task(
    'double_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _double_task(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _PermErr]:
    _ = attempt
    if x < 0:
        return perennial.Err(_PermErr(number=400))
    return perennial.Ok(x * 2)


@perennial.task(
    'sum_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _sum_task(attempt: perennial.AsyncAttempt, data: _SumIn) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(sum(data.values))


@perennial.task(
    'sum_outcomes_task',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _sum_outcomes_task(attempt: perennial.AsyncAttempt, data: _OutcomeSumIn) -> perennial.TaskResult[int]:
    _ = attempt
    total = 0
    for item in data.outcomes:
        if isinstance(item, perennial.Completed):
            total += item.value
    return perennial.Ok(total)


@perennial.database_step_task(
    'db_step_add',
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
)
async def _db_step_add(tx: perennial.AsyncCallerTransaction, x: int) -> perennial.DatabaseStepResult[int]:
    answer = await tx.connection.execute('SELECT $1::int + 100', (x,))
    rows_list = answer.rows
    assert len(rows_list) == answer.row_count == 1
    # SAFETY: the one row of `SELECT $1::int + 100` holds one int column
    value = cast('int', rows_list[0][0])
    return perennial.Ok(int(value))


@perennial.durable_function(
    'child_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _child_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    res = await ctx.run_step(_double_task, x)
    assert isinstance(res, perennial.Completed), res
    return perennial.Ok(res.value + 1)


@perennial.durable_function(
    'parent_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    signals=(_ApproveSignal,),
    published=(PROGRESS,),
    patches=(perennial.Patch('v1-extra'),),
)
async def _parent_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[str]:
    await ctx.publish(PROGRESS, 10)
    db_res = await ctx.run_database_step(_db_step_add, x)
    assert isinstance(db_res, perennial.Completed), db_res
    rec = await ctx.record(lambda: f'rec-{x}')
    assert isinstance(rec, perennial.Ok)
    patched = await ctx.patch_applies(perennial.Patch('v1-extra'))
    child_res = await ctx.run_child(_child_flow, x, deadline=timedelta(minutes=5))
    assert isinstance(child_res, perennial.Completed), child_res
    match await ctx.wait(_ApproveSignal.arrival(match_key=f'k-{x}'), until=timedelta(hours=2)):
        case perennial.SignalReceived(payload=_ApproveSignal(reviewer=rev)) as sig:
            await ctx.reply(sig, f'ack:{rev}')
        case _:
            return perennial.Ok('timed-out')
    await ctx.sleep(timedelta(minutes=5))
    await ctx.publish(PROGRESS, 100)
    return perennial.Ok(f'db={db_res.value}:child={child_res.value}:rec={rec.value}:p={patched}:rev={rev}')


@perennial.graph(
    'fanout_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(_SumIn(values=(1, 2)),),
)
def _fanout_graph(b: perennial.GraphBuilder, data: _SumIn) -> perennial.GraphEnd[int]:
    nodes = [
        b.task(
            f'item_{i}',
            _double_task,
            v,
            start_by=perennial.FirstAttempt(timedelta(minutes=5)),
        )
        for i, v in enumerate(data.values)
    ]
    agg = b.task(
        'agg',
        _sum_outcomes_task,
        _OutcomeSumIn(outcomes=perennial.outcomes_of(nodes)),
        waits_for=perennial.AllOf(*(n.ended() for n in nodes)) if nodes else None,
    )
    return b.end(output=agg, completes_when=perennial.AllOf(agg))


@dataclass(frozen=True)
class _DbTxCallIn:
    commit: bool


@dataclass(frozen=True)
class _DbTxCallOut:
    sent_task_id: str


_ROLLED_BACK_DB_STEP_IDS: list[str] = []


@perennial.database_step_task(
    'db_step_caller_ops',
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
)
async def _db_step_caller_ops(
    tx: perennial.AsyncCallerTransaction, data: _DbTxCallIn
) -> perennial.DatabaseStepResult[_DbTxCallOut, _PermErr]:
    answer = await tx.connection.execute('SELECT 1', ())
    assert answer.rows == ((1,),)
    sent = await tx.now.send(_double_task, 17)
    assert isinstance(sent, perennial.SentOnCommit), f'tx.now.send failed: {sent}'
    sent_id = sent.run.id.to_text()

    if not data.commit:
        _ROLLED_BACK_DB_STEP_IDS.append(sent_id)
        return perennial.Err(_PermErr(number=503))
    return perennial.Ok(_DbTxCallOut(sent_task_id=sent_id))


@perennial.durable_function(
    'db_step_tx_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _db_step_tx_flow(
    ctx: perennial.AsyncWorkflowContext, data: _DbTxCallIn
) -> perennial.WorkflowResult[_DbTxCallOut | None]:
    res = await ctx.run_database_step(_db_step_caller_ops, data)
    match res:
        case perennial.Completed(value):
            return perennial.Ok(value)
        case _PermErr():
            return perennial.Ok(None)
        case perennial.NotCompleted() as failure:
            return failure


@perennial.durable_function(
    'observer_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    other_targets=(_echo_task,),
)
async def _observer_flow(ctx: perennial.AsyncWorkflowContext, tag: str) -> perennial.WorkflowResult[str]:
    sent = await ctx.send(_echo_task, tag, retention=perennial.Retention.days(7))
    assert isinstance(sent, perennial.Sent), f'ctx.send failed: {sent}'
    run_ref = sent.run
    ended = await ctx.wait(perennial.ChangeOf.end(run_ref), until=timedelta(minutes=5))
    assert isinstance(ended, perennial.Completed), f'ChangeOf.end failed: {ended}'
    st = await ctx.state(run_ref)
    assert isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.RunEnded)
    pub = await ctx.published(run_ref, PROGRESS)
    assert isinstance(pub, perennial.Published) and pub.value == 100
    return perennial.Ok(f'obs={ended.value}:pub={pub.value}')


@perennial.graph(
    'nested_join_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    check_inputs=(_SumIn(values=(1, 2, 3)),),
)
def _nested_join_graph(b: perennial.GraphBuilder, data: _SumIn) -> perennial.GraphEnd[int]:
    n0 = b.task('n0', _double_task, data.values[0])
    n1 = b.task('n1', _double_task, data.values[1])
    n2 = b.task('n2', _double_task, data.values[2])
    agg = b.task(
        'agg',
        _double_task,
        8,
        waits_for=perennial.AllOf(perennial.AnyOf(n0, n1), n2),
    )
    gate = b.join(
        'gate',
        perennial.QuorumOf(2, perennial.AnyOf(n0, n1), perennial.AllOf(n1, n2), agg),
    )
    return b.end(output=agg, completes_when=perennial.AllOf(agg, gate))


_ALL_DEFS = perennial.Definitions(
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


async def _open_rt(db_url: str, defs: perennial.Definitions = _ALL_DEFS) -> perennial.TestRuntime:
    res = await perennial.TestRuntime.create(defs, url=db_url)
    assert isinstance(res, perennial.Ok), f'TestRuntime.create failed: {res}'
    return res.value


async def _quarantine_detail(rt: perennial.TestRuntime, run: perennial.AnyWorkflowRunRef) -> str:
    """The quarantine reason and detail of a workflow run, for an assertion message; empty when it is not quarantined."""
    state = await rt.app.state(run)
    if not isinstance(state, perennial.Found):
        return f'state not read: {state!r}'
    status = state.value.state
    if isinstance(status, (perennial.WorkflowRunQuarantined, perennial.WorkflowRunQuarantinedWhilePaused)):
        return f'{status.quarantine.reason}: {status.quarantine.detail}'
    return ''


async def _idle(rt: perennial.TestRuntime) -> None:
    res = await rt.run_until_idle(max_items=500)
    assert isinstance(res, perennial.Ok), f'run_until_idle failed: {res}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_task_send_wait_state_and_once(db_url: str) -> None:
    """Task send, wait, state, input, `Once` replay, `KeyConflict`, `run_for_key`, and `send_batch` work on PG."""
    async with await _open_rt(db_url) as rt:
        key = perennial.Once('echo-key-1', keep=timedelta(minutes=5))
        s1 = await rt.app.send_keyed(_echo_task, 'hello', key=key)
        assert isinstance(s1, perennial.Sent)
        run_ref = s1.run

        # Same key + same input -> the same run, `AlreadySent`.
        s2 = await rt.app.send_keyed(_echo_task, 'hello', key=key)
        assert isinstance(s2, perennial.AlreadySent)
        assert s2.run.id == run_ref.id

        # Same key + different input -> KeyConflict.
        s3 = await rt.app.send_keyed(_echo_task, 'different', key=key)
        assert isinstance(s3, perennial.KeyConflict)
        assert s3.run.id == run_ref.id

        # Lookup by key.
        found = await rt.app.run_for_key(_echo_task, 'echo-key-1')
        assert isinstance(found, perennial.Found) and found.value.run.id == run_ref.id

        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, perennial.Completed) and res.value.startswith('echo:hello:att=1:')

        st = await rt.app.state(run_ref)
        assert isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.RunEnded)
        inp = await rt.app.input(run_ref)
        assert isinstance(inp, perennial.Found) and inp.value == 'hello'

        # Batch send.
        batch_res = await rt.app.send_batch(
            _double_task,
            (
                perennial.SendItem(3),
                perennial.SendItem(4),
            ),
        )
        assert isinstance(batch_res, perennial.BatchSent)
        await _idle(rt)
        w0 = await rt.app.wait(batch_res.answers[0].run, max_wait=timedelta(seconds=5))
        w1 = await rt.app.wait(batch_res.answers[1].run, max_wait=timedelta(seconds=5))
        assert isinstance(w0, perennial.Completed) and w0.value == 6
        assert isinstance(w1, perennial.Completed) and w1.value == 8


@pytest.mark.integration
@pytest.mark.asyncio
async def test_attempt_facts_output_and_publish(db_url: str) -> None:
    """Attempt facts, published values, and streamed output chunks are readable via `AsyncPerennial`."""
    async with await _open_rt(db_url) as rt:
        sent = await rt.app.send(_echo_task, 'stream')
        assert isinstance(sent, perennial.Sent)
        run_ref = sent.run
        await _idle(rt)

        pub = await rt.app.published(run_ref, PROGRESS)
        assert isinstance(pub, perennial.Published) and pub.value == 100

        out = await rt.app.wait_output(run_ref, after=None, max_wait=timedelta(seconds=5))
        assert isinstance(out, perennial.OutputRead), out
        assert any(chunk.data == b'chunk:stream' for chunk in out.chunks)

        attempts = await rt.app.attempts(run_ref)
        assert isinstance(attempts, perennial.Found)
        assert len(attempts.value) == 1
        assert attempts.value[0].number == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_task_retries_deadlines_and_limits(db_url: str) -> None:
    """Microsecond retries advance on virtual clock, deadlines expire, and `REFUSE` run limits reject."""
    async with await _open_rt(db_url) as rt:
        # Microsecond retry: fails attempt 1 and 2, succeeds attempt 3.
        sent = await rt.app.send(_flaky_retry_task, 3)
        assert isinstance(sent, perennial.Sent)
        run_ref = sent.run
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=3)), perennial.Ok)
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=3)), perennial.Ok)
        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, perennial.Completed) and res.value == 3

        # RunLimit REFUSE: 1st waits while not executed, 2nd is refused with RunLimitFull.
        l1 = await rt.app.send(_limited_task, 1)
        assert isinstance(l1, perennial.Sent)
        l2 = await rt.app.send(_limited_task, 2)
        assert isinstance(l2, perennial.NotSent) and isinstance(l2.reason, perennial.RunLimitFull)
        await _idle(rt)

        # Deadline expiry when queue is paused and clock jumps past deadline.
        assert isinstance(await rt.app.queues.pause('main', reason='test deadline'), perennial.Applied)
        dl_sent = await rt.app.send(
            _double_task,
            5,
            start_by=perennial.FirstAttempt(timedelta(seconds=10)),
        )
        assert isinstance(dl_sent, perennial.Sent)
        assert isinstance(await rt.clock.advance(timedelta(seconds=20)), perennial.Ok)
        await _idle(rt)
        dl_res = await rt.app.wait(dl_sent.run, max_wait=timedelta(seconds=5))
        assert isinstance(dl_res, perennial.NotCompleted) and isinstance(dl_res.reason, perennial.DeadlinePassed)
        assert isinstance(await rt.app.queues.resume('main', reason='done'), perennial.Applied)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fault_that_never_happened_is_a_defect_at_the_end_of_the_runtime(db_url: str) -> None:
    with pytest.raises(perennial.PerennialDefect, match='crash point AFTER_QUARANTINE_COMMIT; no SIGNAL call lost its reply'):
        async with await _open_rt(db_url) as rt:
            rt.crash_at(perennial.CrashPoint.AFTER_QUARANTINE_COMMIT)
            rt.lose_next_reply(perennial.CallName.SIGNAL)
            assert isinstance(await rt.app.send(_double_task, 5), perennial.Sent)
            await _idle(rt)
    replaced = await _open_rt(db_url)
    replaced.crash_at(perennial.CrashPoint.AFTER_QUARANTINE_COMMIT)
    replaced.crash_at(perennial.CrashPoint.AFTER_CLAIM_COMMIT)
    assert isinstance(await replaced.app.send(_double_task, 5), perennial.Sent)
    await _idle(replaced)
    with pytest.raises(perennial.PerennialDefect, match='the crash point AFTER_QUARANTINE_COMMIT') as raised:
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
            rt.crash_at(perennial.CrashPoint.AFTER_QUARANTINE_COMMIT)
            raise AssertionError('planned')
    assert 'the crash point AFTER_QUARANTINE_COMMIT' in capsys.readouterr().err


@pytest.mark.integration
@pytest.mark.asyncio
async def test_crash_and_lost_reply_repeat(db_url: str) -> None:
    """`crash_at`, `lose_next_reply` (repaired in the call), `lose_worker`, and `with_body` stand-ins work end-to-end."""
    async with await _open_rt(db_url) as rt:
        rt.crash_at(perennial.CrashPoint.AFTER_CLAIM_COMMIT)
        rt.lose_next_reply(perennial.CallName.SEND)
        s = await rt.app.send(_flaky_retry_task, 1)
        # The reply is lost once: the in-call repair repeats the call and the
        # app sees the success.
        assert isinstance(s, perennial.Sent), s
        run_ref = s.run

        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(seconds=5)), perennial.Ok)
        await _idle(rt)
        assert isinstance(await rt.lose_worker(), perennial.Ok)
        await _idle(rt)
        res = await rt.app.wait(run_ref, max_wait=timedelta(seconds=5))
        assert isinstance(res, perennial.Completed) and res.value >= 1

        # Stand-in body override.
        async def _stand_in(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
            _ = attempt
            return perennial.Ok(f'stub:{text}')

        rt.with_body(_echo_task, _stand_in)
        # An arm of its own: a first send that lost no reply leaves one, and the end of the runtime reports it.
        rt.lose_next_reply(perennial.CallName.SEND)
        s2 = await rt.app.send(_echo_task, 'abc')
        assert isinstance(s2, perennial.Sent)
        await _idle(rt)
        r2 = await rt.app.wait(s2.run, max_wait=timedelta(seconds=5))
        assert isinstance(r2, perennial.Completed) and r2.value == 'stub:abc'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_workflow_features(db_url: str) -> None:
    """Durable workflow executes db step, record, patch, child workflow, signal + reply, publish, and sleep."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_parent_flow, 7)
        assert isinstance(started, perennial.Started)
        wf_ref = started.run
        await _idle(rt)

        sig_res = await rt.app.signal(wf_ref, _ApproveSignal(reviewer='alice'), match_key='k-7')
        assert isinstance(sig_res, perennial.Signaled)
        await _idle(rt)

        reply = await rt.app.wait_reply(sig_res.sent, max_wait=timedelta(seconds=5))
        assert isinstance(reply, perennial.Replied), await _quarantine_detail(rt, wf_ref)
        assert reply.value == 'ack:alice'

        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), perennial.Ok)
        await _idle(rt)

        wf_end = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(wf_end, perennial.Completed)
        assert wf_end.value == 'db=107:child=15:rec=rec-7:p=True:rev=alice'

        pub = await rt.app.published(wf_ref, PROGRESS)
        assert isinstance(pub, perennial.Published) and pub.value == 100


@pytest.mark.integration
@pytest.mark.asyncio
async def test_graph_workflow_features(db_url: str) -> None:
    """Graph workflow fans out tasks with deadlines and fans in mixed `Ok` and `Err` outcomes."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_fanout_graph, _SumIn(values=(3, -1, 5)))
        assert isinstance(started, perennial.Started)
        wf_ref = started.run
        await _idle(rt)

        wf_end = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(wf_end, perennial.Completed)
        # 3*2 + (err ignored) + 5*2 = 16
        assert wf_end.value == 16

        # Nested join tree: AllOf(AnyOf(n0, n1), n2) + QuorumOf JoinNode: n0 fails (-1), n1 & n2 succeed -> Ok(16).
        nested_ok = await rt.app.start(_nested_join_graph, _SumIn(values=(-1, 3, 5)))
        assert isinstance(nested_ok, perennial.Started)
        await _idle(rt)
        nested_ok_end = await rt.app.wait(nested_ok.run, max_wait=timedelta(seconds=5))
        assert isinstance(nested_ok_end, perennial.Completed)
        assert nested_ok_end.value == 16

        # Nested join tree failure propagation: n0 and n1 both fail -> AnyOf fails -> agg skipped -> EndJoinNotMet.
        nested_fail = await rt.app.start(_nested_join_graph, _SumIn(values=(-1, -2, 5)))
        assert isinstance(nested_fail, perennial.Started)
        await _idle(rt)
        nested_fail_end = await rt.app.wait(nested_fail.run, max_wait=timedelta(seconds=5))
        assert isinstance(nested_fail_end, perennial.NotCompleted)
        assert isinstance(nested_fail_end.reason, perennial.EndJoinNotMet)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_queues_limits_schedules_and_feed(db_url: str) -> None:
    """Ops reads, queues, limits, schedules, and feed register/read/unregister work end-to-end."""
    async with await _open_rt(db_url) as rt:
        now_res = await rt.app.ops.database_time()
        assert isinstance(now_res, perennial.Found)

        reg = await rt.app.feed.register('reader-1', start=perennial.FeedStart.OLDEST, max_lag=timedelta(hours=1))
        assert isinstance(reg, perennial.ReaderRegistered)

        sent = await rt.app.send(_double_task, 9)
        assert isinstance(sent, perennial.Sent)
        await _idle(rt)

        pos = await rt.app.feed.current_position()
        assert isinstance(pos, perennial.Found)

        win = await rt.app.feed.acknowledge_and_read('reader-1', acknowledge_to=reg.position, max_wait=timedelta(seconds=2))
        assert isinstance(win, (perennial.FeedWindow, perennial.FeedEmpty))
        if isinstance(win, perennial.FeedWindow):
            assert len(win.events) >= 1

        unreg = await rt.app.feed.unregister('reader-1')
        assert isinstance(unreg, perennial.ReaderRemoved)

        # Queues pause / state / resume.
        assert isinstance(await rt.app.queues.pause('main', reason='maint'), perennial.Applied)
        qs = await rt.app.queues.state('main')
        assert isinstance(qs, perennial.Found) and qs.value.state is perennial.QueueStateCode.PAUSED
        assert isinstance(await rt.app.queues.resume('main', reason='done'), perennial.Applied)

        # Limits set_max_open & list_runs.
        changed = await rt.app.limits.set_max_open('cap_refuse', max_open=3, reason='bump')
        assert isinstance(changed, perennial.MaxOpenChanged) and changed.max_open == 3
        lr = await rt.app.limits.list_runs('cap_refuse', key=None, page_size=10)
        assert isinstance(lr, perennial.Found)

        # Schedules create / pause / resume / fire / remove.
        sc = await rt.app.schedules.create(
            'dyn-sched',
            _double_task,
            4,
            pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='create-test',
        )
        assert isinstance(sc, perennial.ScheduleCreated)
        assert isinstance(await rt.app.schedules.pause('dyn-sched', reason='hold'), perennial.Applied)
        assert isinstance(await rt.app.schedules.resume('dyn-sched', reason='go'), perennial.Applied)
        fired = await rt.app.schedules.fire('dyn-sched', fire_time=sc.first_fire_at, reason='manual')
        assert isinstance(fired, perennial.Fired)
        assert isinstance(await rt.app.schedules.remove('dyn-sched', reason='cleanup'), perennial.Applied)

        # Send a failing task so RunFilter.task_runs (open + not-completed) returns it.
        failed_sent = await rt.app.send(_double_task, -5)
        assert isinstance(failed_sent, perennial.Sent)
        await _idle(rt)

        # Ops list_runs & health.
        now2 = await rt.app.ops.database_time()
        assert isinstance(now2, perennial.Found)
        listed = await rt.app.ops.list_runs(
            perennial.RunFilter.ended_task_runs(task=_double_task, before=now2.value + timedelta(seconds=1)),
            page_size=20,
        )
        assert isinstance(listed, perennial.Found)
        assert len(listed.value.items) >= 1

        health = await rt.app.ops.health()
        assert isinstance(health, perennial.Found)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rerun_and_blocking_client_parity(db_url: str) -> None:
    """`app.rerun` reruns a failed task and blocking `Perennial` client sends & waits from a worker thread."""
    _RERUN_ATTEMPTS.clear()
    async with await _open_rt(db_url) as rt:
        s1 = await rt.app.send(_fail_once_task, 't1')
        assert isinstance(s1, perennial.Sent)
        await _idle(rt)
        r1 = await rt.app.wait(s1.run, max_wait=timedelta(seconds=5))
        assert isinstance(r1, _PermErr) and (r1.code, r1.number) == ('PERM_ERR', 422)

        rr = await rt.app.rerun(s1.run, reason='retry-after-fix')
        assert isinstance(rr, perennial.Rerun)
        await _idle(rt)
        r2 = await rt.app.wait(rr.run, max_wait=timedelta(seconds=5))
        assert isinstance(r2, perennial.Completed) and r2.value == 'recovered:t1'

        # Blocking `Perennial` client parity (runs in a background thread against the same PG database).
        def _blocking_send_and_state() -> perennial.TaskRunRef[int, int, _PermErr]:
            created = perennial.Perennial.create(
                _ALL_DEFS,
                database=perennial.Database(url=db_url),
            )
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                bs = sync_app.send(_double_task, 11)
                assert isinstance(bs, perennial.Sent)
                bst = sync_app.state(bs.run)
                assert isinstance(bst, perennial.Found)
                return bs.run

        blocking_run = await asyncio.to_thread(_blocking_send_and_state)
        await _idle(rt)
        bw = await rt.app.wait(blocking_run, max_wait=timedelta(seconds=5))
        assert isinstance(bw, perennial.Completed) and bw.value == 22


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
                assert isinstance(res, perennial.SentOnCommit)
                committed_ref = res.run
        await _idle(rt)
        w = await rt.app.wait(committed_ref, max_wait=timedelta(seconds=5))
        assert isinstance(w, perennial.Completed) and w.value == 42

        # 2. Rolled-back transaction: nothing committed.
        rolled_back_ref: perennial.TaskRunRef[int, int, _PermErr] | None = None
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    tx = rt.app.transaction(conn)
                    res2 = await tx.now.send(_double_task, 99)
                    assert isinstance(res2, perennial.SentOnCommit)
                    rolled_back_ref = res2.run
                    raise RuntimeError('force rollback')
        assert rolled_back_ref is not None
        st = await rt.app.state(rolled_back_ref)
        assert isinstance(st, perennial.NotRead)
        assert isinstance(st.reason, (perennial.RunNotFound, perennial.RunNotFoundMayStillCommit))
        # Verify directly in PostgreSQL that only the committed run exists.
        async with await psycopg.AsyncConnection.connect(db_url) as verify_conn:
            cur = await verify_conn.execute('SELECT count(*) FROM perennial.perennial_task_runs')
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
                batch = await tx.now.start_batch(_child_flow, [perennial.StartItem(7), perennial.StartItem(8)])
                assert isinstance(started, perennial.StartedOnCommit), started
                assert isinstance(batch, perennial.BatchStartedOnCommit), batch
                before = await rt.app.state(started.run)
                assert isinstance(before, perennial.NotRead), before
                assert isinstance(before.reason, perennial.RunNotFoundMayStillCommit), before
        runs = (started.run, *batch.runs)
        for run in runs:
            assert isinstance(await rt.app.state(run), perennial.Found), run
        await _idle(rt)
        ends = [await rt.app.wait(run, max_wait=timedelta(seconds=5)) for run in runs]
        assert ends == [perennial.Completed(13), perennial.Completed(15), perennial.Completed(17)], ends

        rolled_back: list[perennial.DurableRunRef[int, int, Any]] = []
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    tx = rt.app.transaction(conn)
                    alone = await tx.now.start(_child_flow, 9)
                    together = await tx.now.start_batch(_child_flow, [perennial.StartItem(10)])
                    assert isinstance(alone, perennial.StartedOnCommit), alone
                    assert isinstance(together, perennial.BatchStartedOnCommit), together
                    rolled_back = [alone.run, *together.runs]
                    raise RuntimeError('force rollback')
        await _idle(rt)
        assert len(rolled_back) == 2
        for run in rolled_back:
            assert isinstance(await rt.app.state(run), perennial.NotRead), run


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_start_in_a_caller_transaction_is_held_then_applied_after_commit_and_never_after_rollback(db_url: str) -> None:
    """A keyed start in a caller transaction is `StartHeld`; `held_answer` reads `Started` after a commit and `CallNotCommitted` after a rollback."""
    async with await _open_rt(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                held = await rt.app.transaction(conn).after_commit.start_keyed(_child_flow, 6, key=perennial.Once.forever('held-start-6'))
                assert isinstance(held, perennial.StartHeld)
                committed = held
        await _idle(rt)
        answer = await rt.app.held_answer(committed.call)
        assert isinstance(answer, perennial.Started), answer
        end = await rt.app.wait(answer.run, max_wait=timedelta(seconds=5))
        assert isinstance(end, perennial.Completed) and end.value == 13

        rolled_back: perennial.StartHeld[Any, Any] | None = None
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            with pytest.raises(RuntimeError, match='force rollback'):
                async with conn.transaction():
                    held2 = await rt.app.transaction(conn).after_commit.start_keyed(_child_flow, 7, key=perennial.Once.forever('held-start-7'))
                    assert isinstance(held2, perennial.StartHeld)
                    rolled_back = held2
                    raise RuntimeError('force rollback')
        assert rolled_back is not None
        await _idle(rt)
        # SAFETY: the held call of the rolled-back transaction is the held start answer that `StartHeld` carries
        answer2 = await rt.app.held_answer(cast('perennial.StartHeld[perennial.GraphRunRef[int, int]]', rolled_back).call)
        assert isinstance(answer2, (perennial.CallNotCommitted, perennial.CallNotCommittedYet)), answer2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_database_step_caller_tx_and_context_named_wire(db_url: str) -> None:
    """`DatabaseStepTask` `tx.now.send` commits or rolls back atomically, and context wire resolves named retention/published values."""
    _ROLLED_BACK_DB_STEP_IDS.clear()
    async with await _open_rt(db_url) as rt:
        # 1. Start parent_flow waiting for signal k-42.
        parent_started = await rt.app.start(_parent_flow, 42)
        assert isinstance(parent_started, perennial.Started)
        parent_ref = parent_started.run
        await _idle(rt)

        # 2. Run database step that commits SQL + tx.now.send + tx.after_commit.start + tx.after_commit.signal.
        flow_ok = await rt.app.start(
            _db_step_tx_flow,
            _DbTxCallIn(commit=True),
        )
        assert isinstance(flow_ok, perennial.Started)
        await _idle(rt)

        out = await rt.app.wait(flow_ok.run, max_wait=timedelta(seconds=5))
        assert isinstance(out, perennial.Completed), (out, await _quarantine_detail(rt, flow_ok.run))
        assert out.value is not None
        step_out = out.value

        # Verify tx.now.send committed and completed (17 * 2 = 34).
        sent_id = perennial.TaskRunId.parse(step_out.sent_task_id)
        assert isinstance(sent_id, perennial.Ok)
        sent_end = await rt.app.wait(_double_task.ref(sent_id.value), max_wait=timedelta(seconds=5))
        assert isinstance(sent_end, perennial.Completed) and sent_end.value == 34


        # 3. Run database step that returns Err -> savepoint rolls back tx.now.send and tx.after_commit.start.
        flow_err = await rt.app.start(
            _db_step_tx_flow,
            _DbTxCallIn(commit=False),
        )
        assert isinstance(flow_err, perennial.Started)
        await _idle(rt)
        err_out = await rt.app.wait(flow_err.run, max_wait=timedelta(seconds=5))
        assert isinstance(err_out, perennial.Completed), (err_out, await _quarantine_detail(rt, flow_err.run))
        assert err_out.value is None
        assert len(_ROLLED_BACK_DB_STEP_IDS) == 1
        rb_task_text = _ROLLED_BACK_DB_STEP_IDS[0]
        rb_task_id = perennial.TaskRunId.parse(rb_task_text)
        assert isinstance(rb_task_id, perennial.Ok)
        rb_state = await rt.app.state(_double_task.ref(rb_task_id.value))
        assert isinstance(rb_state, perennial.NotRead)
        assert isinstance(rb_state.reason, (perennial.RunNotFound, perennial.RunNotFoundMayStillCommit))

        # 4. Context wire named retention and published value name resolution (ctx.send + ChangeOf.end + ctx.state + ctx.published).
        obs = await rt.app.start(_observer_flow, 'named-wire')
        assert isinstance(obs, perennial.Started)
        await _idle(rt)
        obs_end = await rt.app.wait(obs.run, max_wait=timedelta(seconds=5))
        assert isinstance(obs_end, perennial.Completed), (obs_end, await _quarantine_detail(rt, obs.run))
        assert obs_end.value.endswith(':pub=100')

        # Signal parent_flow (waiting for k-42), then let it finish its sleep.
        sig = await rt.app.signal(parent_ref, _ApproveSignal(reviewer='dbstep'), match_key='k-42')
        assert isinstance(sig, perennial.Signaled)
        await _idle(rt)
        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), perennial.Ok)
        await _idle(rt)
        parent_end = await rt.app.wait(parent_ref, max_wait=timedelta(seconds=5))
        assert isinstance(parent_end, perennial.Completed) and 'rev=dbstep' in parent_end.value


@dataclass(frozen=True)
class _DbSignalIn:
    parent: str
    key: str
    commit: bool


@perennial.database_step_task(
    'db_step_signal_ops',
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
)
async def _db_step_signal_ops(
    tx: perennial.AsyncCallerTransaction, data: _DbSignalIn
) -> perennial.DatabaseStepResult[str, _PermErr]:
    parent = perennial.WorkflowRunId.parse(data.parent)
    assert isinstance(parent, perennial.Ok), parent
    held = await tx.after_commit.signal(_parent_flow.ref(parent.value), _ApproveSignal(reviewer='dbstep-signal'), match_key=data.key)
    assert isinstance(held, perennial.SignalHeld), f'tx.after_commit.signal failed: {held}'
    if not data.commit:
        return perennial.Err(_PermErr(number=409))
    return perennial.Ok('signaled')


@perennial.durable_function(
    'db_step_signal_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _db_step_signal_flow(
    ctx: perennial.AsyncWorkflowContext, data: _DbSignalIn
) -> perennial.WorkflowResult[str | None]:
    res = await ctx.run_database_step(_db_step_signal_ops, data)
    match res:
        case perennial.Completed(value):
            return perennial.Ok(value)
        case _PermErr():
            return perennial.Ok(None)
        case perennial.NotCompleted() as failure:
            return failure


_SIGNAL_DEFS = perennial.Definitions(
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
        assert isinstance(delivered, perennial.Started) and isinstance(withheld, perennial.Started)
        await _idle(rt)

        committed = await rt.app.start(
            _db_step_signal_flow, _DbSignalIn(parent=delivered.run.id.to_text(), key='k-7', commit=True)
        )
        rolled_back = await rt.app.start(
            _db_step_signal_flow, _DbSignalIn(parent=withheld.run.id.to_text(), key='k-8', commit=False)
        )
        assert isinstance(committed, perennial.Started) and isinstance(rolled_back, perennial.Started)
        await _idle(rt)
        step_ok = await rt.app.wait(committed.run, max_wait=timedelta(seconds=5))
        assert isinstance(step_ok, perennial.Completed) and step_ok.value == 'signaled', step_ok
        step_err = await rt.app.wait(rolled_back.run, max_wait=timedelta(seconds=5))
        assert isinstance(step_err, perennial.Completed) and step_err.value is None, step_err

        assert isinstance(await rt.clock.advance(timedelta(minutes=10)), perennial.Ok)
        await _idle(rt)
        first = await rt.app.wait(delivered.run, max_wait=timedelta(seconds=5))
        assert isinstance(first, perennial.Completed) and 'rev=dbstep-signal' in first.value, first
        state = await rt.app.state(withheld.run)
        assert isinstance(state, perennial.Found) and not isinstance(state.value.state, perennial.RunEnded), state


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_stored_held_call_text_parses_back_to_the_call_of_its_verb_and_gives_the_same_answer(db_url: str) -> None:
    """`HeldCall.parse(call.to_text())` of a held keyed start and a held keyed send gives the held call of the same verb;
    `held_answer` of the parsed call reads the same answer, with refs that carry the recorded definition."""
    async with await _open_rt(db_url) as rt:
        async with await psycopg.AsyncConnection.connect(db_url) as conn:
            async with conn.transaction():
                tx = rt.app.transaction(conn)
                started = await tx.after_commit.start_keyed(_child_flow, 4, key=perennial.Once('parse-start', keep=timedelta(days=1)))
                sent = await tx.after_commit.send_keyed(_double_task, 5, key=perennial.Once('parse-key', keep=timedelta(days=1)))
                assert isinstance(started, perennial.StartHeld) and isinstance(sent, perennial.SendHeld)
        parsed_start = perennial.HeldCall.parse(started.call.to_text())
        parsed_send = perennial.HeldCall.parse(sent.call.to_text())
        assert isinstance(parsed_start, perennial.Ok) and isinstance(parsed_send, perennial.Ok)
        assert isinstance(parsed_start.value, perennial.HeldKeyedStart)
        assert isinstance(parsed_send.value, perennial.HeldKeyedSend)
        assert parsed_start.value == started.call and parsed_send.value == sent.call
        await _idle(rt)
        start_answer = await rt.app.held_answer(parsed_start.value)
        assert isinstance(start_answer, perennial.Started), start_answer
        assert isinstance(start_answer.run, perennial.DurableRunRef)
        assert (start_answer.run.workflow_name, start_answer.run.workflow_version) == ('child_flow', 1)
        assert start_answer.run.id == started.run.id
        send_answer = await rt.app.held_answer(parsed_send.value)
        assert isinstance(send_answer, perennial.Sent), send_answer
        assert send_answer.run.task_name == 'double_task' and send_answer.run.id == sent.run.id
