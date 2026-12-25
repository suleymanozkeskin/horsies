"""Dedicated PostgreSQL integration tests covering each client-facing runtime behaviour 1-to-1."""

from __future__ import annotations

import asyncio
from collections.abc import MutableMapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from zoneinfo import ZoneInfo

import psycopg
import pytest

import horsies

type _AsgiMessage = MutableMapping[str, Any]  # SAFETY: an ASGI message is the ASGI 3.0 message mapping; each read narrows the value.

Q_MAIN = horsies.Queue('int_main', priority=1)
Q_WF = horsies.Queue('int_wf', priority=2)
CAP_WAIT = horsies.RunLimit('int_cap_wait', initial_max_open=1, when_full=horsies.WhenFull.WAIT)
CAP_REFUSE = horsies.RunLimit('int_cap_refuse', initial_max_open=1, when_full=horsies.WhenFull.REFUSE)
PATCH_V2 = horsies.Patch('int-patch-v2')


class _IntTempErr(horsies.Error, code='INT_TEMP'):
    attempt_no: int


class _IntPermErr(horsies.Error, code='INT_PERM'):
    reason: str


@dataclass(frozen=True)
class _TenantReq:
    tenant: str
    value: int


@dataclass(frozen=True)
class _RetryReq:
    fail_kind: str
    succeed_on: int


@horsies.signal('int.ping', buffer_limit=4, match_key=horsies.MatchKey.REQUIRED)
@dataclass(frozen=True)
class _PingSig(horsies.Signal[str]):
    tag: str


@horsies.signal('int.tight', buffer_limit=1)
@dataclass(frozen=True)
class _TightSig(horsies.Signal[None]):
    seq: int


@horsies.task(
    'int_double',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _int_double(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int, _IntPermErr]:
    _ = attempt
    if x < 0:
        return horsies.Err(_IntPermErr(reason=f'neg:{x}'))
    return horsies.Ok(x * 2)


@horsies.task(
    'int_inline_step',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=5),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _int_inline_step(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x + 10)


@horsies.task(
    'int_exp_retry',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=2),
        max_delay=timedelta(seconds=30),
        jitter_pct=0,
        on=(_IntTempErr,),
    ),
    retention=horsies.Retention.days(7),
)
async def _int_exp_retry(attempt: horsies.AsyncAttempt, req: _RetryReq) -> horsies.TaskResult[int, _IntTempErr | _IntPermErr]:
    if req.fail_kind == 'perm':
        return horsies.Err(_IntPermErr(reason='immediate-stop'))
    if attempt.number < req.succeed_on:
        return horsies.Err(_IntTempErr(attempt_no=attempt.number))
    return horsies.Ok(attempt.number)


def _tenant_key(r: _TenantReq) -> str:
    return r.tenant


@horsies.task(
    'int_tenant_wait',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    run_limit=CAP_WAIT.per_key(_tenant_key, field='tenant'),
)
async def _int_tenant_wait(attempt: horsies.AsyncAttempt, req: _TenantReq) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(f'{req.tenant}:{req.value}')


@horsies.task(
    'int_refuse_limited',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
    run_limit=CAP_REFUSE,
)
async def _int_refuse_limited(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(x)


_HOOK_RECORDS: list[tuple[str, int, int]] = []


@horsies.task(
    'int_end_hook',
    execution=horsies.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _int_end_hook(
    attempt: horsies.AsyncAttempt,
    hook: horsies.RunEndHookInput[int, int, _IntPermErr],
) -> horsies.TaskResult[None]:
    _ = attempt
    assert isinstance(hook.end, horsies.Completed)
    _HOOK_RECORDS.append(('COMPLETED', hook.end.value, hook.input))
    return horsies.Ok(None)


@horsies.database_step_task(
    'int_db_batch_step',
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
)
async def _int_db_batch_step(tx: horsies.AsyncCallerTransaction, base: int) -> horsies.DatabaseStepResult[list[str]]:
    res = await tx.now.send_batch(
        _int_double,
        (horsies.SendItem(base + 1), horsies.SendItem(base + 2)),
    )
    assert isinstance(res, horsies.BatchSentOnCommit), res
    return horsies.Ok([run.id.to_text() for run in res.runs])


@horsies.durable_function(
    'int_simple_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_simple_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    r = await ctx.run_step(_int_double, x)
    assert isinstance(r, horsies.Completed), r
    return horsies.Ok(r.value)


@horsies.durable_function(
    'int_parallel_steps_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_parallel_steps_flow(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    inline_res = await ctx.run_inline_step(_int_inline_step, x)
    assert isinstance(inline_res, horsies.Completed), inline_res

    p1 = await ctx.start_step(_int_double, x)
    p2 = await ctx.start_step(_int_double, x + 1)
    r1, r2 = await ctx.wait_all(p1, p2)
    assert isinstance(r1, horsies.Completed) and isinstance(r2, horsies.Completed)

    # Start an extra step and stop it explicitly.
    p3 = await ctx.start_step(_int_double, x + 2)
    await ctx.stop_steps(p3)
    return horsies.Ok(inline_res.value + r1.value + r2.value)


@horsies.durable_function(
    'int_replay_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    patches=(PATCH_V2,),
)
async def _int_replay_flow(ctx: horsies.AsyncWorkflowContext, seed: str) -> horsies.WorkflowResult[str]:
    t0 = await ctx.now()
    u0 = await ctx.new_id()
    rec = await ctx.record(lambda: f'rec:{seed}')
    assert isinstance(rec, horsies.Ok)
    patched = await ctx.patch_applies(PATCH_V2)
    await ctx.sleep(timedelta(seconds=30))
    step_res = await ctx.run_step(_int_double, 5)
    assert isinstance(step_res, horsies.Completed)
    return horsies.Ok(f'{rec.value}:{patched}:{step_res.value}:{u0.version}:{int(t0.timestamp())}')


@horsies.durable_function(
    'int_signal_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    signals=(_PingSig, _TightSig),
)
async def _int_signal_flow(ctx: horsies.AsyncWorkflowContext, mode: str) -> horsies.WorkflowResult[str]:
    if mode == 'buffer_sleep':
        await ctx.sleep(timedelta(minutes=5))
        return horsies.Ok('slept')
    match await ctx.wait_first(_PingSig.arrival(match_key='m1'), until=timedelta(minutes=10)):
        case horsies.First(horsies.SignalReceived(payload=_PingSig(tag=tag)) as sig):
            await ctx.reply(sig, f'first:{tag}')
            if mode == 'double_reply':
                await ctx.reply(sig, f'second:{tag}')
            if mode == 'hidden_double_reply':
                with pytest.raises(horsies.HorsiesDefect):
                    await ctx.reply(sig, f'second:{tag}')
            return horsies.Ok(f'replied:{tag}')
        case _:
            return horsies.Ok('timeout')


@horsies.durable_function(
    'int_end_request_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_end_request_flow(ctx: horsies.AsyncWorkflowContext, tag: str) -> horsies.WorkflowResult[str]:
    match await ctx.wait_first(horsies.EndRequest.arrival(), until=timedelta(minutes=30)):
        case horsies.First(horsies.EndRequested() as requested):
            return requested.end_run_cancelled()
        case _:
            return horsies.Ok(f'no-end:{tag}')


@horsies.durable_function(
    'int_segment_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    max_steps_per_segment=5,
)
async def _int_segment_flow(ctx: horsies.AsyncWorkflowContext, remaining: int) -> horsies.WorkflowResult[int]:
    left_before = ctx.segment_steps_left()
    assert left_before >= 1
    res = await ctx.run_step(_int_double, remaining)
    assert isinstance(res, horsies.Completed)
    if remaining > 1:
        ns = ctx.new_segment(_int_segment_flow, remaining - 1)
        assert isinstance(ns, horsies.Ok), ns
        return ns.value
    return horsies.Ok(res.value)


_SEGMENT_REFUSALS_SEEN: list[str] = []


@horsies.durable_function(
    'int_segment_refusal_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_segment_refusal_flow(ctx: horsies.AsyncWorkflowContext, remaining: int) -> horsies.WorkflowResult[int]:
    pending = await ctx.start_step(_int_double, remaining)
    refused = ctx.new_segment(_int_segment_refusal_flow, remaining)
    match refused:
        case horsies.Err(horsies.NewSegmentWithOpenSteps()):
            _SEGMENT_REFUSALS_SEEN.append('NEW_SEGMENT_WITH_OPEN_STEPS')
        case _:
            _SEGMENT_REFUSALS_SEEN.append('UNEXPECTED_OK')
    (outcome,) = await ctx.wait_all(pending)
    assert isinstance(outcome, horsies.Completed), outcome
    return horsies.Ok(outcome.value)


_CMD_FLOW_FAIL: dict[str, bool] = {'crash': False}


@horsies.durable_function(
    'int_cmd_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_cmd_flow(ctx: horsies.AsyncWorkflowContext, mode: str) -> horsies.WorkflowResult[str]:
    if mode == 'crash' and _CMD_FLOW_FAIL['crash']:
        raise RuntimeError('intentional quarantine bug')
    await ctx.sleep(timedelta(seconds=20))
    return horsies.Ok(f'done:{mode}')


@horsies.durable_function(
    'int_db_batch_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
)
async def _int_db_batch_flow(ctx: horsies.AsyncWorkflowContext, base: int) -> horsies.WorkflowResult[list[str]]:
    res = await ctx.run_database_step(_int_db_batch_step, base)
    assert isinstance(res, horsies.Completed), res
    return horsies.Ok(res.value)


@horsies.graph(
    'int_hook_graph',
    version=1,
    execution=horsies.Execution.SHARED,
    queue=Q_WF,
    deadline=timedelta(hours=1),
    retention=horsies.Retention.days(7),
    end_hooks=(horsies.EndHook.task(_int_end_hook, deadline_after=timedelta(minutes=5)),),
    check_inputs=(3,),
)
def _int_hook_graph(g: horsies.GraphBuilder, x: int) -> horsies.GraphEnd[int]:
    a = g.task('a', _int_double, x)
    b = g.task('b', _int_double, -1)
    q = g.join('q', horsies.QuorumOf(1, a, b))
    final = g.task('final', _int_double, 10, waits_for=horsies.AllOf(q))
    return g.end(output=final, completes_when=horsies.AllOf(final))


_INT_DEFS = horsies.Definitions(
    tasks=(
        _int_double,
        _int_inline_step,
        _int_exp_retry,
        _int_tenant_wait,
        _int_refuse_limited,
        _int_end_hook,
        _int_db_batch_step,
    ),
    workflows=(
        _int_simple_flow,
        _int_parallel_steps_flow,
        _int_replay_flow,
        _int_signal_flow,
        _int_end_request_flow,
        _int_segment_flow,
        _int_segment_refusal_flow,
        _int_cmd_flow,
        _int_db_batch_flow,
        _int_hook_graph,
    ),
)


async def _open_rt(db_url: str, *, wake_up_crash_limit: int = 2) -> horsies.TestRuntime:
    res = await horsies.TestRuntime.create(_INT_DEFS, url=db_url, wake_up_crash_limit=wake_up_crash_limit)
    assert isinstance(res, horsies.Ok), res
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


async def _idle(rt: horsies.TestRuntime, max_items: int = 400) -> None:
    res = await rt.run_until_idle(max_items=max_items)
    assert isinstance(res, horsies.Ok), res


# ---------------------------------------------------------------------------
# 1. Once forever, window expiry, run_for_key, send_batch/start_batch
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_once_forever_and_window_expiry_on_clock_advance(db_url: str) -> None:
    """`Once.forever` stays deduplicated across virtual years while a timed `Once` window expires."""
    async with await _open_rt(db_url) as rt:
        k_forever = horsies.Once.forever('forever-k1')
        s1 = await rt.app.send_keyed(_int_double, 4, key=k_forever)
        assert isinstance(s1, horsies.Sent) and not s1.already_sent
        await _idle(rt)

        k_timed = horsies.Once('timed-k1', keep=timedelta(minutes=5))
        t1 = await rt.app.send_keyed(_int_double, 5, key=k_timed)
        assert isinstance(t1, horsies.Sent) and not t1.already_sent
        await _idle(rt)

        # Advance past timed window (and 30 days) -> timed key expires, forever key stays kept.
        assert isinstance(await rt.clock.advance(timedelta(days=30)), horsies.Ok)
        await _idle(rt)

        s2 = await rt.app.send_keyed(_int_double, 4, key=k_forever)
        assert isinstance(s2, horsies.Sent) and s2.already_sent
        assert s2.run.id == s1.run.id

        t2 = await rt.app.send_keyed(_int_double, 6, key=k_timed)
        assert isinstance(t2, horsies.Sent) and not t2.already_sent
        assert t2.run.id != t1.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_for_key_found_and_no_key_row(db_url: str) -> None:
    """`app.run_for_key` returns `Found` for an existing task/workflow key and `NoRunForKey` for an absent key."""
    async with await _open_rt(db_url) as rt:
        assert isinstance(await rt.app.run_for_key(_int_double, 'absent-task-key'), horsies.NoRunForKey)
        assert isinstance(await rt.app.run_for_key(_int_simple_flow, 'absent-wf-key'), horsies.NoRunForKey)

        s = await rt.app.send_keyed(_int_double, 7, key=horsies.Once('present-task-key', keep=timedelta(minutes=5)))
        assert isinstance(s, horsies.Sent)
        found_t = await rt.app.run_for_key(_int_double, 'present-task-key')
        assert isinstance(found_t, horsies.Found) and found_t.value.run.id == s.run.id

        w = await rt.app.start_keyed(_int_simple_flow, 8, key=horsies.Once('present-wf-key', keep=timedelta(minutes=5)))
        assert isinstance(w, horsies.Started)
        found_w = await rt.app.run_for_key(_int_simple_flow, 'present-wf-key')
        assert isinstance(found_w, horsies.Found) and found_w.value.run.id == w.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_send_batch_and_start_batch_success_and_item_refusal(db_url: str) -> None:
    """`send_batch` and `start_batch` succeed for valid batches and report `BatchItemRefused` on per-item limits."""
    async with await _open_rt(db_url) as rt:
        # 1. Valid start_batch.
        sb = await rt.app.start_batch(
            _int_simple_flow,
            (horsies.StartItem(3), horsies.StartItem(4)),
        )
        assert isinstance(sb, horsies.BatchStarted), sb
        assert len(sb.answers) == 2
        await _idle(rt)
        r0 = await rt.app.wait(sb.answers[0].run, max_wait=timedelta(seconds=5))
        r1 = await rt.app.wait(sb.answers[1].run, max_wait=timedelta(seconds=5))
        assert r0 == horsies.Completed(6) and r1 == horsies.Completed(8)

        # 2. Batch exceeding RunLimit(initial_max_open=1, REFUSE) returns BatchItemRunLimitFull.
        refused = await rt.app.send_batch(
            _int_refuse_limited,
            (horsies.SendItem(1), horsies.SendItem(2)),
        )
        assert isinstance(refused, horsies.NotSent), refused
        assert isinstance(refused.reason, horsies.BatchItemRunLimitFull), refused
        assert refused.reason.item == 1


# ---------------------------------------------------------------------------
# 2. Exponential retry, non-listed error immediate stop, RunLimit WAIT per_key
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retry_exponential_backoff_and_non_listed_error_stops_immediately(db_url: str) -> None:
    """`Retry.exponential` retries listed errors after backoff while unlisted errors end on attempt 1."""
    async with await _open_rt(db_url) as rt:
        # 1. Non-listed error stops immediately at attempt 1.
        s_perm = await rt.app.send(_int_exp_retry, _RetryReq(fail_kind='perm', succeed_on=3))
        assert isinstance(s_perm, horsies.Sent)
        await _idle(rt)
        r_perm = await rt.app.wait(s_perm.run, max_wait=timedelta(seconds=5))
        assert isinstance(r_perm, _IntPermErr) and r_perm.reason == 'immediate-stop'
        att_perm = await rt.app.attempts(s_perm.run)
        assert isinstance(att_perm, horsies.Found) and len(att_perm.value) == 1

        # 2. Listed error retries with exponential backoff until attempt 3 succeeds.
        s_exp = await rt.app.send(_int_exp_retry, _RetryReq(fail_kind='temp', succeed_on=3))
        assert isinstance(s_exp, horsies.Sent)
        await _idle(rt)
        for _ in range(4):
            assert isinstance(await rt.clock.advance(timedelta(seconds=15)), horsies.Ok)
            await _idle(rt)
        r_exp = await rt.app.wait(s_exp.run, max_wait=timedelta(seconds=5))
        assert r_exp == horsies.Completed(3)
        att_exp = await rt.app.attempts(s_exp.run)
        assert isinstance(att_exp, horsies.Found) and len(att_exp.value) == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_limit_wait_queuing_and_per_key_tenant_isolation(db_url: str) -> None:
    """`WhenFull.WAIT` queues same-key runs while isolating distinct `per_key` tenants; `limits.state` reports slots."""
    async with await _open_rt(db_url) as rt:
        s_a1 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t1', value=1))
        s_a2 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t1', value=2))
        s_b1 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t2', value=3))
        assert isinstance(s_a1, horsies.Sent) and isinstance(s_a2, horsies.Sent) and isinstance(s_b1, horsies.Sent)

        lim_st = await rt.app.limits.state('int_cap_wait')
        assert isinstance(lim_st, horsies.Found), lim_st
        assert lim_st.value.max_open == 1

        listed = await rt.app.limits.list_runs('int_cap_wait', key='t1', page_size=10)
        assert isinstance(listed, horsies.Found), listed
        assert len(listed.value.items) >= 1

        await _idle(rt)
        assert await rt.app.wait(s_a1.run, max_wait=timedelta(seconds=5)) == horsies.Completed('t1:1')
        assert await rt.app.wait(s_a2.run, max_wait=timedelta(seconds=5)) == horsies.Completed('t1:2')
        assert await rt.app.wait(s_b1.run, max_wait=timedelta(seconds=5)) == horsies.Completed('t2:3')


# ---------------------------------------------------------------------------
# 3. ValueCodec encryption/erasure and refuse_sends_and_starts
# ---------------------------------------------------------------------------


class _XorEraseCodec(horsies.ValueCodec):
    """Simple reversible byte transform with key-based erasure returning `None`."""

    def __init__(self, *, erase_marker: bytes) -> None:
        self._erase_marker = erase_marker

    def encode(self, data: bytes, context: horsies.CodecContext) -> bytes:
        _ = context
        return b'ENC1:' + bytes(b ^ 0x5A for b in data)

    def decode(self, data: bytes, context: horsies.CodecContext) -> bytes | None:
        _ = context
        assert data.startswith(b'ENC1:')
        plain = bytes(b ^ 0x5A for b in data[5:])
        if self._erase_marker in plain:
            return None
        return plain


@pytest.mark.integration
@pytest.mark.asyncio
async def test_value_codec_encryption_roundtrip_and_erasure(db_url: str) -> None:
    """Custom `ValueCodec` transforms stored bytes in PostgreSQL and returns `ValueErased` when `decode` returns `None`."""
    async with await _open_rt(db_url):
        codec = _XorEraseCodec(erase_marker=b'999')
        created = horsies.AsyncHorsies.create(
            _INT_DEFS,
            database=horsies.Database(url=db_url),
            value_codec=codec,
        )
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            ok_sent = await app.send(_int_double, 12)
            assert isinstance(ok_sent, horsies.Sent), ok_sent
            ok_in = await app.input(ok_sent.run)
            assert ok_in == horsies.Found(12)

            erased_sent = await app.send(_int_double, 999)
            assert isinstance(erased_sent, horsies.Sent), erased_sent
            erased_in = await app.input(erased_sent.run)
            assert isinstance(erased_in, horsies.NotRead), erased_in
            assert isinstance(erased_in.reason, horsies.ValueErased), erased_in


@pytest.mark.integration
@pytest.mark.asyncio
async def test_refuse_sends_and_starts_blocks_writes_but_allows_reads(db_url: str) -> None:
    """`refuse_sends_and_starts=True` refuses `send`/`start`/`send_batch`/`start_batch` while allowing read ops."""
    async with await _open_rt(db_url) as rt:
        seeded = await rt.app.send(_int_double, 2)
        assert isinstance(seeded, horsies.Sent)

        created = horsies.AsyncHorsies.create(
            _INT_DEFS,
            database=horsies.Database(url=db_url),
            refuse_sends_and_starts=True,
        )
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            r_send = await app.send(_int_double, 3)
            assert isinstance(r_send, horsies.NotSent)
            assert isinstance(r_send.reason, horsies.DeployError)
            assert r_send.reason.code is horsies.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_start = await app.start(_int_simple_flow, 3)
            assert isinstance(r_start, horsies.NotStarted)
            assert isinstance(r_start.reason, horsies.DeployError)
            assert r_start.reason.code is horsies.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_sbatch = await app.send_batch(_int_double, (horsies.SendItem(1),))
            assert isinstance(r_sbatch, horsies.NotSent)
            assert isinstance(r_sbatch.reason, horsies.DeployError)
            assert r_sbatch.reason.code is horsies.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_stbatch = await app.start_batch(_int_simple_flow, (horsies.StartItem(1),))
            assert isinstance(r_stbatch, horsies.NotStarted)
            assert isinstance(r_stbatch.reason, horsies.DeployError)
            assert r_stbatch.reason.code is horsies.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            # Read operations still succeed.
            assert isinstance(await app.ops.database_time(), horsies.Found)
            assert isinstance(await app.state(seeded.run), horsies.Found)


# ---------------------------------------------------------------------------
# 4. Durable functions: inline/parallel/stop, replay_test, signals, end request, segments, commands
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_inline_step_parallel_wait_all_and_stop_steps(db_url: str) -> None:
    """Durable workflow runs inline step, fans out `start_step` + `wait_all`, and stops an extra pending step."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_parallel_steps_flow, 4)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        # (4+10) + (4*2) + (5*2) = 14 + 8 + 10 = 32
        assert res == horsies.Completed(32)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_replay_determinism_and_ops_replay_test(db_url: str) -> None:
    """`ctx.now`/`ctx.new_id`/`ctx.record`/`ctx.patch_applies` replay cleanly and `ops.replay_test` reports 0 divergences."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_replay_flow, 'alpha')
        assert isinstance(started, horsies.Started), started
        await _idle(rt)

        # Open sleeping durable run is replayed by ops.replay_test with zero divergences.
        rep = await rt.app.ops.replay_test(max_runs=10)
        assert isinstance(rep, horsies.ReplayClean), rep
        assert rep.report.tested >= 1

        assert isinstance(await rt.clock.advance(timedelta(seconds=60)), horsies.Ok)
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Completed) and res.value.startswith('rec:alpha:True:10:7:')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_signal_reply_dedup_conflict(db_url: str) -> None:
    """Signal `dedup_key` conflict returns `NotSignaled(SignalDedupKeyConflict)`, and the first reply reaches `wait_reply`."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, 'wait')
        assert isinstance(started, horsies.Started)
        wf_ref = started.run
        await _idle(rt)

        s1 = await rt.app.signal(wf_ref, _PingSig(tag='one'), match_key='m1', dedup_key='dk-1')
        assert isinstance(s1, horsies.Signaled), s1

        # Same dedup_key + different payload -> SignalDedupKeyConflict.
        s_conflict = await rt.app.signal(wf_ref, _PingSig(tag='two'), match_key='m1', dedup_key='dk-1')
        assert isinstance(s_conflict, horsies.NotSignaled), s_conflict
        assert isinstance(s_conflict.reason, horsies.SignalDedupKeyConflict), s_conflict

        await _idle(rt)
        reply = await rt.app.wait_reply(s1.sent, max_wait=timedelta(seconds=5))
        assert reply == horsies.Replied('first:one')
        done = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert done == horsies.Completed('replied:one')


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['double_reply', 'hidden_double_reply'])
async def test_durable_second_reply_to_one_signal_is_a_defect_that_quarantines_the_run(db_url: str, mode: str) -> None:
    """A second `ctx.reply` to one signal is a defect (`reply` has no outcome). The run is quarantined with the call, also
    when the body catches the defect, and the second reply is no step of the run."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, mode)
        assert isinstance(started, horsies.Started)
        await _idle(rt)
        signaled = await rt.app.signal(started.run, _PingSig(tag='x'), match_key='m1')
        assert isinstance(signaled, horsies.Signaled), signaled
        await _idle(rt)
        state = await rt.app.state(started.run)
        assert isinstance(state, horsies.Found)
        assert isinstance(state.value.state, horsies.WorkflowRunQuarantined), state
        quarantine = state.value.state.quarantine
        assert quarantine.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, quarantine
        assert 'ctx.reply is refused: ' in quarantine.detail, quarantine
        assert '(SIGNAL_ALREADY_REPLIED)' in quarantine.detail, quarantine
        page = await rt.app.steps(started.run, page_size=50)
        assert isinstance(page, horsies.Found), page
        assert len(page.value.items) == 2, page


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_signal_buffer_full_refusal(db_url: str) -> None:
    """Exceeding a signal's `buffer_limit` while unconsumed returns `NotSignaled(SignalBufferFull)`."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, 'buffer_sleep')
        assert isinstance(started, horsies.Started)
        wf_ref = started.run
        await _idle(rt)

        first = await rt.app.signal(wf_ref, _TightSig(seq=1))
        assert isinstance(first, horsies.Signaled), first
        second = await rt.app.signal(wf_ref, _TightSig(seq=2))
        assert isinstance(second, horsies.NotSignaled), second
        assert isinstance(second.reason, horsies.SignalBufferFull), second


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_request_end_arrival_and_end_run_cancelled(db_url: str) -> None:
    """`app.request_end` delivers `EndRequested` to `EndRequest.arrival()` and `end_run_cancelled()` ends the run cancelled."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_end_request_flow, 'graceful')
        assert isinstance(started, horsies.Started)
        wf_ref = started.run
        await _idle(rt)

        req = await rt.app.request_end(wf_ref, window=timedelta(minutes=5), reason='shutdown')
        assert isinstance(req, horsies.EndRequestRecorded), req
        await _idle(rt)

        ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(ended, horsies.NotCompleted), ended
        assert isinstance(ended.reason, horsies.Cancelled), ended


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_new_segment_and_segment_steps_left(db_url: str) -> None:
    """`ctx.segment_steps_left()` tracks remaining budget and `ctx.new_segment` rolls execution cleanly into a fresh segment."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_segment_flow, 3)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert res == horsies.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_refused_new_segment_gives_the_same_refusal_on_replay(db_url: str) -> None:
    """`ctx.new_segment` with a step open is refused; the wake-up after the wait replays the same refusal."""
    _SEGMENT_REFUSALS_SEEN.clear()
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_segment_refusal_flow, 2)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert res == horsies.Completed(4), (res, await _quarantine_detail(rt, started.run))
        page = await rt.app.steps(started.run, page_size=50)
        assert isinstance(page, horsies.Found), page
        refusal_steps = [s for s in page.value.items if s.kind is horsies.StepKind.RECORDED_VALUE]
        assert len(refusal_steps) >= 1, page.value.items
        for step in refusal_steps:
            # A recorded value is a step of no definition: only the list of the steps gives its facts.
            one = await rt.app.step(started.run, step.number, _int_segment_refusal_flow)
            assert isinstance(one, horsies.NotRead) and isinstance(one.reason, horsies.InvalidCall), one
            assert one.reason.code is horsies.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION, one
    assert len(_SEGMENT_REFUSALS_SEEN) >= 2, _SEGMENT_REFUSALS_SEEN
    assert set(_SEGMENT_REFUSALS_SEEN) == {'NEW_SEGMENT_WITH_OPEN_STEPS'}, _SEGMENT_REFUSALS_SEEN


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('cmd_case', ['pause_resume', 'quarantine_fail', 'quarantine_cancel'])
async def test_durable_lifecycle_commands(db_url: str, cmd_case: str) -> None:
    """Workflow `pause`/`resume`, quarantined `fail`, and quarantined `cancel` update run state and end kind cleanly."""
    _CMD_FLOW_FAIL['crash'] = cmd_case != 'pause_resume'
    async with await _open_rt(db_url, wake_up_crash_limit=1) as rt:
        mode = 'ok' if cmd_case == 'pause_resume' else 'crash'
        started = await rt.app.start(_int_cmd_flow, mode)
        assert isinstance(started, horsies.Started), started
        wf_ref = started.run
        await _idle(rt)

        if cmd_case == 'pause_resume':
            p = await rt.app.pause(wf_ref, reason='hold')
            assert isinstance(p, horsies.Applied), p
            st = await rt.app.state(wf_ref)
            assert isinstance(st, horsies.Found) and isinstance(st.value.state, horsies.WorkflowRunPaused)
            r = await rt.app.resume(wf_ref, reason='continue')
            assert isinstance(r, horsies.Applied), r
            assert isinstance(await rt.clock.advance(timedelta(seconds=30)), horsies.Ok)
            await _idle(rt)
            assert await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5)) == horsies.Completed('done:ok')
        elif cmd_case == 'quarantine_fail':
            st = await rt.app.state(wf_ref)
            assert isinstance(st, horsies.Found) and isinstance(st.value.state, horsies.WorkflowRunQuarantined)
            f = await rt.app.fail(
                wf_ref,
                running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS,
                reason='operator fail',
            )
            assert isinstance(f, horsies.Applied), f
            await _idle(rt)
            ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
            assert isinstance(ended, horsies.NotCompleted), ended
            assert isinstance(ended.reason, horsies.BuiltInFailure), ended
        else:
            st = await rt.app.state(wf_ref)
            assert isinstance(st, horsies.Found) and isinstance(st.value.state, horsies.WorkflowRunQuarantined)
            c = await rt.app.cancel(
                wf_ref,
                running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS,
                reason='operator cancel',
            )
            assert isinstance(c, horsies.Applied), c
            await _idle(rt)
            ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
            assert isinstance(ended, horsies.NotCompleted), ended
            assert isinstance(ended.reason, horsies.Cancelled), ended


# ---------------------------------------------------------------------------
# 5. Graph end hook, sync caller transaction, db step batch, RunFilters, web_ui, schedules
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_graph_quorum_and_run_end_hook_execution(db_url: str) -> None:
    """Graph `QuorumOf(1, a, b)` succeeds when `b` fails, fires `EndHook.task`, and `app.end_hooks` lists it."""
    _HOOK_RECORDS.clear()
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_hook_graph, 3)
        assert isinstance(started, horsies.Started), started
        wf_ref = started.run
        await _idle(rt)

        res = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert res == horsies.Completed(20)
        assert ('COMPLETED', 20, 3) in _HOOK_RECORDS

        hooks = await rt.app.end_hooks(wf_ref)
        assert isinstance(hooks, horsies.Found), hooks
        assert len(hooks.value.runs) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_blocking_caller_transaction_commit_and_rollback(db_url: str) -> None:
    """Blocking `Horsies.transaction(psycopg_conn)` commits atomically with caller SQL and rolls back on abort."""
    async with await _open_rt(db_url) as rt:
        def _run_sync_txs() -> tuple[horsies.AnyTaskRunRef, horsies.AnyTaskRunRef | None]:
            created = horsies.Horsies.create(_INT_DEFS, database=horsies.Database(url=db_url))
            assert isinstance(created, horsies.Ok), created
            with created.value as sync_app:
                with psycopg.connect(db_url) as conn:
                    with conn.transaction():
                        conn.execute('CREATE TABLE IF NOT EXISTS caller_audit (tag text PRIMARY KEY)')
                    with conn.transaction():
                        conn.execute("INSERT INTO caller_audit (tag) VALUES ('committed')")
                        tx = sync_app.transaction(conn)
                        c_res = tx.now.send(_int_double, 15)
                        assert isinstance(c_res, horsies.SentOnCommit), c_res
                        committed = c_res.run
                    rolled_back: horsies.AnyTaskRunRef | None = None
                    with pytest.raises(RuntimeError, match='abort sync tx'):
                        with conn.transaction():
                            conn.execute("INSERT INTO caller_audit (tag) VALUES ('aborted')")
                            tx2 = sync_app.transaction(conn)
                            rb_res = tx2.now.send(_int_double, 88)
                            assert isinstance(rb_res, horsies.SentOnCommit), rb_res
                            rolled_back = rb_res.run
                            raise RuntimeError('abort sync tx')
                    rows = conn.execute('SELECT tag FROM caller_audit').fetchall()
                    assert rows == [('committed',)]
                    return committed, rolled_back

        committed, rolled_back = await asyncio.to_thread(_run_sync_txs)
        await _idle(rt)

        assert await rt.app.wait(committed, max_wait=timedelta(seconds=5)) == horsies.Completed(30)

        assert rolled_back is not None
        st = await rt.app.state(rolled_back)
        assert isinstance(st, horsies.NotRead)
        assert isinstance(st.reason, (horsies.RunNotFound, horsies.RunNotFoundMayStillCommit))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_database_step_send_batch_in_caller_transaction(db_url: str) -> None:
    """`@database_step_task` executes `tx.now.send_batch` inside a durable workflow and all batch runs complete."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_db_batch_flow, 10)
        assert isinstance(started, horsies.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, horsies.Completed), (res, await _quarantine_detail(rt, started.run))
        assert len(res.value) == 2
        expected = [22, 24]
        for raw_id, exp in zip(res.value, expected, strict=True):
            parsed = horsies.TaskRunId.parse(raw_id)
            assert isinstance(parsed, horsies.Ok), raw_id
            w = await rt.app.wait(_int_double.ref(parsed.value), max_wait=timedelta(seconds=5))
            assert w == horsies.Completed(exp)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_list_runs_all_run_filters(db_url: str) -> None:
    """Every `RunFilter` constructor queries PostgreSQL cleanly via `app.ops.list_runs`."""
    async with await _open_rt(db_url) as rt:
        s_ok = await rt.app.send(_int_double, 2)
        s_err = await rt.app.send(_int_double, -3)
        w_ok = await rt.app.start(_int_simple_flow, 4)
        assert isinstance(s_ok, horsies.Sent) and isinstance(s_err, horsies.Sent) and isinstance(w_ok, horsies.Started)
        await _idle(rt)

        now_res = await rt.app.ops.database_time()
        assert isinstance(now_res, horsies.Found)
        before = now_res.value + timedelta(seconds=5)

        filters = [
            horsies.RunFilter.open_task_runs(task=_int_double, before=before),
            horsies.RunFilter.open_task_runs(states=frozenset({horsies.TaskRunStateCode.CLAIMED, horsies.TaskRunStateCode.RUNNING, horsies.TaskRunStateCode.CANCELLING}), task=_int_double),
            horsies.RunFilter.ended_task_runs(ends=horsies.NOT_COMPLETED_ENDS, task=_int_double, before=before),
            horsies.RunFilter.open_workflow_runs(workflow=_int_simple_flow, before=before),
            horsies.RunFilter.ended_workflow_runs(children=horsies.ChildRuns.INCLUDED, workflow=_int_simple_flow, before=before),
            horsies.RunFilter.ended_workflow_runs(children=horsies.ChildRuns.LEFT_OUT, ends=horsies.NOT_COMPLETED_ENDS, workflow=_int_simple_flow, before=before),
            horsies.RunFilter.quarantined_workflow_runs(workflow=_int_simple_flow, before=before),
            horsies.RunFilter.steps_of(w_ok.run),
            horsies.RunFilter.children_of(w_ok.run),
            horsies.RunFilter.reruns_of(s_err.run),
        ]
        for flt in filters:
            page = await rt.app.ops.list_runs(flt, page_size=20)
            assert isinstance(page, horsies.Found), f'filter {flt!r} failed: {page!r}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_web_ui_readonly_asgi_routes_against_db(db_url: str) -> None:
    """`app.ops.web_ui(allow_commands=False)` serves read endpoints and refuses mutating command routes."""
    async with await _open_rt(db_url):
        created = horsies.AsyncHorsies.create(_INT_DEFS, database=horsies.Database(url=db_url))
        assert isinstance(created, horsies.Ok), created
        async with created.value as app:
            asgi = app.ops.web_ui(allow_commands=False)

            async def _call(method: str, path: str, body: bytes = b'') -> tuple[int, bytes]:
                status_code = 0
                chunks: list[bytes] = []
                sent_body = False

                async def _recv() -> _AsgiMessage:
                    nonlocal sent_body
                    if not sent_body:
                        sent_body = True
                        return {'type': 'http.request', 'body': body, 'more_body': False}
                    return {'type': 'http.request', 'body': b'', 'more_body': False}

                async def _send(msg: _AsgiMessage) -> None:
                    nonlocal status_code
                    status = msg.get('status')
                    body_chunk = msg.get('body', b'')
                    match msg['type']:
                        case 'http.response.start':
                            assert isinstance(status, int), msg
                            status_code = status
                        case 'http.response.body':
                            assert isinstance(body_chunk, bytes), msg
                            chunks.append(body_chunk)
                        case _:
                            raise AssertionError(f'the web UI sent an unexpected ASGI message: {msg}')

                await asgi(
                    {
                        'type': 'http',
                        'method': method,
                        'path': path,
                        'raw_path': path.encode('ascii'),
                        'query_string': b'',
                        'headers': [(b'content-type', b'application/json')],
                        'root_path': '',
                    },
                    _recv,
                    _send,
                )
                return status_code, b''.join(chunks)

            get_status, get_body = await _call('GET', '/api/health')
            assert get_status == 200, (get_status, get_body)

            post_status, _ = await _call('POST', '/api/queues/int_main/pause', b'{"reason":"nope"}')
            assert post_status in (403, 404, 405), post_status


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fired_schedule_answers_a_typed_run_ref_that_waits(db_url: str) -> None:
    """`schedules.fire` answers the typed ref of the target; the ref waits for the run that the fire made."""
    async with await _open_rt(db_url) as rt:
        created = await rt.app.schedules.create(
            'typed-ref-sched',
            _int_double,
            9,
            pattern=horsies.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='typed ref',
        )
        assert isinstance(created, horsies.ScheduleCreated), created
        fired = await rt.app.schedules.fire(
            'typed-ref-sched', fire_time=created.first_fire_at, reason='manual'
        )
        assert isinstance(fired, horsies.Fired), fired
        run = fired.run
        assert isinstance(run, horsies.TaskRunRef), run
        assert run.task_name == 'int_double', run
        again = await rt.app.schedules.fire(
            'typed-ref-sched', fire_time=created.first_fire_at, reason='manual'
        )
        assert isinstance(again, horsies.AlreadyFired), again
        assert isinstance(again.run, horsies.TaskRunRef) and again.run == run, again
        assert isinstance(await rt.app.schedules.remove('typed-ref-sched', reason='done'), horsies.Applied)
        assert isinstance(await rt.clock.advance(timedelta(hours=2)), horsies.Ok)
        await _idle(rt)
        assert isinstance(await rt.app.wait(run, max_wait=timedelta(seconds=5)), horsies.Completed)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_schedule_full_lifecycle_create_state_change_fires_remove(db_url: str) -> None:
    """Schedules support `create`, `state`, `change`, `pause`, `resume`, `fire`, `fires`, and `remove`."""
    async with await _open_rt(db_url) as rt:
        created = await rt.app.schedules.create(
            'int-sched',
            _int_double,
            5,
            pattern=horsies.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='init',
        )
        assert isinstance(created, horsies.ScheduleCreated), created

        st1 = await rt.app.schedules.state('int-sched')
        assert isinstance(st1, horsies.Found), st1
        assert st1.value.state is horsies.ScheduleStateCode.FIRING

        changed = await rt.app.schedules.change(
            'int-sched',
            _int_double,
            6,
            pattern=horsies.SchedulePattern.interval(timedelta(minutes=30)),
            timezone=ZoneInfo('UTC'),
            catch_up=2,
            reason='faster',
        )
        assert isinstance(changed, horsies.Applied), changed

        assert isinstance(await rt.app.schedules.pause('int-sched', reason='maint'), horsies.Applied)
        st2 = await rt.app.schedules.state('int-sched')
        assert isinstance(st2, horsies.Found) and st2.value.state is horsies.ScheduleStateCode.PAUSED
        assert isinstance(await rt.app.schedules.resume('int-sched', reason='back'), horsies.Applied)

        # The change gave the schedule another pattern, so the first fire time of the old one is no fire time any more.
        st3 = await rt.app.schedules.state('int-sched')
        assert isinstance(st3, horsies.Found) and st3.value.next_fire_at is not None, st3
        fired = await rt.app.schedules.fire('int-sched', fire_time=st3.value.next_fire_at, reason='manual')
        assert isinstance(fired, horsies.Fired), fired

        fires_page = await rt.app.schedules.fires('int-sched', page_size=10)
        assert isinstance(fires_page, horsies.Found), fires_page
        assert len(fires_page.value.items) >= 1

        assert isinstance(await rt.app.schedules.remove('int-sched', reason='done'), horsies.Applied)
