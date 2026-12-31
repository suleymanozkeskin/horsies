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

import perennial

type _AsgiMessage = MutableMapping[str, Any]  # SAFETY: an ASGI message is the ASGI 3.0 message mapping; each read narrows the value.

Q_MAIN = perennial.Queue('int_main', priority=1)
Q_WF = perennial.Queue('int_wf', priority=2)
CAP_WAIT = perennial.RunLimit('int_cap_wait', initial_max_open=1, when_full=perennial.WhenFull.WAIT)
CAP_REFUSE = perennial.RunLimit('int_cap_refuse', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
PATCH_V2 = perennial.Patch('int-patch-v2')


class _IntTempErr(perennial.Error, code='INT_TEMP'):
    attempt_no: int


class _IntPermErr(perennial.Error, code='INT_PERM'):
    reason: str


@dataclass(frozen=True)
class _TenantReq:
    tenant: str
    value: int


@dataclass(frozen=True)
class _RetryReq:
    fail_kind: str
    succeed_on: int


@perennial.signal('int.ping', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class _PingSig(perennial.Signal[str]):
    tag: str


@perennial.signal('int.tight', buffer_limit=1)
@dataclass(frozen=True)
class _TightSig(perennial.Signal[None]):
    seq: int


@perennial.task(
    'int_double',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _int_double(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int, _IntPermErr]:
    _ = attempt
    if x < 0:
        return perennial.Err(_IntPermErr(reason=f'neg:{x}'))
    return perennial.Ok(x * 2)


@perennial.task(
    'int_inline_step',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=5),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _int_inline_step(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x + 10)


@perennial.task(
    'int_exp_retry',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=2),
        max_delay=timedelta(seconds=30),
        jitter_pct=0,
        on=(_IntTempErr,),
    ),
    retention=perennial.Retention.days(7),
)
async def _int_exp_retry(attempt: perennial.AsyncAttempt, req: _RetryReq) -> perennial.TaskResult[int, _IntTempErr | _IntPermErr]:
    if req.fail_kind == 'perm':
        return perennial.Err(_IntPermErr(reason='immediate-stop'))
    if attempt.number < req.succeed_on:
        return perennial.Err(_IntTempErr(attempt_no=attempt.number))
    return perennial.Ok(attempt.number)


@perennial.task(
    'int_tenant_wait',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    run_limit=CAP_WAIT.per_key(field='tenant'),
)
async def _int_tenant_wait(attempt: perennial.AsyncAttempt, req: _TenantReq) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(f'{req.tenant}:{req.value}')


@perennial.task(
    'int_refuse_limited',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
    run_limit=CAP_REFUSE,
)
async def _int_refuse_limited(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(x)


_HOOK_RECORDS: list[tuple[str, int, int]] = []


@perennial.task(
    'int_end_hook',
    execution=perennial.Execution.SHARED,
    queue=Q_MAIN,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _int_end_hook(
    attempt: perennial.AsyncAttempt,
    hook: perennial.RunEndHookInput[int, int, _IntPermErr],
) -> perennial.TaskResult[None]:
    _ = attempt
    assert isinstance(hook.end, perennial.Completed)
    _HOOK_RECORDS.append(('COMPLETED', hook.end.value, hook.input))
    return perennial.Ok(None)


@perennial.database_step_task(
    'int_db_batch_step',
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
)
async def _int_db_batch_step(tx: perennial.AsyncCallerTransaction, base: int) -> perennial.DatabaseStepResult[list[str]]:
    res = await tx.now.send_batch(
        _int_double,
        (perennial.SendItem(base + 1), perennial.SendItem(base + 2)),
    )
    assert isinstance(res, perennial.BatchSentOnCommit), res
    return perennial.Ok([run.id.to_text() for run in res.runs])


@perennial.durable_function(
    'int_simple_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_simple_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    r = await ctx.run_step(_int_double, x)
    assert isinstance(r, perennial.Completed), r
    return perennial.Ok(r.value)


@perennial.durable_function(
    'int_parallel_steps_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_parallel_steps_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    inline_res = await ctx.run_inline_step(_int_inline_step, x)
    assert isinstance(inline_res, perennial.Completed), inline_res

    p1 = await ctx.start_step(_int_double, x)
    p2 = await ctx.start_step(_int_double, x + 1)
    r1, r2 = await ctx.wait_all(p1, p2)
    assert isinstance(r1, perennial.Completed) and isinstance(r2, perennial.Completed)

    # Start an extra step and stop it explicitly.
    p3 = await ctx.start_step(_int_double, x + 2)
    await ctx.stop_steps(p3)
    return perennial.Ok(inline_res.value + r1.value + r2.value)


@perennial.durable_function(
    'int_replay_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    patches=(PATCH_V2,),
)
async def _int_replay_flow(ctx: perennial.AsyncWorkflowContext, seed: str) -> perennial.WorkflowResult[str]:
    t0 = await ctx.now()
    u0 = await ctx.new_id()
    rec = await ctx.record(lambda: f'rec:{seed}')
    assert isinstance(rec, perennial.Ok)
    patched = await ctx.patch_applies(PATCH_V2)
    await ctx.sleep(timedelta(seconds=30))
    step_res = await ctx.run_step(_int_double, 5)
    assert isinstance(step_res, perennial.Completed)
    return perennial.Ok(f'{rec.value}:{patched}:{step_res.value}:{u0.version}:{int(t0.timestamp())}')


@perennial.durable_function(
    'int_signal_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    signals=(_PingSig, _TightSig),
)
async def _int_signal_flow(ctx: perennial.AsyncWorkflowContext, mode: str) -> perennial.WorkflowResult[str]:
    if mode == 'buffer_sleep':
        await ctx.sleep(timedelta(minutes=5))
        return perennial.Ok('slept')
    match await ctx.wait(_PingSig.arrival(match_key='m1'), until=timedelta(minutes=10)):
        case perennial.SignalReceived(payload=_PingSig(tag=tag)) as sig:
            await ctx.reply(sig, f'first:{tag}')
            if mode == 'double_reply':
                await ctx.reply(sig, f'second:{tag}')
            if mode == 'hidden_double_reply':
                with pytest.raises(perennial.PerennialDefect):
                    await ctx.reply(sig, f'second:{tag}')
            return perennial.Ok(f'replied:{tag}')
        case _:
            return perennial.Ok('timeout')


@perennial.durable_function(
    'int_end_request_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_end_request_flow(ctx: perennial.AsyncWorkflowContext, tag: str) -> perennial.WorkflowResult[str]:
    match await ctx.wait(perennial.EndRequest.arrival(), until=timedelta(minutes=30)):
        case perennial.EndRequested() as requested:
            return requested.end_run_cancelled()
        case _:
            return perennial.Ok(f'no-end:{tag}')


@perennial.durable_function(
    'int_segment_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    max_steps_per_segment=5,
)
async def _int_segment_flow(ctx: perennial.AsyncWorkflowContext, remaining: int) -> perennial.WorkflowResult[int]:
    left_before = ctx.segment_steps_left()
    assert left_before >= 1
    res = await ctx.run_step(_int_double, remaining)
    assert isinstance(res, perennial.Completed)
    if remaining > 1:
        ns = ctx.new_segment(_int_segment_flow, remaining - 1)
        assert isinstance(ns, perennial.Ok), ns
        return ns.value
    return perennial.Ok(res.value)


_SEGMENT_REFUSALS_SEEN: list[str] = []


@perennial.durable_function(
    'int_segment_refusal_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_segment_refusal_flow(ctx: perennial.AsyncWorkflowContext, remaining: int) -> perennial.WorkflowResult[int]:
    pending = await ctx.start_step(_int_double, remaining)
    refused = ctx.new_segment(_int_segment_refusal_flow, remaining)
    match refused:
        case perennial.Err(perennial.NewSegmentWithOpenSteps()):
            _SEGMENT_REFUSALS_SEEN.append('NEW_SEGMENT_WITH_OPEN_STEPS')
        case _:
            _SEGMENT_REFUSALS_SEEN.append('UNEXPECTED_OK')
    (outcome,) = await ctx.wait_all(pending)
    assert isinstance(outcome, perennial.Completed), outcome
    return perennial.Ok(outcome.value)


_CMD_FLOW_FAIL: dict[str, bool] = {'crash': False}


@perennial.durable_function(
    'int_cmd_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_cmd_flow(ctx: perennial.AsyncWorkflowContext, mode: str) -> perennial.WorkflowResult[str]:
    if mode == 'crash' and _CMD_FLOW_FAIL['crash']:
        raise RuntimeError('intentional quarantine bug')
    await ctx.sleep(timedelta(seconds=20))
    return perennial.Ok(f'done:{mode}')


@perennial.durable_function(
    'int_db_batch_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
)
async def _int_db_batch_flow(ctx: perennial.AsyncWorkflowContext, base: int) -> perennial.WorkflowResult[list[str]]:
    res = await ctx.run_database_step(_int_db_batch_step, base)
    assert isinstance(res, perennial.Completed), res
    return perennial.Ok(res.value)


@perennial.graph(
    'int_hook_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=perennial.Retention.days(7),
    end_hooks=(perennial.EndHook.task(_int_end_hook, start_within=timedelta(minutes=5)),),
    check_inputs=(3,),
)
def _int_hook_graph(g: perennial.GraphBuilder, x: int) -> perennial.GraphEnd[int]:
    a = g.task('a', _int_double, x)
    b = g.task('b', _int_double, -1)
    q = g.join('q', perennial.QuorumOf(1, a, b))
    final = g.task('final', _int_double, 10, waits_for=perennial.AllOf(q))
    return g.end(output=final, completes_when=perennial.AllOf(final))


_INT_DEFS = perennial.Definitions(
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


async def _open_rt(db_url: str, *, wake_up_crash_limit: int = 2) -> perennial.TestRuntime:
    res = await perennial.TestRuntime.create(_INT_DEFS, url=db_url, wake_up_crash_limit=wake_up_crash_limit)
    assert isinstance(res, perennial.Ok), res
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


async def _idle(rt: perennial.TestRuntime, max_items: int = 400) -> None:
    res = await rt.run_until_idle(max_items=max_items)
    assert isinstance(res, perennial.Ok), res


# ---------------------------------------------------------------------------
# 1. Once forever, window expiry, run_for_key, send_batch/start_batch
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_once_forever_and_window_expiry_on_clock_advance(db_url: str) -> None:
    """`Once.forever` stays deduplicated across virtual years while a timed `Once` window expires."""
    async with await _open_rt(db_url) as rt:
        k_forever = perennial.Once.forever('forever-k1')
        s1 = await rt.app.send_keyed(_int_double, 4, key=k_forever)
        assert isinstance(s1, perennial.Sent)
        await _idle(rt)

        k_timed = perennial.Once('timed-k1', keep=timedelta(minutes=5))
        t1 = await rt.app.send_keyed(_int_double, 5, key=k_timed)
        assert isinstance(t1, perennial.Sent)
        await _idle(rt)

        # Advance past timed window (and 30 days) -> timed key expires, forever key stays kept.
        assert isinstance(await rt.clock.advance(timedelta(days=30)), perennial.Ok)
        await _idle(rt)

        s2 = await rt.app.send_keyed(_int_double, 4, key=k_forever)
        assert isinstance(s2, perennial.AlreadySent)
        assert s2.run.id == s1.run.id

        t2 = await rt.app.send_keyed(_int_double, 6, key=k_timed)
        assert isinstance(t2, perennial.Sent)
        assert t2.run.id != t1.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_for_key_found_and_no_key_row(db_url: str) -> None:
    """`app.run_for_key` returns `Found` for an existing task/workflow key and `NoRunForKey` for an absent key."""
    async with await _open_rt(db_url) as rt:
        assert isinstance(await rt.app.run_for_key(_int_double, 'absent-task-key'), perennial.NoRunForKey)
        assert isinstance(await rt.app.run_for_key(_int_simple_flow, 'absent-wf-key'), perennial.NoRunForKey)

        s = await rt.app.send_keyed(_int_double, 7, key=perennial.Once('present-task-key', keep=timedelta(minutes=5)))
        assert isinstance(s, perennial.Sent)
        found_t = await rt.app.run_for_key(_int_double, 'present-task-key')
        assert isinstance(found_t, perennial.Found) and found_t.value.run.id == s.run.id

        w = await rt.app.start_keyed(_int_simple_flow, 8, key=perennial.Once('present-wf-key', keep=timedelta(minutes=5)))
        assert isinstance(w, perennial.Started)
        found_w = await rt.app.run_for_key(_int_simple_flow, 'present-wf-key')
        assert isinstance(found_w, perennial.Found) and found_w.value.run.id == w.run.id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_send_batch_and_start_batch_success_and_item_refusal(db_url: str) -> None:
    """`send_batch` and `start_batch` succeed for valid batches and report `BatchItemRefused` on per-item limits."""
    async with await _open_rt(db_url) as rt:
        # 1. Valid start_batch.
        sb = await rt.app.start_batch(
            _int_simple_flow,
            (perennial.StartItem(3), perennial.StartItem(4)),
        )
        assert isinstance(sb, perennial.BatchStarted), sb
        assert len(sb.answers) == 2
        await _idle(rt)
        r0 = await rt.app.wait(sb.answers[0].run, max_wait=timedelta(seconds=5))
        r1 = await rt.app.wait(sb.answers[1].run, max_wait=timedelta(seconds=5))
        assert r0 == perennial.Completed(6) and r1 == perennial.Completed(8)

        # 2. Batch exceeding RunLimit(initial_max_open=1, REFUSE) returns BatchItemRunLimitFull.
        refused = await rt.app.send_batch(
            _int_refuse_limited,
            (perennial.SendItem(1), perennial.SendItem(2)),
        )
        assert isinstance(refused, perennial.NotSent), refused
        assert isinstance(refused.reason, perennial.BatchItemRunLimitFull), refused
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
        assert isinstance(s_perm, perennial.Sent)
        await _idle(rt)
        r_perm = await rt.app.wait(s_perm.run, max_wait=timedelta(seconds=5))
        assert isinstance(r_perm, _IntPermErr) and r_perm.reason == 'immediate-stop'
        att_perm = await rt.app.attempts(s_perm.run)
        assert isinstance(att_perm, perennial.Found) and len(att_perm.value) == 1

        # 2. Listed error retries with exponential backoff until attempt 3 succeeds.
        s_exp = await rt.app.send(_int_exp_retry, _RetryReq(fail_kind='temp', succeed_on=3))
        assert isinstance(s_exp, perennial.Sent)
        await _idle(rt)
        for _ in range(4):
            assert isinstance(await rt.clock.advance(timedelta(seconds=15)), perennial.Ok)
            await _idle(rt)
        r_exp = await rt.app.wait(s_exp.run, max_wait=timedelta(seconds=5))
        assert r_exp == perennial.Completed(3)
        att_exp = await rt.app.attempts(s_exp.run)
        assert isinstance(att_exp, perennial.Found) and len(att_exp.value) == 3


@pytest.mark.integration
@pytest.mark.asyncio
async def test_run_limit_wait_queuing_and_per_key_tenant_isolation(db_url: str) -> None:
    """`WhenFull.WAIT` queues same-key runs while isolating distinct `per_key` tenants; `limits.state` reports slots."""
    async with await _open_rt(db_url) as rt:
        s_a1 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t1', value=1))
        s_a2 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t1', value=2))
        s_b1 = await rt.app.send(_int_tenant_wait, _TenantReq(tenant='t2', value=3))
        assert isinstance(s_a1, perennial.Sent) and isinstance(s_a2, perennial.Sent) and isinstance(s_b1, perennial.Sent)

        lim_st = await rt.app.limits.state('int_cap_wait')
        assert isinstance(lim_st, perennial.Found), lim_st
        assert lim_st.value.max_open == 1

        listed = await rt.app.limits.list_runs('int_cap_wait', key='t1', page_size=10)
        assert isinstance(listed, perennial.Found), listed
        assert len(listed.value.items) >= 1

        await _idle(rt)
        assert await rt.app.wait(s_a1.run, max_wait=timedelta(seconds=5)) == perennial.Completed('t1:1')
        assert await rt.app.wait(s_a2.run, max_wait=timedelta(seconds=5)) == perennial.Completed('t1:2')
        assert await rt.app.wait(s_b1.run, max_wait=timedelta(seconds=5)) == perennial.Completed('t2:3')


# ---------------------------------------------------------------------------
# 3. ValueCodec encryption/erasure and refuse_sends_and_starts
# ---------------------------------------------------------------------------


class _XorEraseCodec(perennial.ValueCodec):
    """Simple reversible byte transform with key-based erasure returning `None`."""

    def __init__(self, *, erase_marker: bytes) -> None:
        self._erase_marker = erase_marker

    def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
        _ = context
        return b'ENC1:' + bytes(b ^ 0x5A for b in data)

    def decode(self, data: bytes, context: perennial.CodecContext) -> bytes | None:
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
        created = perennial.AsyncPerennial.create(
            _INT_DEFS,
            database=perennial.Database(url=db_url),
            value_codec=codec,
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            ok_sent = await app.send(_int_double, 12)
            assert isinstance(ok_sent, perennial.Sent), ok_sent
            ok_in = await app.input(ok_sent.run)
            assert ok_in == perennial.Found(12)

            erased_sent = await app.send(_int_double, 999)
            assert isinstance(erased_sent, perennial.Sent), erased_sent
            erased_in = await app.input(erased_sent.run)
            assert isinstance(erased_in, perennial.NotRead), erased_in
            assert isinstance(erased_in.reason, perennial.ValueErased), erased_in


@pytest.mark.integration
@pytest.mark.asyncio
async def test_refuse_sends_and_starts_blocks_writes_but_allows_reads(db_url: str) -> None:
    """`refuse_sends_and_starts=True` refuses `send`/`start`/`send_batch`/`start_batch` while allowing read ops."""
    async with await _open_rt(db_url) as rt:
        seeded = await rt.app.send(_int_double, 2)
        assert isinstance(seeded, perennial.Sent)

        created = perennial.AsyncPerennial.create(
            _INT_DEFS,
            database=perennial.Database(url=db_url),
            refuse_sends_and_starts=True,
        )
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            r_send = await app.send(_int_double, 3)
            assert isinstance(r_send, perennial.NotSent)
            assert isinstance(r_send.reason, perennial.DeployError)
            assert r_send.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_start = await app.start(_int_simple_flow, 3)
            assert isinstance(r_start, perennial.NotStarted)
            assert isinstance(r_start.reason, perennial.DeployError)
            assert r_start.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_sbatch = await app.send_batch(_int_double, (perennial.SendItem(1),))
            assert isinstance(r_sbatch, perennial.NotSent)
            assert isinstance(r_sbatch.reason, perennial.DeployError)
            assert r_sbatch.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            r_stbatch = await app.start_batch(_int_simple_flow, (perennial.StartItem(1),))
            assert isinstance(r_stbatch, perennial.NotStarted)
            assert isinstance(r_stbatch.reason, perennial.DeployError)
            assert r_stbatch.reason.code is perennial.DeployCode.SENDS_AND_STARTS_TURNED_OFF

            # Read operations still succeed.
            assert isinstance(await app.ops.database_time(), perennial.Found)
            assert isinstance(await app.state(seeded.run), perennial.Found)


# ---------------------------------------------------------------------------
# 4. Durable functions: inline/parallel/stop, replay_test, signals, end request, segments, commands
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_inline_step_parallel_wait_all_and_stop_steps(db_url: str) -> None:
    """Durable workflow runs inline step, fans out `start_step` + `wait_all`, and stops an extra pending step."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_parallel_steps_flow, 4)
        assert isinstance(started, perennial.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        # (4+10) + (4*2) + (5*2) = 14 + 8 + 10 = 32
        assert res == perennial.Completed(32)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_replay_determinism_and_ops_replay_test(db_url: str) -> None:
    """`ctx.now`/`ctx.new_id`/`ctx.record`/`ctx.patch_applies` replay cleanly and `ops.replay_test` reports 0 divergences."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_replay_flow, 'alpha')
        assert isinstance(started, perennial.Started), started
        await _idle(rt)

        # Open sleeping durable run is replayed by ops.replay_test with zero divergences.
        rep = await rt.app.ops.replay_test(max_runs=10)
        assert isinstance(rep, perennial.ReplayClean), rep
        assert rep.report.tested >= 1

        assert isinstance(await rt.clock.advance(timedelta(seconds=60)), perennial.Ok)
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, perennial.Completed) and res.value.startswith('rec:alpha:True:10:7:')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_signal_reply_dedup_conflict(db_url: str) -> None:
    """Signal `dedup_key` conflict returns `NotSignaled(SignalDedupKeyConflict)`, and the first reply reaches `wait_reply`."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, 'wait')
        assert isinstance(started, perennial.Started)
        wf_ref = started.run
        await _idle(rt)

        s1 = await rt.app.signal(wf_ref, _PingSig(tag='one'), match_key='m1', dedup_key='dk-1')
        assert isinstance(s1, perennial.Signaled), s1

        # Same dedup_key + different payload -> SignalDedupKeyConflict.
        s_conflict = await rt.app.signal(wf_ref, _PingSig(tag='two'), match_key='m1', dedup_key='dk-1')
        assert isinstance(s_conflict, perennial.NotSignaled), s_conflict
        assert isinstance(s_conflict.reason, perennial.SignalDedupKeyConflict), s_conflict

        await _idle(rt)
        reply = await rt.app.wait_reply(s1.sent, max_wait=timedelta(seconds=5))
        assert reply == perennial.Replied('first:one')
        done = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert done == perennial.Completed('replied:one')


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['double_reply', 'hidden_double_reply'])
async def test_durable_second_reply_to_one_signal_is_a_defect_that_quarantines_the_run(db_url: str, mode: str) -> None:
    """A second `ctx.reply` to one signal is a defect (`reply` has no outcome). The run is quarantined with the call, also
    when the body catches the defect, and the second reply is no step of the run."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, mode)
        assert isinstance(started, perennial.Started)
        await _idle(rt)
        signaled = await rt.app.signal(started.run, _PingSig(tag='x'), match_key='m1')
        assert isinstance(signaled, perennial.Signaled), signaled
        await _idle(rt)
        state = await rt.app.state(started.run)
        assert isinstance(state, perennial.Found)
        assert isinstance(state.value.state, perennial.WorkflowRunQuarantined), state
        quarantine = state.value.state.quarantine
        assert quarantine.reason is perennial.QuarantineReason.WORKFLOW_CODE_RAISED, quarantine
        assert 'ctx.reply is refused: ' in quarantine.detail, quarantine
        assert '(SIGNAL_ALREADY_REPLIED)' in quarantine.detail, quarantine
        page = await rt.app.steps(started.run, page_size=50)
        assert isinstance(page, perennial.Found), page
        assert len(page.value.items) == 2, page


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_signal_buffer_full_refusal(db_url: str) -> None:
    """Exceeding a signal's `buffer_limit` while unconsumed returns `NotSignaled(SignalBufferFull)`."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_signal_flow, 'buffer_sleep')
        assert isinstance(started, perennial.Started)
        wf_ref = started.run
        await _idle(rt)

        first = await rt.app.signal(wf_ref, _TightSig(seq=1))
        assert isinstance(first, perennial.Signaled), first
        second = await rt.app.signal(wf_ref, _TightSig(seq=2))
        assert isinstance(second, perennial.NotSignaled), second
        assert isinstance(second.reason, perennial.SignalBufferFull), second


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_request_end_arrival_and_end_run_cancelled(db_url: str) -> None:
    """`app.request_end` delivers `EndRequested` to `EndRequest.arrival()` and `end_run_cancelled()` ends the run cancelled."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_end_request_flow, 'graceful')
        assert isinstance(started, perennial.Started)
        wf_ref = started.run
        await _idle(rt)

        req = await rt.app.request_end(wf_ref, window=timedelta(minutes=5), reason='shutdown')
        assert isinstance(req, perennial.EndRequestRecorded), req
        await _idle(rt)

        ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.NotCompleted), ended
        assert isinstance(ended.reason, perennial.Cancelled), ended


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_new_segment_and_segment_steps_left(db_url: str) -> None:
    """`ctx.segment_steps_left()` tracks remaining budget and `ctx.new_segment` rolls execution cleanly into a fresh segment."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_segment_flow, 3)
        assert isinstance(started, perennial.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert res == perennial.Completed(2)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_durable_refused_new_segment_gives_the_same_refusal_on_replay(db_url: str) -> None:
    """`ctx.new_segment` with a step open is refused; the wake-up after the wait replays the same refusal."""
    _SEGMENT_REFUSALS_SEEN.clear()
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_segment_refusal_flow, 2)
        assert isinstance(started, perennial.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert res == perennial.Completed(4), (res, await _quarantine_detail(rt, started.run))
        page = await rt.app.steps(started.run, page_size=50)
        assert isinstance(page, perennial.Found), page
        refusal_steps = [s for s in page.value.items if s.kind is perennial.StepKind.RECORDED_VALUE]
        assert len(refusal_steps) >= 1, page.value.items
        for step in refusal_steps:
            # A recorded value is a step of no definition: only the list of the steps gives its facts.
            one = await rt.app.step(started.run, step.number, _int_segment_refusal_flow)
            assert isinstance(one, perennial.NotRead) and isinstance(one.reason, perennial.InvalidCall), one
            assert one.reason.code is perennial.InvalidCallCode.STEP_OF_ANOTHER_DEFINITION, one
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
        assert isinstance(started, perennial.Started), started
        wf_ref = started.run
        await _idle(rt)

        if cmd_case == 'pause_resume':
            p = await rt.app.pause(wf_ref, reason='hold')
            assert isinstance(p, perennial.Applied), p
            st = await rt.app.state(wf_ref)
            assert isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.WorkflowRunPaused)
            r = await rt.app.resume(wf_ref, reason='continue')
            assert isinstance(r, perennial.Applied), r
            assert isinstance(await rt.clock.advance(timedelta(seconds=30)), perennial.Ok)
            await _idle(rt)
            assert await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5)) == perennial.Completed('done:ok')
        elif cmd_case == 'quarantine_fail':
            st = await rt.app.state(wf_ref)
            assert isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.WorkflowRunQuarantined)
            f = await rt.app.fail(
                wf_ref,
                running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS,
                reason='operator fail',
            )
            assert isinstance(f, perennial.Applied), f
            await _idle(rt)
            ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
            assert isinstance(ended, perennial.NotCompleted), ended
            assert isinstance(ended.reason, perennial.BuiltInFailure), ended
        else:
            st = await rt.app.state(wf_ref)
            assert isinstance(st, perennial.Found) and isinstance(st.value.state, perennial.WorkflowRunQuarantined)
            c = await rt.app.cancel(
                wf_ref,
                running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS,
                reason='operator cancel',
            )
            assert isinstance(c, perennial.Applied), c
            await _idle(rt)
            ended = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
            assert isinstance(ended, perennial.NotCompleted), ended
            assert isinstance(ended.reason, perennial.Cancelled), ended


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
        assert isinstance(started, perennial.Started), started
        wf_ref = started.run
        await _idle(rt)

        res = await rt.app.wait(wf_ref, max_wait=timedelta(seconds=5))
        assert res == perennial.Completed(20)
        assert ('COMPLETED', 20, 3) in _HOOK_RECORDS

        hooks = await rt.app.end_hooks(wf_ref)
        assert isinstance(hooks, perennial.Found), hooks
        assert len(hooks.value.runs) == 1


@pytest.mark.integration
@pytest.mark.asyncio
async def test_blocking_caller_transaction_commit_and_rollback(db_url: str) -> None:
    """Blocking `Perennial.transaction(psycopg_conn)` commits atomically with caller SQL and rolls back on abort."""
    async with await _open_rt(db_url) as rt:
        def _run_sync_txs() -> tuple[perennial.AnyTaskRunRef, perennial.AnyTaskRunRef | None]:
            created = perennial.Perennial.create(_INT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                with psycopg.connect(db_url) as conn:
                    with conn.transaction():
                        conn.execute('CREATE TABLE IF NOT EXISTS caller_audit (tag text PRIMARY KEY)')
                    with conn.transaction():
                        conn.execute("INSERT INTO caller_audit (tag) VALUES ('committed')")
                        tx = sync_app.transaction(conn)
                        c_res = tx.now.send(_int_double, 15)
                        assert isinstance(c_res, perennial.SentOnCommit), c_res
                        committed = c_res.run
                    rolled_back: perennial.AnyTaskRunRef | None = None
                    with pytest.raises(RuntimeError, match='abort sync tx'):
                        with conn.transaction():
                            conn.execute("INSERT INTO caller_audit (tag) VALUES ('aborted')")
                            tx2 = sync_app.transaction(conn)
                            rb_res = tx2.now.send(_int_double, 88)
                            assert isinstance(rb_res, perennial.SentOnCommit), rb_res
                            rolled_back = rb_res.run
                            raise RuntimeError('abort sync tx')
                    rows = conn.execute('SELECT tag FROM caller_audit').fetchall()
                    assert rows == [('committed',)]
                    return committed, rolled_back

        committed, rolled_back = await asyncio.to_thread(_run_sync_txs)
        await _idle(rt)

        assert await rt.app.wait(committed, max_wait=timedelta(seconds=5)) == perennial.Completed(30)

        assert rolled_back is not None
        st = await rt.app.state(rolled_back)
        assert isinstance(st, perennial.NotRead)
        assert isinstance(st.reason, (perennial.RunNotFound, perennial.RunNotFoundMayStillCommit))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_database_step_send_batch_in_caller_transaction(db_url: str) -> None:
    """`@database_step_task` executes `tx.now.send_batch` inside a durable workflow and all batch runs complete."""
    async with await _open_rt(db_url) as rt:
        started = await rt.app.start(_int_db_batch_flow, 10)
        assert isinstance(started, perennial.Started), started
        await _idle(rt)
        res = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(res, perennial.Completed), (res, await _quarantine_detail(rt, started.run))
        assert len(res.value) == 2
        expected = [22, 24]
        for raw_id, exp in zip(res.value, expected, strict=True):
            parsed = perennial.TaskRunId.parse(raw_id)
            assert isinstance(parsed, perennial.Ok), raw_id
            w = await rt.app.wait(_int_double.ref(parsed.value), max_wait=timedelta(seconds=5))
            assert w == perennial.Completed(exp)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_list_runs_all_run_filters(db_url: str) -> None:
    """Every `RunFilter` constructor queries PostgreSQL cleanly via `app.ops.list_runs`."""
    async with await _open_rt(db_url) as rt:
        s_ok = await rt.app.send(_int_double, 2)
        s_err = await rt.app.send(_int_double, -3)
        w_ok = await rt.app.start(_int_simple_flow, 4)
        assert isinstance(s_ok, perennial.Sent) and isinstance(s_err, perennial.Sent) and isinstance(w_ok, perennial.Started)
        await _idle(rt)

        now_res = await rt.app.ops.database_time()
        assert isinstance(now_res, perennial.Found)
        before = now_res.value + timedelta(seconds=5)

        filters = [
            perennial.RunFilter.open_task_runs(task=_int_double, before=before),
            perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.CLAIMED, perennial.TaskRunStateCode.RUNNING, perennial.TaskRunStateCode.CANCELLING}), task=_int_double),
            perennial.RunFilter.ended_task_runs(ends=perennial.NOT_COMPLETED_ENDS, task=_int_double, before=before),
            perennial.RunFilter.open_workflow_runs(workflow=_int_simple_flow, before=before),
            perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.INCLUDED, workflow=_int_simple_flow, before=before),
            perennial.RunFilter.ended_workflow_runs(children=perennial.ChildRuns.LEFT_OUT, ends=perennial.NOT_COMPLETED_ENDS, workflow=_int_simple_flow, before=before),
            perennial.RunFilter.quarantined_workflow_runs(workflow=_int_simple_flow, before=before),
            perennial.RunFilter.steps_of(w_ok.run),
            perennial.RunFilter.children_of(w_ok.run),
            perennial.RunFilter.reruns_of(s_err.run),
        ]
        for flt in filters:
            page = await rt.app.ops.list_runs(flt, page_size=20)
            assert isinstance(page, perennial.Found), f'filter {flt!r} failed: {page!r}'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_ops_web_ui_readonly_asgi_routes_against_db(db_url: str) -> None:
    """`app.ops.web_ui(allow_commands=False)` serves read endpoints and refuses mutating command routes."""
    async with await _open_rt(db_url):
        created = perennial.AsyncPerennial.create(_INT_DEFS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            asgi = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)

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
                        'headers': [(b'host', b'localhost'), (b'content-type', b'application/json')],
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
            pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='typed ref',
        )
        assert isinstance(created, perennial.ScheduleCreated), created
        fired = await rt.app.schedules.fire(
            'typed-ref-sched', fire_time=created.first_fire_at, reason='manual'
        )
        assert isinstance(fired, perennial.Fired), fired
        run = fired.run
        assert isinstance(run, perennial.TaskRunRef), run
        assert run.task_name == 'int_double', run
        again = await rt.app.schedules.fire(
            'typed-ref-sched', fire_time=created.first_fire_at, reason='manual'
        )
        assert isinstance(again, perennial.AlreadyFired), again
        assert isinstance(again.run, perennial.TaskRunRef) and again.run == run, again
        assert isinstance(await rt.app.schedules.remove('typed-ref-sched', reason='done'), perennial.Applied)
        assert isinstance(await rt.clock.advance(timedelta(hours=2)), perennial.Ok)
        await _idle(rt)
        assert isinstance(await rt.app.wait(run, max_wait=timedelta(seconds=5)), perennial.Completed)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_schedule_full_lifecycle_create_state_change_fires_remove(db_url: str) -> None:
    """Schedules support `create`, `state`, `change`, `pause`, `resume`, `fire`, `fires`, and `remove`."""
    async with await _open_rt(db_url) as rt:
        created = await rt.app.schedules.create(
            'int-sched',
            _int_double,
            5,
            pattern=perennial.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='init',
        )
        assert isinstance(created, perennial.ScheduleCreated), created

        st1 = await rt.app.schedules.state('int-sched')
        assert isinstance(st1, perennial.Found), st1
        assert st1.value.state is perennial.ScheduleStateCode.FIRING

        changed = await rt.app.schedules.change(
            'int-sched',
            _int_double,
            6,
            pattern=perennial.SchedulePattern.interval(timedelta(minutes=30)),
            timezone=ZoneInfo('UTC'),
            catch_up=2,
            reason='faster',
        )
        assert isinstance(changed, perennial.Applied), changed

        assert isinstance(await rt.app.schedules.pause('int-sched', reason='maint'), perennial.Applied)
        st2 = await rt.app.schedules.state('int-sched')
        assert isinstance(st2, perennial.Found) and st2.value.state is perennial.ScheduleStateCode.PAUSED
        assert isinstance(await rt.app.schedules.resume('int-sched', reason='back'), perennial.Applied)

        # The change gave the schedule another pattern, so the first fire time of the old one is no fire time any more.
        st3 = await rt.app.schedules.state('int-sched')
        assert isinstance(st3, perennial.Found) and st3.value.next_fire_at is not None, st3
        fired = await rt.app.schedules.fire('int-sched', fire_time=st3.value.next_fire_at, reason='manual')
        assert isinstance(fired, perennial.Fired), fired

        fires_page = await rt.app.schedules.fires('int-sched', page_size=10)
        assert isinstance(fires_page, perennial.Found), fires_page
        assert len(fires_page.value.items) >= 1

        assert isinstance(await rt.app.schedules.remove('int-sched', reason='done'), perennial.Applied)
