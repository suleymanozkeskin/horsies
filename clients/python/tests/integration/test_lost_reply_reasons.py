# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Every lost-reply outcome reports the exact retry value the core sends, and mismatched retry values are defects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Never
from zoneinfo import ZoneInfo

import pytest

import perennial
from perennial._reasons import (
    CallName,
    PerennialDefect,
    LostReply,
    ReasonSubject,
    ReplyLost,
    RetryCondition,
)
from perennial.core.outcome_map import WriteVerb, failed_write
from perennial.core.refusals import CallAgainWire, LostWriteWire
from tests.flow_support import Num, ok_task
from tests.give_up_bounds import LOST_REPLY_GIVE_UP, REPAIR_GIVE_UP

_LIMIT = perennial.RunLimit('lr_limit', initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
_QUEUE = perennial.Queue('lr_queue', priority=10)


@perennial.signal('lr_ping', buffer_limit=10)
@dataclass(frozen=True)
class _Ping(perennial.Signal[Never]):
    value: int


@perennial.durable_function(
    'lr_wf',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    signals=(_Ping,),
)
async def _wf(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    _ = data
    got = await ctx.wait(_Ping.arrival(), until=timedelta(minutes=1))
    if isinstance(got, perennial.SignalReceived):
        return perennial.Ok(got.payload.value)
    return perennial.Ok(0)


@perennial.task(
    'lr_queue_task',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
    queue=_QUEUE,
    run_limit=_LIMIT,
)
async def _lr_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


_DEFS = perennial.Definitions(tasks=(ok_task, _lr_task), workflows=(_wf,))


def _subject(call: CallName) -> ReasonSubject:
    return ReasonSubject(call=call, target=None)


def _call_again(call: CallName) -> CallAgainWire:
    return CallAgainWire(subject=_subject(call), detail='lost call again')


def _unkeyed_lost(call: CallName) -> LostWriteWire:
    return LostWriteWire(
        retry=RetryCondition.ONLY_AS_REPEAT,
        why=ReplyLost(),
        subject=_subject(call),
        detail='lost repeat',
        new_runs=(),
        text='lost-text',
        decoder=None,
    )


def _keyed_lost(call: CallName) -> LostWriteWire:
    return LostWriteWire(
        retry=RetryCondition.SAME_CALL_AGAIN,
        why=ReplyLost(),
        subject=_subject(call),
        detail='lost keyed',
        new_runs=(),
        text='lost-text',
        decoder=None,
    )


@pytest.mark.parametrize(
    ('verb', 'bad_refusal'),
    [
        (WriteVerb.APPLY, _call_again(CallName.CANCEL_RUN)),
        (WriteVerb.APPLY, _keyed_lost(CallName.CANCEL_RUN)),
        (WriteVerb.APPLY, _unkeyed_lost(CallName.CANCEL_RUN)),
        (WriteVerb.CREATE_SCHEDULE, _call_again(CallName.CREATE_SCHEDULE)),
        (WriteVerb.FIRE_SCHEDULE, _call_again(CallName.FIRE_SCHEDULE)),
        (WriteVerb.REGISTER_READER, _unkeyed_lost(CallName.REGISTER_FEED_READER)),
        (WriteVerb.REMOVE, _unkeyed_lost(CallName.UNREGISTER_FEED_READER)),
        (WriteVerb.FEED_READ, _unkeyed_lost(CallName.READ_FEED)),
    ],
)
def test_mismatched_lost_reply_retry_is_a_defect_with_subject_and_cause(
    verb: WriteVerb,
    bad_refusal: CallAgainWire | LostWriteWire,
) -> None:
    with pytest.raises(PerennialDefect) as raised:
        failed_write(bad_refusal, verb, decoder=lambda r: r)
    assert verb.value in str(raised.value), raised.value
    assert 'retry' in str(raised.value), raised.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_every_lost_reply_outcome_reports_the_retry_the_core_sends(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url, give_up_after=LOST_REPLY_GIVE_UP)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(ok_task, Num(n=1))
        assert isinstance(sent, perennial.Sent), sent

        rt.lose_reply_until_give_up(perennial.CallName.CANCEL_RUN)
        cancelled = await rt.app.cancel(sent.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        assert isinstance(cancelled, perennial.MaybeApplied), cancelled
        assert isinstance(cancelled.reason, LostReply)
        assert cancelled.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE, cancelled

        rt.lose_reply_until_give_up(perennial.CallName.PAUSE_QUEUE)
        paused = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        assert isinstance(paused, perennial.MaybeApplied), paused
        assert paused.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE, paused

        rt.lose_reply_until_give_up(perennial.CallName.SET_MAX_OPEN)
        max_open = await rt.app.limits.set_max_open('lr_limit', max_open=2, reason='lost limit')
        assert isinstance(max_open, perennial.MaybeApplied), max_open
        assert max_open.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE, max_open

        rt.lose_reply_until_give_up(perennial.CallName.CREATE_SCHEDULE)
        sched = await rt.app.schedules.create(
            'lr_sched',
            ok_task,
            Num(n=1),
            pattern=perennial.SchedulePattern.hourly(minute=0),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='lost create',
        )
        assert isinstance(sched, perennial.MaybeScheduleCreated), sched
        assert sched.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE, sched

        created_sched = await rt.app.schedules.create(
            'lr_sched_fire',
            ok_task,
            Num(n=1),
            pattern=perennial.SchedulePattern.hourly(minute=0),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='for fire',
        )
        assert isinstance(created_sched, perennial.ScheduleCreated), created_sched

        rt.lose_reply_until_give_up(perennial.CallName.FIRE_SCHEDULE)
        fired = await rt.app.schedules.fire(
            'lr_sched_fire',
            fire_time=datetime.now(UTC).replace(minute=0, second=0, microsecond=0),
            reason='lost fire',
        )
        assert isinstance(fired, perennial.MaybeFired), fired
        assert fired.reason.retry is RetryCondition.SAME_CALL_READS_THE_STATE, fired

        rt.lose_reply_until_give_up(perennial.CallName.REGISTER_FEED_READER)
        reg = await rt.app.feed.register('lr_reader', start=perennial.FeedStart.NOW, max_lag=timedelta(minutes=5))
        assert isinstance(reg, perennial.MaybeReaderRegistered), reg
        assert reg.reason.retry is RetryCondition.SAME_CALL_AGAIN, reg

        registered = await rt.app.feed.register('lr_reader_live', start=perennial.FeedStart.NOW, max_lag=timedelta(minutes=5))
        assert isinstance(registered, perennial.ReaderRegistered), registered

        rt.lose_reply_until_give_up(perennial.CallName.READ_FEED)
        read = await rt.app.feed.acknowledge_and_read('lr_reader_live', acknowledge_to=registered.position, max_wait=timedelta(milliseconds=100))
        assert isinstance(read, perennial.MaybeAcknowledged), read
        assert read.reason.retry is RetryCondition.SAME_CALL_AGAIN, read

        rt.lose_reply_until_give_up(perennial.CallName.UNREGISTER_FEED_READER)
        unreg = await rt.app.feed.unregister('lr_reader_live')
        assert isinstance(unreg, perennial.MaybeReaderRemoved), unreg
        assert unreg.reason.retry is RetryCondition.SAME_CALL_AGAIN, unreg

        started = await rt.app.start(_wf, Num(n=1))
        assert isinstance(started, perennial.Started), started

        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL)
        sig_unkeyed = await rt.app.signal(started.run, _Ping(value=1))
        assert isinstance(sig_unkeyed, perennial.MaybeSignaled), sig_unkeyed
        assert sig_unkeyed.reason.retry is RetryCondition.ONLY_AS_REPEAT, sig_unkeyed

        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL)
        sig_keyed = await rt.app.signal(started.run, _Ping(value=2), dedup_key='lr-dedup-1')
        assert isinstance(sig_keyed, perennial.MaybeKeyedSignaled), sig_keyed
        assert sig_keyed.reason.retry is RetryCondition.SAME_CALL_AGAIN, sig_keyed

        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL_OR_START)
        sos = await rt.app.signal_or_start(
            _wf,
            Num(n=1),
            _Ping(value=4),
            key=perennial.Once.forever('lr-sos'),
            dedup_key='lr-sos-dedup',
        )
        assert isinstance(sos, perennial.MaybeSignaledOrStarted), sos
        assert sos.reason.retry is RetryCondition.SAME_CALL_AGAIN, sos


async def _idle(rt: perennial.TestRuntime) -> None:
    ran = await rt.run_until_idle(max_items=200)
    assert isinstance(ran, perennial.Ok), ran


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_keyed_rerun_names_its_run_and_the_same_call_again_answers_that_run(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url, give_up_after=REPAIR_GIVE_UP)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(_lr_task, Num(n=1))
        started = await rt.app.start(_wf, Num(n=1))
        assert isinstance(sent, perennial.Sent) and isinstance(started, perennial.Started), (sent, started)
        for cancelled in (
            await rt.app.cancel(sent.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='a source to rerun'),
            await rt.app.cancel(
                started.run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='a source to rerun'
            ),
        ):
            assert isinstance(cancelled, perennial.Applied), cancelled
        await _idle(rt)

        for source in (sent.run, started.run):
            key = perennial.Once('lr-until-give-up', keep=timedelta(days=1))
            rt.lose_reply_until_give_up(perennial.CallName.RERUN)
            lost = await rt.app.rerun_keyed(source, reason='again', key=key)
            assert isinstance(lost, perennial.MaybeKeyedRerun), lost
            assert lost.reason.retry is RetryCondition.SAME_CALL_AGAIN, lost
            again = await rt.app.rerun_keyed(source, reason='again', key=key)
            assert isinstance(again, perennial.AlreadyRerun), again
            assert again.run.id == lost.run.id, (again, lost)

            # The run of the task ends here, so the run limit has a place for the next rerun, and only one: the call
            # that loses its reply once finds the run that it made.
            await _idle(rt)
            rt.lose_next_reply(perennial.CallName.RERUN)
            repaired = await rt.app.rerun_keyed(
                source, reason='again', key=perennial.Once('lr-once', keep=timedelta(days=1))
            )
            assert isinstance(repaired, perennial.Rerun), repaired
