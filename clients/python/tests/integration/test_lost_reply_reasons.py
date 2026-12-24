# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Every lost-reply outcome reports the exact retry value the core sends, and mismatched retry values are defects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Never
from zoneinfo import ZoneInfo

import pytest

import horsies
from horsies._reasons import CallName, HorsiesDefect, LostReply, ReasonSubject, RetryCondition
from horsies.core.outcome_map import WriteVerb, failed_write
from horsies.core.refusals import CallAgainWire, LostWriteWire
from tests.flow_support import Num, ok_task

_LIMIT = horsies.RunLimit('lr_limit', initial_max_open=1, when_full=horsies.WhenFull.REFUSE)
_QUEUE = horsies.Queue('lr_queue', priority=10)
# The core reads this bound only after a try failed, so a slow call that gets its answer does not meet it. A call that
# loses every reply commits at its first try, and ends when the bound passes.
_LOST_REPLY_GIVE_UP = timedelta(milliseconds=300)
# For a runtime that also repairs a reply that is lost once: the repair runs only when the first try ends inside the bound.
_REPAIR_GIVE_UP = timedelta(seconds=1)


@horsies.signal('lr_ping', buffer_limit=10)
@dataclass(frozen=True)
class _Ping(horsies.Signal[Never]):
    value: int


@horsies.durable_function(
    'lr_wf',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=horsies.Retention.days(7),
    signals=(_Ping,),
)
async def _wf(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    _ = data
    got = await ctx.wait_first(_Ping.arrival(), until=timedelta(minutes=1))
    if isinstance(got, horsies.First):
        return horsies.Ok(got.value.payload.value)
    return horsies.Ok(0)


@horsies.task(
    'lr_queue_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(7),
    queue=_QUEUE,
    run_limit=_LIMIT,
)
async def _lr_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


_DEFS = horsies.Definitions(tasks=(ok_task, _lr_task), workflows=(_wf,))


def _subject(call: CallName) -> ReasonSubject:
    return ReasonSubject(call=call, target=None)


def _call_again(call: CallName) -> CallAgainWire:
    return CallAgainWire(subject=_subject(call), detail='lost call again')


def _unkeyed_lost(call: CallName) -> LostWriteWire:
    return LostWriteWire(
        retry=RetryCondition.ONLY_AS_REPEAT,
        subject=_subject(call),
        detail='lost repeat',
        new_runs=(),
        text='lost-text',
        decoder=None,
    )


def _keyed_lost(call: CallName) -> LostWriteWire:
    return LostWriteWire(
        retry=RetryCondition.SAME_CALL_AGAIN,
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
    with pytest.raises(HorsiesDefect) as raised:
        failed_write(bad_refusal, verb, decoder=lambda r: r)
    assert verb.value in str(raised.value), raised.value
    assert 'retry' in str(raised.value), raised.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_every_lost_reply_outcome_reports_the_retry_the_core_sends(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url, give_up_after=_LOST_REPLY_GIVE_UP)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(ok_task, Num(n=1))
        assert isinstance(sent, horsies.Sent), sent

        rt.lose_reply_until_give_up(horsies.CallName.CANCEL_RUN)
        cancelled = await rt.app.cancel(sent.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        assert isinstance(cancelled, horsies.MaybeApplied), cancelled
        assert isinstance(cancelled.reason, LostReply)
        assert cancelled.reason.retry is RetryCondition.ONLY_AS_REPEAT, cancelled

        rt.lose_reply_until_give_up(horsies.CallName.PAUSE_QUEUE)
        paused = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        assert isinstance(paused, horsies.MaybeApplied), paused
        assert paused.reason.retry is RetryCondition.ONLY_AS_REPEAT, paused

        rt.lose_reply_until_give_up(horsies.CallName.SET_MAX_OPEN)
        max_open = await rt.app.limits.set_max_open('lr_limit', max_open=2, reason='lost limit')
        assert isinstance(max_open, horsies.MaybeApplied), max_open
        assert max_open.reason.retry is RetryCondition.ONLY_AS_REPEAT, max_open

        rt.lose_reply_until_give_up(horsies.CallName.CREATE_SCHEDULE)
        sched = await rt.app.schedules.create(
            'lr_sched',
            ok_task,
            Num(n=1),
            pattern=horsies.SchedulePattern.hourly(minute=0),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='lost create',
        )
        assert isinstance(sched, horsies.MaybeScheduleCreated), sched
        assert sched.reason.retry is RetryCondition.ONLY_AS_REPEAT, sched

        created_sched = await rt.app.schedules.create(
            'lr_sched_fire',
            ok_task,
            Num(n=1),
            pattern=horsies.SchedulePattern.hourly(minute=0),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='for fire',
        )
        assert isinstance(created_sched, horsies.ScheduleCreated), created_sched

        rt.lose_reply_until_give_up(horsies.CallName.FIRE_SCHEDULE)
        fired = await rt.app.schedules.fire(
            'lr_sched_fire',
            fire_time=datetime.now(UTC).replace(minute=0, second=0, microsecond=0),
            reason='lost fire',
        )
        assert isinstance(fired, horsies.MaybeFired), fired
        assert fired.reason.retry is RetryCondition.ONLY_AS_REPEAT, fired

        rt.lose_reply_until_give_up(horsies.CallName.REGISTER_FEED_READER)
        reg = await rt.app.feed.register('lr_reader', start=horsies.FeedStart.NOW, max_lag=timedelta(minutes=5))
        assert isinstance(reg, horsies.MaybeReaderRegistered), reg
        assert reg.reason.retry is RetryCondition.SAME_CALL_AGAIN, reg

        registered = await rt.app.feed.register('lr_reader_live', start=horsies.FeedStart.NOW, max_lag=timedelta(minutes=5))
        assert isinstance(registered, horsies.ReaderRegistered), registered

        rt.lose_reply_until_give_up(horsies.CallName.READ_FEED)
        read = await rt.app.feed.read('lr_reader_live', after=registered.position, max_wait=timedelta(milliseconds=100))
        assert isinstance(read, horsies.MaybeAcknowledged), read
        assert read.reason.retry is RetryCondition.SAME_CALL_AGAIN, read

        rt.lose_reply_until_give_up(horsies.CallName.UNREGISTER_FEED_READER)
        unreg = await rt.app.feed.unregister('lr_reader_live')
        assert isinstance(unreg, horsies.MaybeReaderRemoved), unreg
        assert unreg.reason.retry is RetryCondition.SAME_CALL_AGAIN, unreg

        started = await rt.app.start(_wf, Num(n=1))
        assert isinstance(started, horsies.Started), started

        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL)
        sig_unkeyed = await rt.app.signal(started.run, _Ping(value=1))
        assert isinstance(sig_unkeyed, horsies.MaybeSignaled), sig_unkeyed
        assert sig_unkeyed.reason.retry is RetryCondition.ONLY_AS_REPEAT, sig_unkeyed

        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL)
        sig_keyed = await rt.app.signal(started.run, _Ping(value=2), dedup_key='lr-dedup-1')
        assert isinstance(sig_keyed, horsies.MaybeSignaled), sig_keyed
        assert sig_keyed.reason.retry is RetryCondition.SAME_CALL_AGAIN, sig_keyed

        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL_OR_START)
        sos_unkeyed = await rt.app.signal_or_start(
            _wf,
            Num(n=1),
            _Ping(value=3),
            key=horsies.Once.forever('lr-sos-unkeyed'),
        )
        assert isinstance(sos_unkeyed, horsies.MaybeSignaledOrStarted), sos_unkeyed
        assert sos_unkeyed.reason.retry is RetryCondition.ONLY_AS_REPEAT, sos_unkeyed

        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL_OR_START)
        sos_keyed = await rt.app.signal_or_start(
            _wf,
            Num(n=1),
            _Ping(value=4),
            key=horsies.Once.forever('lr-sos-keyed'),
            dedup_key='lr-sos-dedup',
        )
        assert isinstance(sos_keyed, horsies.MaybeSignaledOrStarted), sos_keyed
        assert sos_keyed.reason.retry is RetryCondition.SAME_CALL_AGAIN, sos_keyed


async def _idle(rt: horsies.TestRuntime) -> None:
    ran = await rt.run_until_idle(max_items=200)
    assert isinstance(ran, horsies.Ok), ran


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_lost_keyed_rerun_names_its_run_and_the_same_call_again_answers_that_run(db_url: str) -> None:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url, give_up_after=_REPAIR_GIVE_UP)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        sent = await rt.app.send(_lr_task, Num(n=1))
        started = await rt.app.start(_wf, Num(n=1))
        assert isinstance(sent, horsies.Sent) and isinstance(started, horsies.Started), (sent, started)
        for cancelled in (
            await rt.app.cancel(sent.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='a source to rerun'),
            await rt.app.cancel(
                started.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='a source to rerun'
            ),
        ):
            assert isinstance(cancelled, horsies.Applied), cancelled
        await _idle(rt)

        for source in (sent.run, started.run):
            key = horsies.Once('lr-until-give-up', keep=timedelta(days=1))
            rt.lose_reply_until_give_up(horsies.CallName.RERUN)
            lost = await rt.app.rerun_keyed(source, reason='again', key=key)
            assert isinstance(lost, horsies.MaybeRerun), lost
            assert lost.reason.retry is RetryCondition.SAME_CALL_AGAIN, lost
            again = await rt.app.rerun_keyed(source, reason='again', key=key)
            assert isinstance(again, horsies.Rerun), again
            assert again.run.id == lost.run.id, (again, lost)
            assert again.already_rerun, again

            # The run of the task ends here, so the run limit has a place for the next rerun, and only one: the call
            # that loses its reply once finds the run that it made.
            await _idle(rt)
            rt.lose_next_reply(horsies.CallName.RERUN)
            repaired = await rt.app.rerun_keyed(
                source, reason='again', key=horsies.Once('lr-once', keep=timedelta(days=1))
            )
            assert isinstance(repaired, horsies.Rerun), repaired
            assert not repaired.already_rerun, repaired
