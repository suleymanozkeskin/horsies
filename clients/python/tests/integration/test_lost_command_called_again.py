"""The answer of the same call again after a lost reply of a command, a schedule create, a schedule fire and a
`signal_or_start` with no dedup key. Each of these lost replies gives a Maybe outcome with `retry` `ONLY_AS_REPEAT`, and
`app.repeat` takes none of them: the same call again is the next call, and its answer shows whether the first one was
applied.

On the test runtime, `lose_reply_until_give_up` commits the first call and loses every reply until `give_up_after`
passes. So the call after it shows what the same call again answers when the first call was applied. The call on a
second target that no earlier call changed shows what the same call again answers when the first call wrote nothing:
it applies now, as a first call does."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Never, Protocol
from zoneinfo import ZoneInfo

import pytest

import horsies
from tests.flow_support import Num, ok_task, run_idle, run_state_of

_WEEK = horsies.Retention.days(7)
_QUEUE = horsies.Queue('sca_queue', priority=10)
_OTHER_QUEUE = horsies.Queue('sca_queue_other', priority=10)
_LIMIT_NAME = 'sca_limit'
_OTHER_LIMIT_NAME = 'sca_limit_other'
_LIMIT = horsies.RunLimit(_LIMIT_NAME, initial_max_open=1, when_full=horsies.WhenFull.REFUSE)
_OTHER_LIMIT = horsies.RunLimit(_OTHER_LIMIT_NAME, initial_max_open=1, when_full=horsies.WhenFull.REFUSE)
_ENDS_AT_THE_NEXT_STEP = horsies.RunningSteps.STOP_RUNNING_STEPS
# The core reads this bound only after a try failed, so a slow call that gets its answer does not meet it. A call that
# loses every reply commits at its first try, and ends when the bound passes.
_LOST_REPLY_GIVE_UP = timedelta(milliseconds=300)


@horsies.signal('sca_nudge', buffer_limit=4)
@dataclass(frozen=True)
class _Nudge(horsies.Signal[Never]):
    value: int


@horsies.durable_function(
    'sca_waiting',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=_WEEK,
    signals=(_Nudge,),
)
async def _waiting(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    """Waits for one `_Nudge`: a run that stays open until a command ends it."""
    _ = data
    got = await ctx.wait_first(_Nudge.arrival(), until=timedelta(minutes=1))
    if isinstance(got, horsies.First):
        return horsies.Ok(got.value.payload.value)
    return horsies.Ok(0)


@horsies.durable_function(
    'sca_raising',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=_WEEK,
)
async def _raising(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    """Raises at each wake-up: the engine quarantines the run, again after each unblock."""
    _ = (ctx, data)
    raise RuntimeError('the body raises at each wake-up')


@horsies.durable_function(
    'sca_moving',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=_WEEK,
)
async def _moving_1(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(data.n)


@horsies.durable_function(
    'sca_moving',
    version=2,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=_WEEK,
)
async def _moving_2(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(data.n + 1)


@horsies.task(
    'sca_queue_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=_WEEK,
    queue=_QUEUE,
    run_limit=_LIMIT,
)
async def _queue_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@horsies.task(
    'sca_other_queue_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=_WEEK,
    queue=_OTHER_QUEUE,
    run_limit=_OTHER_LIMIT,
)
async def _other_queue_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


_DEFS = horsies.Definitions(
    tasks=(ok_task, _queue_task, _other_queue_task),
    workflows=(_waiting, _raising, _moving_1, _moving_2),
)


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url, give_up_after=_LOST_REPLY_GIVE_UP)
    assert isinstance(created, horsies.Ok), created
    return created.value


class _LostReplyOutcome(Protocol):
    """A `Maybe` outcome of a lost reply: its reason is `LostReply`."""

    @property
    def reason(self) -> horsies.LostReply: ...


def _assert_lost_only_as_repeat(lost: _LostReplyOutcome) -> None:
    """The reason of `lost` is `LostReply` with `retry` `ONLY_AS_REPEAT`."""
    assert lost.reason.retry is horsies.RetryCondition.ONLY_AS_REPEAT, lost


async def _started(rt: horsies.TestRuntime, workflow: horsies.DurableFunction[Num, int, Never], n: int) -> horsies.DurableRunRef[Num, int, Never]:
    started = await rt.app.start(workflow, Num(n=n))
    assert isinstance(started, horsies.Started), started
    return started.run


async def _quarantine_of(rt: horsies.TestRuntime, run: horsies.AnyWorkflowRunRef) -> horsies.Quarantine:
    state = await run_state_of(rt, run)
    assert isinstance(state, horsies.WorkflowRunQuarantined), state
    return state.quarantine


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_cancel_called_again_after_a_lost_reply_answers_that_the_run_ended_cancelled(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost_run = await rt.app.send(ok_task, Num(n=1))
        fresh_run = await rt.app.send(ok_task, Num(n=2))
        assert isinstance(lost_run, horsies.Sent) and isinstance(fresh_run, horsies.Sent), (lost_run, fresh_run)
        rt.lose_reply_until_give_up(horsies.CallName.CANCEL_RUN)
        lost = await rt.app.cancel(lost_run.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        again = await rt.app.cancel(lost_run.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        first = await rt.app.cancel(fresh_run.run, scope=horsies.CancelScope.STOP_IF_RUNNING, reason='first cancel')

    assert isinstance(lost, horsies.MaybeApplied), lost
    _assert_lost_only_as_repeat(lost)
    # The task run had not begun: the first cancel ended it, so the same call again finds the end it wrote.
    assert isinstance(again, horsies.NotApplied) and isinstance(again.reason, horsies.RunAlreadyEnded), again
    assert again.reason.end is horsies.RunEndKind.CANCELLED, again
    assert isinstance(first, horsies.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pause_resume_and_cancel_of_a_workflow_run_called_again_after_a_lost_reply_answer_the_state_they_set(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)

        rt.lose_reply_until_give_up(horsies.CallName.PAUSE_WORKFLOW_RUN)
        lost_pause = await rt.app.pause(run, reason='lost pause')
        pause_again = await rt.app.pause(run, reason='lost pause')
        rt.lose_reply_until_give_up(horsies.CallName.RESUME_WORKFLOW_RUN)
        lost_resume = await rt.app.resume(run, reason='lost resume')
        resume_again = await rt.app.resume(run, reason='lost resume')
        rt.lose_reply_until_give_up(horsies.CallName.CANCEL_RUN)
        lost_cancel = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')
        cancel_again = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')
        _ = await run_idle(rt)
        end = await rt.app.wait(run, max_wait=timedelta(0))
        cancel_after_the_end = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')

        first_pause = await rt.app.pause(fresh, reason='first pause')
        first_resume = await rt.app.resume(fresh, reason='first resume')
        first_cancel = await rt.app.cancel(fresh, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='first cancel')

    for lost in (lost_pause, lost_resume, lost_cancel):
        assert isinstance(lost, horsies.MaybeApplied), lost
        _assert_lost_only_as_repeat(lost)
    assert isinstance(pause_again, horsies.AlreadyInTargetState), pause_again
    assert isinstance(resume_again, horsies.AlreadyInTargetState), resume_again
    # While the run is ending, the same cancel finds it in the state that the first cancel set.
    assert isinstance(cancel_again, horsies.AlreadyInTargetState), cancel_again
    assert isinstance(end, horsies.NotCompleted) and isinstance(end.reason, horsies.Cancelled), end
    assert isinstance(cancel_after_the_end, horsies.NotApplied), cancel_after_the_end
    assert isinstance(cancel_after_the_end.reason, horsies.RunAlreadyEnded), cancel_after_the_end
    assert cancel_after_the_end.reason.end is horsies.RunEndKind.CANCELLED, cancel_after_the_end
    for first in (first_pause, first_resume, first_cancel):
        assert isinstance(first, horsies.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fail_called_again_after_a_lost_reply_is_refused_while_the_run_ends_and_after_its_end(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)
        rt.lose_reply_until_give_up(horsies.CallName.FAIL_WORKFLOW_RUN)
        lost = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        again = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        _ = await run_idle(rt)
        after_the_end = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        first = await rt.app.fail(fresh, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='first fail')

    assert isinstance(lost, horsies.MaybeApplied), lost
    _assert_lost_only_as_repeat(lost)
    # A run that a fail made end is in ENDING, a state that refuses fail; after the end it has ended failed.
    assert isinstance(again, horsies.NotApplied) and isinstance(again.reason, horsies.CommandNotAllowedInState), again
    assert again.reason.state is horsies.WorkflowRunStateCode.ENDING, again
    assert isinstance(after_the_end, horsies.NotApplied), after_the_end
    assert isinstance(after_the_end.reason, horsies.RunAlreadyEnded), after_the_end
    assert after_the_end.reason.end is horsies.RunEndKind.FAILED, after_the_end
    assert isinstance(first, horsies.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_unblock_called_again_after_a_lost_reply_answers_not_quarantined_then_quarantine_not_current(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _started(rt, _raising, 1)
        fresh = await _started(rt, _raising, 2)
        _ = await run_idle(rt)
        quarantine = await _quarantine_of(rt, run)
        fresh_quarantine = await _quarantine_of(rt, fresh)
        rt.lose_reply_until_give_up(horsies.CallName.UNBLOCK_WORKFLOW_RUN)
        lost = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        again = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        _ = await run_idle(rt)
        next_quarantine = await _quarantine_of(rt, run)
        after_a_new_quarantine = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        assert isinstance(after_a_new_quarantine, horsies.NotApplied), after_a_new_quarantine
        assert isinstance(after_a_new_quarantine.reason, horsies.QuarantineNotCurrent), after_a_new_quarantine
        current = after_a_new_quarantine.reason.current
        assert current is not None, after_a_new_quarantine
        # The id that the refusal names is the current quarantine: an unblock with it applies.
        unblock_of_the_current = await rt.app.unblock(run, quarantine=current, reason='unblock of the current one')
        first = await rt.app.unblock(fresh, quarantine=fresh_quarantine.id, reason='first unblock')

    assert isinstance(lost, horsies.MaybeApplied), lost
    _assert_lost_only_as_repeat(lost)
    assert isinstance(again, horsies.NotApplied) and isinstance(again.reason, horsies.NotQuarantined), again
    assert next_quarantine.id != quarantine.id, (quarantine, next_quarantine)
    assert isinstance(unblock_of_the_current, horsies.Applied), unblock_of_the_current
    assert isinstance(first, horsies.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_end_request_and_a_version_move_called_again_after_a_lost_reply_answer_the_request_and_the_move(
    db_url: str,
) -> None:
    window = timedelta(minutes=30)
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)
        rt.lose_reply_until_give_up(horsies.CallName.REQUEST_WORKFLOW_END)
        lost_end = await rt.app.request_end(run, window=window, reason='lost end request')
        end_again = await rt.app.request_end(run, window=window, reason='lost end request')
        first_end = await rt.app.request_end(fresh, window=window, reason='first end request')

        moving = await _started(rt, _moving_1, 1)
        fresh_moving = await _started(rt, _moving_1, 2)
        rt.lose_reply_until_give_up(horsies.CallName.MOVE_WORKFLOW_TO_VERSION)
        lost_move = await rt.app.move_to_version(moving, version=2, reason='lost move')
        move_again = await rt.app.move_to_version(moving, version=2, reason='lost move')
        first_move = await rt.app.move_to_version(fresh_moving, version=2, reason='first move')

    for lost in (lost_end, lost_move):
        assert isinstance(lost, horsies.MaybeApplied), lost
        _assert_lost_only_as_repeat(lost)
    assert isinstance(end_again, horsies.EarlierEndRequestKept), end_again
    assert isinstance(first_end, horsies.EndRequestRecorded), first_end
    # The same window from two calls, one after the other: the kept window is the earlier one.
    assert end_again.window_ends_at < first_end.window_ends_at, (end_again, first_end)
    assert move_again == horsies.VersionMoveRecorded(version=2), move_again
    assert first_move == horsies.VersionMoveRecorded(version=2), first_move


@pytest.mark.integration
@pytest.mark.asyncio
async def test_queue_limit_and_drain_commands_called_again_after_a_lost_reply_answer_the_state_they_set(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.PAUSE_QUEUE)
        lost_pause = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        pause_again = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        rt.lose_reply_until_give_up(horsies.CallName.RESUME_QUEUE)
        lost_resume = await rt.app.queues.resume(_QUEUE.name, reason='lost resume')
        resume_again = await rt.app.queues.resume(_QUEUE.name, reason='lost resume')
        rt.lose_reply_until_give_up(horsies.CallName.SET_MAX_OPEN)
        lost_max = await rt.app.limits.set_max_open(_LIMIT_NAME, max_open=3, reason='lost bound')
        max_again = await rt.app.limits.set_max_open(_LIMIT_NAME, max_open=3, reason='lost bound')

        health = await rt.app.ops.health()
        assert isinstance(health, horsies.Found) and len(health.value.workers) == 1, health
        worker = health.value.workers[0].id
        rt.lose_reply_until_give_up(horsies.CallName.DRAIN_WORKER)
        lost_drain = await rt.app.ops.drain_worker(worker, reason='lost drain')
        drain_again = await rt.app.ops.drain_worker(worker, reason='lost drain')

        first_pause = await rt.app.queues.pause(_OTHER_QUEUE.name, reason='first pause')
        first_resume = await rt.app.queues.resume(_OTHER_QUEUE.name, reason='first resume')
        first_max = await rt.app.limits.set_max_open(_OTHER_LIMIT_NAME, max_open=3, reason='first bound')

    for lost in (lost_pause, lost_resume, lost_max, lost_drain):
        assert isinstance(lost, horsies.MaybeApplied), lost
        _assert_lost_only_as_repeat(lost)
    assert isinstance(pause_again, horsies.AlreadyInTargetState), pause_again
    assert isinstance(resume_again, horsies.AlreadyInTargetState), resume_again
    assert max_again == horsies.MaxOpenChanged(max_open=3, holders_above=0), max_again
    assert isinstance(drain_again, horsies.AlreadyInTargetState), drain_again
    assert isinstance(first_pause, horsies.Applied), first_pause
    assert isinstance(first_resume, horsies.Applied), first_resume
    assert first_max == horsies.MaxOpenChanged(max_open=3, holders_above=0), first_max


@pytest.mark.integration
@pytest.mark.asyncio
async def test_schedule_writes_called_again_after_a_lost_reply_answer_the_name_the_state_and_the_fired_run(
    db_url: str,
) -> None:
    pattern = horsies.SchedulePattern.hourly(minute=0)
    utc = ZoneInfo('UTC')
    fire_time = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    async with await _open(db_url) as rt:
        schedules = rt.app.schedules

        rt.lose_reply_until_give_up(horsies.CallName.CREATE_SCHEDULE)
        lost_create = await schedules.create('sca_sched', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='lost create')
        create_again = await schedules.create('sca_sched', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='lost create')
        first_create = await schedules.create('sca_fresh', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='first create')

        rt.lose_reply_until_give_up(horsies.CallName.CHANGE_SCHEDULE)
        lost_change = await schedules.change('sca_sched', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='lost change')
        change_again = await schedules.change('sca_sched', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='lost change')
        first_change = await schedules.change('sca_fresh', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='first change')

        rt.lose_reply_until_give_up(horsies.CallName.PAUSE_SCHEDULE)
        lost_pause = await schedules.pause('sca_sched', reason='lost pause')
        pause_again = await schedules.pause('sca_sched', reason='lost pause')
        first_pause = await schedules.pause('sca_fresh', reason='first pause')
        rt.lose_reply_until_give_up(horsies.CallName.RESUME_SCHEDULE)
        lost_resume = await schedules.resume('sca_sched', reason='lost resume')
        resume_again = await schedules.resume('sca_sched', reason='lost resume')
        first_resume = await schedules.resume('sca_fresh', reason='first resume')

        rt.lose_reply_until_give_up(horsies.CallName.FIRE_SCHEDULE)
        lost_fire = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')
        fire_again = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')
        first_fire = await schedules.fire('sca_fresh', fire_time=fire_time, reason='first fire')
        changed = await schedules.change('sca_sched', ok_task, Num(n=3), pattern=pattern, timezone=utc, catch_up=1, reason='new input')
        fire_after_a_change = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')

        rt.lose_reply_until_give_up(horsies.CallName.REMOVE_SCHEDULE)
        lost_remove = await schedules.remove('sca_sched', reason='lost remove')
        remove_again = await schedules.remove('sca_sched', reason='lost remove')
        first_remove = await schedules.remove('sca_fresh', reason='first remove')

    assert isinstance(lost_create, horsies.MaybeScheduleCreated), lost_create
    assert isinstance(lost_fire, horsies.MaybeFired), lost_fire
    assert isinstance(lost_change, horsies.MaybeApplied), lost_change
    assert isinstance(lost_pause, horsies.MaybeApplied), lost_pause
    assert isinstance(lost_resume, horsies.MaybeApplied), lost_resume
    assert isinstance(lost_remove, horsies.MaybeApplied), lost_remove
    for lost in (lost_create, lost_change, lost_pause, lost_resume, lost_fire, lost_remove):
        _assert_lost_only_as_repeat(lost)

    assert isinstance(create_again, horsies.ScheduleNameTaken), create_again
    assert isinstance(first_create, horsies.ScheduleCreated), first_create
    # A change writes its values again: the same change answers Applied whether or not the first one was applied.
    assert isinstance(change_again, horsies.Applied), change_again
    assert isinstance(first_change, horsies.Applied), first_change
    assert isinstance(pause_again, horsies.AlreadyInTargetState), pause_again
    assert isinstance(first_pause, horsies.Applied), first_pause
    assert isinstance(resume_again, horsies.AlreadyInTargetState), resume_again
    assert isinstance(first_resume, horsies.Applied), first_resume
    assert isinstance(fire_again, horsies.AlreadyFired) and fire_again.fire_time == fire_time, fire_again
    assert isinstance(first_fire, horsies.Fired) and first_fire.fire_time == fire_time, first_fire
    # The fire time holds the run of the first fire; after a change of the input, that run is another request's run.
    assert isinstance(changed, horsies.Applied), changed
    assert isinstance(fire_after_a_change, horsies.NotFired), fire_after_a_change
    assert isinstance(fire_after_a_change.reason, horsies.FireTimeTakenByAnotherRun), fire_after_a_change
    assert fire_after_a_change.reason.run == fire_again.run.id, (fire_after_a_change, fire_again)
    assert isinstance(remove_again, horsies.NotApplied) and isinstance(remove_again.reason, horsies.ScheduleWasRemoved), remove_again
    assert isinstance(first_remove, horsies.Applied), first_remove


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_or_start_with_no_dedup_key_called_again_after_a_lost_reply_delivers_the_signal_twice(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL_OR_START)
        lost = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=horsies.Once.forever('sca-sos'))
        again = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=horsies.Once.forever('sca-sos'))

        rt.lose_reply_until_give_up(horsies.CallName.SIGNAL_OR_START)
        lost_keyed = await rt.app.signal_or_start(
            _waiting, Num(n=2), _Nudge(value=2), key=horsies.Once.forever('sca-sos-dedup'), dedup_key='sca-dedup'
        )
        keyed_again = await rt.app.signal_or_start(
            _waiting, Num(n=2), _Nudge(value=2), key=horsies.Once.forever('sca-sos-dedup'), dedup_key='sca-dedup'
        )

        first = await rt.app.signal_or_start(_waiting, Num(n=3), _Nudge(value=3), key=horsies.Once.forever('sca-sos-fresh'))

    assert isinstance(lost, horsies.MaybeSignaledOrStarted), lost
    _assert_lost_only_as_repeat(lost)
    # The first call started the run with the signal; the same call again signals that run once more.
    assert isinstance(again, horsies.SignaledOpenRun) and again.run.id == lost.run.id, again
    assert again.sent.delivery is horsies.SignalDelivery.BUFFERED and again.sent.buffered == 2, again

    assert isinstance(lost_keyed, horsies.MaybeSignaledOrStarted), lost_keyed
    assert isinstance(lost_keyed.reason, horsies.LostReply), lost_keyed
    assert lost_keyed.reason.retry is horsies.RetryCondition.SAME_CALL_AGAIN, lost_keyed
    # With a dedup key the same call again writes nothing: the run holds the signal of the first call once.
    assert isinstance(keyed_again, horsies.SignaledOpenRun) and keyed_again.run.id == lost_keyed.run.id, keyed_again
    assert keyed_again.sent.delivery is horsies.SignalDelivery.DUPLICATE, keyed_again

    assert isinstance(first, horsies.StartedWithSignal), first
