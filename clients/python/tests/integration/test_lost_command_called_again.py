"""The answer of the same call again after a lost reply of a command, a schedule create, a schedule fire and a
`signal_or_start`. The lost reply of a `signal_or_start` has the repair of its dedup key. Each of the other lost replies gives a Maybe outcome with `retry` `SAME_CALL_READS_THE_STATE`, and `app.repeat` takes none of them:
the same call again is the next call, and its answer says which state it found.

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

import perennial
from tests.flow_support import Num, ok_task, run_idle, run_state_of
from tests.give_up_bounds import LOST_REPLY_GIVE_UP

_WEEK = perennial.Retention.days(7)
_QUEUE = perennial.Queue('sca_queue', priority=10)
_OTHER_QUEUE = perennial.Queue('sca_queue_other', priority=10)
_LIMIT_NAME = 'sca_limit'
_OTHER_LIMIT_NAME = 'sca_limit_other'
_LIMIT = perennial.RunLimit(_LIMIT_NAME, initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
_OTHER_LIMIT = perennial.RunLimit(_OTHER_LIMIT_NAME, initial_max_open=1, when_full=perennial.WhenFull.REFUSE)
_ENDS_AT_THE_NEXT_STEP = perennial.RunningSteps.STOP_RUNNING_STEPS


@perennial.signal('sca_nudge', buffer_limit=4)
@dataclass(frozen=True)
class _Nudge(perennial.Signal[Never]):
    value: int


@perennial.durable_function(
    'sca_waiting',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=_WEEK,
    signals=(_Nudge,),
)
async def _waiting(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    """Waits for one `_Nudge`: a run that stays open until a command ends it."""
    _ = data
    got = await ctx.wait(_Nudge.arrival(), until=timedelta(minutes=1))
    if isinstance(got, perennial.SignalReceived):
        return perennial.Ok(got.payload.value)
    return perennial.Ok(0)


@perennial.durable_function(
    'sca_raising',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=_WEEK,
)
async def _raising(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    """Raises at each wake-up: the engine quarantines the run, again after each unblock."""
    _ = (ctx, data)
    raise RuntimeError('the body raises at each wake-up')


@perennial.durable_function(
    'sca_moving',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=_WEEK,
)
async def _moving_1(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(data.n)


@perennial.durable_function(
    'sca_moving',
    version=2,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=_WEEK,
)
async def _moving_2(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(data.n + 1)


@perennial.task(
    'sca_queue_task',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=_WEEK,
    queue=_QUEUE,
    run_limit=_LIMIT,
)
async def _queue_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


@perennial.task(
    'sca_other_queue_task',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=_WEEK,
    queue=_OTHER_QUEUE,
    run_limit=_OTHER_LIMIT,
)
async def _other_queue_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


_DEFS = perennial.Definitions(
    tasks=(ok_task, _queue_task, _other_queue_task),
    workflows=(_waiting, _raising, _moving_1, _moving_2),
)


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url, give_up_after=LOST_REPLY_GIVE_UP)
    assert isinstance(created, perennial.Ok), created
    return created.value


class _LostReplyOutcome(Protocol):
    """A `Maybe` outcome of a lost reply: its reason is `LostReply`."""

    @property
    def reason(self) -> perennial.LostReply: ...


def _assert_same_call_reads_the_state(lost: _LostReplyOutcome) -> None:
    """The reason of `lost` is `LostReply` with `retry` `SAME_CALL_READS_THE_STATE`."""
    assert lost.reason.retry is perennial.RetryCondition.SAME_CALL_READS_THE_STATE, lost


async def _started(rt: perennial.TestRuntime, workflow: perennial.DurableFunction[Num, int, Never], n: int) -> perennial.DurableRunRef[Num, int, Never]:
    started = await rt.app.start(workflow, Num(n=n))
    assert isinstance(started, perennial.Started), started
    return started.run


async def _quarantine_of(rt: perennial.TestRuntime, run: perennial.AnyWorkflowRunRef) -> perennial.Quarantine:
    state = await run_state_of(rt, run)
    assert isinstance(state, perennial.WorkflowRunQuarantined), state
    return state.quarantine


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_cancel_called_again_after_a_lost_reply_answers_that_the_run_ended_cancelled(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost_run = await rt.app.send(ok_task, Num(n=1))
        fresh_run = await rt.app.send(ok_task, Num(n=2))
        assert isinstance(lost_run, perennial.Sent) and isinstance(fresh_run, perennial.Sent), (lost_run, fresh_run)
        rt.lose_reply_until_give_up(perennial.CallName.CANCEL_RUN)
        lost = await rt.app.cancel(lost_run.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        again = await rt.app.cancel(lost_run.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='lost cancel')
        first = await rt.app.cancel(fresh_run.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='first cancel')

    assert isinstance(lost, perennial.MaybeApplied), lost
    _assert_same_call_reads_the_state(lost)
    # The task run had not begun: the first cancel ended it, so the same call again finds the end it wrote.
    assert isinstance(again, perennial.NotApplied) and isinstance(again.reason, perennial.RunAlreadyEnded), again
    assert again.reason.end is perennial.RunEndKind.CANCELLED, again
    assert isinstance(first, perennial.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pause_resume_and_cancel_of_a_workflow_run_called_again_after_a_lost_reply_answer_the_state_they_set(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)

        rt.lose_reply_until_give_up(perennial.CallName.PAUSE_WORKFLOW_RUN)
        lost_pause = await rt.app.pause(run, reason='lost pause')
        pause_again = await rt.app.pause(run, reason='lost pause')
        rt.lose_reply_until_give_up(perennial.CallName.RESUME_WORKFLOW_RUN)
        lost_resume = await rt.app.resume(run, reason='lost resume')
        resume_again = await rt.app.resume(run, reason='lost resume')
        rt.lose_reply_until_give_up(perennial.CallName.CANCEL_RUN)
        lost_cancel = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')
        cancel_again = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')
        _ = await run_idle(rt)
        end = await rt.app.wait(run, max_wait=timedelta(0))
        cancel_after_the_end = await rt.app.cancel(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost cancel')

        first_pause = await rt.app.pause(fresh, reason='first pause')
        first_resume = await rt.app.resume(fresh, reason='first resume')
        first_cancel = await rt.app.cancel(fresh, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='first cancel')

    for lost in (lost_pause, lost_resume, lost_cancel):
        assert isinstance(lost, perennial.MaybeApplied), lost
        _assert_same_call_reads_the_state(lost)
    assert isinstance(pause_again, perennial.AlreadyInTargetState), pause_again
    assert isinstance(resume_again, perennial.AlreadyInTargetState), resume_again
    # While the run is ending, the same cancel finds it in the state that the first cancel set.
    assert isinstance(cancel_again, perennial.AlreadyInTargetState), cancel_again
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end
    assert isinstance(cancel_after_the_end, perennial.NotApplied), cancel_after_the_end
    assert isinstance(cancel_after_the_end.reason, perennial.RunAlreadyEnded), cancel_after_the_end
    assert cancel_after_the_end.reason.end is perennial.RunEndKind.CANCELLED, cancel_after_the_end
    for first in (first_pause, first_resume, first_cancel):
        assert isinstance(first, perennial.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fail_called_again_after_a_lost_reply_is_refused_while_the_run_ends_and_after_its_end(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)
        rt.lose_reply_until_give_up(perennial.CallName.FAIL_WORKFLOW_RUN)
        lost = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        again = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        _ = await run_idle(rt)
        after_the_end = await rt.app.fail(run, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='lost fail')
        first = await rt.app.fail(fresh, running_steps=_ENDS_AT_THE_NEXT_STEP, reason='first fail')

    assert isinstance(lost, perennial.MaybeApplied), lost
    _assert_same_call_reads_the_state(lost)
    # A run that a fail made end is in ENDING, a state that refuses fail; after the end it has ended failed.
    assert isinstance(again, perennial.NotApplied) and isinstance(again.reason, perennial.CommandNotAllowedInState), again
    assert again.reason.state is perennial.WorkflowRunStateCode.ENDING, again
    assert isinstance(after_the_end, perennial.NotApplied), after_the_end
    assert isinstance(after_the_end.reason, perennial.RunAlreadyEnded), after_the_end
    assert after_the_end.reason.end is perennial.RunEndKind.FAILED, after_the_end
    assert isinstance(first, perennial.Applied), first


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
        rt.lose_reply_until_give_up(perennial.CallName.UNBLOCK_WORKFLOW_RUN)
        lost = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        again = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        _ = await run_idle(rt)
        next_quarantine = await _quarantine_of(rt, run)
        after_a_new_quarantine = await rt.app.unblock(run, quarantine=quarantine.id, reason='lost unblock')
        assert isinstance(after_a_new_quarantine, perennial.NotApplied), after_a_new_quarantine
        assert isinstance(after_a_new_quarantine.reason, perennial.QuarantineNotCurrent), after_a_new_quarantine
        current = after_a_new_quarantine.reason.current
        assert current is not None, after_a_new_quarantine
        # The id that the refusal names is the current quarantine: an unblock with it applies.
        unblock_of_the_current = await rt.app.unblock(run, quarantine=current, reason='unblock of the current one')
        first = await rt.app.unblock(fresh, quarantine=fresh_quarantine.id, reason='first unblock')

    assert isinstance(lost, perennial.MaybeApplied), lost
    _assert_same_call_reads_the_state(lost)
    assert isinstance(again, perennial.NotApplied) and isinstance(again.reason, perennial.NotQuarantined), again
    assert next_quarantine.id != quarantine.id, (quarantine, next_quarantine)
    assert isinstance(unblock_of_the_current, perennial.Applied), unblock_of_the_current
    assert isinstance(first, perennial.Applied), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_end_request_and_a_version_move_called_again_after_a_lost_reply_answer_the_request_and_the_move(
    db_url: str,
) -> None:
    window = timedelta(minutes=30)
    async with await _open(db_url) as rt:
        run = await _started(rt, _waiting, 1)
        fresh = await _started(rt, _waiting, 2)
        rt.lose_reply_until_give_up(perennial.CallName.REQUEST_WORKFLOW_END)
        lost_end = await rt.app.request_end(run, window=window, reason='lost end request')
        end_again = await rt.app.request_end(run, window=window, reason='lost end request')
        first_end = await rt.app.request_end(fresh, window=window, reason='first end request')

        moving = await _started(rt, _moving_1, 1)
        fresh_moving = await _started(rt, _moving_1, 2)
        rt.lose_reply_until_give_up(perennial.CallName.MOVE_WORKFLOW_TO_VERSION)
        lost_move = await rt.app.move_to_version(moving, version=2, reason='lost move')
        move_again = await rt.app.move_to_version(moving, version=2, reason='lost move')
        first_move = await rt.app.move_to_version(fresh_moving, version=2, reason='first move')

    for lost in (lost_end, lost_move):
        assert isinstance(lost, perennial.MaybeApplied), lost
        _assert_same_call_reads_the_state(lost)
    assert isinstance(end_again, perennial.EarlierEndRequestKept), end_again
    assert isinstance(first_end, perennial.EndRequestRecorded), first_end
    # The same window from two calls, one after the other: the kept window is the earlier one.
    assert end_again.window_ends_at < first_end.window_ends_at, (end_again, first_end)
    assert move_again == perennial.VersionMoveRecorded(version=2), move_again
    assert first_move == perennial.VersionMoveRecorded(version=2), first_move


@pytest.mark.integration
@pytest.mark.asyncio
async def test_queue_limit_and_drain_commands_called_again_after_a_lost_reply_answer_the_state_they_set(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.PAUSE_QUEUE)
        lost_pause = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        pause_again = await rt.app.queues.pause(_QUEUE.name, reason='lost pause')
        rt.lose_reply_until_give_up(perennial.CallName.RESUME_QUEUE)
        lost_resume = await rt.app.queues.resume(_QUEUE.name, reason='lost resume')
        resume_again = await rt.app.queues.resume(_QUEUE.name, reason='lost resume')
        rt.lose_reply_until_give_up(perennial.CallName.SET_MAX_OPEN)
        lost_max = await rt.app.limits.set_max_open(_LIMIT_NAME, max_open=3, reason='lost bound')
        max_again = await rt.app.limits.set_max_open(_LIMIT_NAME, max_open=3, reason='lost bound')

        health = await rt.app.ops.health()
        assert isinstance(health, perennial.Found) and len(health.value.workers) == 1, health
        worker = health.value.workers[0].id
        rt.lose_reply_until_give_up(perennial.CallName.DRAIN_WORKER)
        lost_drain = await rt.app.ops.drain_worker(worker, reason='lost drain')
        drain_again = await rt.app.ops.drain_worker(worker, reason='lost drain')

        first_pause = await rt.app.queues.pause(_OTHER_QUEUE.name, reason='first pause')
        first_resume = await rt.app.queues.resume(_OTHER_QUEUE.name, reason='first resume')
        first_max = await rt.app.limits.set_max_open(_OTHER_LIMIT_NAME, max_open=3, reason='first bound')

    for lost in (lost_pause, lost_resume, lost_max, lost_drain):
        assert isinstance(lost, perennial.MaybeApplied), lost
        _assert_same_call_reads_the_state(lost)
    assert isinstance(pause_again, perennial.AlreadyInTargetState), pause_again
    assert isinstance(resume_again, perennial.AlreadyInTargetState), resume_again
    assert max_again == perennial.MaxOpenChanged(max_open=3, holders_above=0), max_again
    assert isinstance(drain_again, perennial.AlreadyInTargetState), drain_again
    assert isinstance(first_pause, perennial.Applied), first_pause
    assert isinstance(first_resume, perennial.Applied), first_resume
    assert first_max == perennial.MaxOpenChanged(max_open=3, holders_above=0), first_max


@pytest.mark.integration
@pytest.mark.asyncio
async def test_schedule_writes_called_again_after_a_lost_reply_answer_the_name_the_state_and_the_fired_run(
    db_url: str,
) -> None:
    pattern = perennial.SchedulePattern.hourly(minute=0)
    utc = ZoneInfo('UTC')
    fire_time = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    async with await _open(db_url) as rt:
        schedules = rt.app.schedules

        rt.lose_reply_until_give_up(perennial.CallName.CREATE_SCHEDULE)
        lost_create = await schedules.create('sca_sched', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='lost create')
        create_again = await schedules.create('sca_sched', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='lost create')
        first_create = await schedules.create('sca_fresh', ok_task, Num(n=1), pattern=pattern, timezone=utc, catch_up=1, reason='first create')

        rt.lose_reply_until_give_up(perennial.CallName.CHANGE_SCHEDULE)
        lost_change = await schedules.change('sca_sched', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='lost change')
        change_again = await schedules.change('sca_sched', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='lost change')
        first_change = await schedules.change('sca_fresh', ok_task, Num(n=2), pattern=pattern, timezone=utc, catch_up=1, reason='first change')

        rt.lose_reply_until_give_up(perennial.CallName.PAUSE_SCHEDULE)
        lost_pause = await schedules.pause('sca_sched', reason='lost pause')
        pause_again = await schedules.pause('sca_sched', reason='lost pause')
        first_pause = await schedules.pause('sca_fresh', reason='first pause')
        rt.lose_reply_until_give_up(perennial.CallName.RESUME_SCHEDULE)
        lost_resume = await schedules.resume('sca_sched', reason='lost resume')
        resume_again = await schedules.resume('sca_sched', reason='lost resume')
        first_resume = await schedules.resume('sca_fresh', reason='first resume')

        rt.lose_reply_until_give_up(perennial.CallName.FIRE_SCHEDULE)
        lost_fire = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')
        fire_again = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')
        first_fire = await schedules.fire('sca_fresh', fire_time=fire_time, reason='first fire')
        changed = await schedules.change('sca_sched', ok_task, Num(n=3), pattern=pattern, timezone=utc, catch_up=1, reason='new input')
        fire_after_a_change = await schedules.fire('sca_sched', fire_time=fire_time, reason='lost fire')

        rt.lose_reply_until_give_up(perennial.CallName.REMOVE_SCHEDULE)
        lost_remove = await schedules.remove('sca_sched', reason='lost remove')
        remove_again = await schedules.remove('sca_sched', reason='lost remove')
        first_remove = await schedules.remove('sca_fresh', reason='first remove')

    assert isinstance(lost_create, perennial.MaybeScheduleCreated), lost_create
    assert isinstance(lost_fire, perennial.MaybeFired), lost_fire
    assert isinstance(lost_change, perennial.MaybeApplied), lost_change
    assert isinstance(lost_pause, perennial.MaybeApplied), lost_pause
    assert isinstance(lost_resume, perennial.MaybeApplied), lost_resume
    assert isinstance(lost_remove, perennial.MaybeApplied), lost_remove
    for lost in (lost_create, lost_change, lost_pause, lost_resume, lost_fire, lost_remove):
        _assert_same_call_reads_the_state(lost)

    assert isinstance(create_again, perennial.ScheduleAlreadyCreated), create_again
    assert create_again.name == 'sca_sched' and create_again.next_fire_at is not None, create_again
    assert isinstance(first_create, perennial.ScheduleCreated), first_create
    # A change writes its values again: the same change answers Applied whether or not the first one was applied.
    assert isinstance(change_again, perennial.Applied), change_again
    assert isinstance(first_change, perennial.Applied), first_change
    assert isinstance(pause_again, perennial.AlreadyInTargetState), pause_again
    assert isinstance(first_pause, perennial.Applied), first_pause
    assert isinstance(resume_again, perennial.AlreadyInTargetState), resume_again
    assert isinstance(first_resume, perennial.Applied), first_resume
    assert isinstance(fire_again, perennial.AlreadyFired) and fire_again.fire_time == fire_time, fire_again
    assert isinstance(first_fire, perennial.Fired) and first_fire.fire_time == fire_time, first_fire
    # The fire time holds the run of the first fire; after a change of the input, that run is another request's run.
    assert isinstance(changed, perennial.Applied), changed
    assert isinstance(fire_after_a_change, perennial.NotFired), fire_after_a_change
    assert isinstance(fire_after_a_change.reason, perennial.FireTimeTakenByAnotherRun), fire_after_a_change
    assert fire_after_a_change.reason.run_id == fire_again.run.id, (fire_after_a_change, fire_again)
    assert isinstance(remove_again, perennial.NotApplied) and isinstance(remove_again.reason, perennial.ScheduleWasRemoved), remove_again
    assert isinstance(first_remove, perennial.Applied), first_remove


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_signal_or_start_called_again_after_a_lost_reply_delivers_the_signal_once(
    db_url: str,
) -> None:
    key = perennial.Once.forever('sca-sos')
    async with await _open(db_url) as rt:
        rt.lose_reply_until_give_up(perennial.CallName.SIGNAL_OR_START)
        lost = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=key, dedup_key='sca-dedup')
        again = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=key, dedup_key='sca-dedup')
        first = await rt.app.signal_or_start(
            _waiting, Num(n=2), _Nudge(value=2), key=perennial.Once.forever('sca-sos-fresh'), dedup_key='sca-dedup-fresh'
        )

    assert isinstance(lost, perennial.MaybeSignaledOrStarted), lost
    assert isinstance(lost.reason, perennial.LostReply), lost
    assert lost.reason.retry is perennial.RetryCondition.SAME_CALL_AGAIN, lost
    # The first call started the run with the signal. The same call again writes nothing: the run holds the signal once.
    assert isinstance(again, perennial.SignaledOpenRun) and again.run.id == lost.run.id, again
    assert again.sent.delivery is perennial.SignalDelivery.DUPLICATE, again

    assert isinstance(first, perennial.StartedWithSignal), first


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_commands_on_a_task_called_again_after_a_lost_reply_answer_the_state_they_set(db_url: str) -> None:
    name = ok_task.name
    async with await _open(db_url) as rt:
        tasks = rt.app.tasks
        before = await tasks.state(name)
        rt.lose_reply_until_give_up(perennial.CallName.RUN_TASK_ALONE)
        lost_alone = await tasks.run_alone(name, reason='lost alone')
        alone_again = await tasks.run_alone(name, reason='lost alone')
        alone = await tasks.state(name)
        rt.lose_reply_until_give_up(perennial.CallName.SHARE_TASK_AGAIN)
        lost_share = await tasks.share_again(name, reason='lost share')
        share_again = await tasks.share_again(name, reason='lost share')
        after = await tasks.state(name)
        first_alone = await tasks.run_alone(name, reason='first alone')
        nobody = await tasks.state('sca_no_such_task')

    for lost in (lost_alone, lost_share):
        assert isinstance(lost, perennial.MaybeApplied), lost
        _assert_same_call_reads_the_state(lost)
    assert isinstance(alone_again, perennial.AlreadyInTargetState), alone_again
    assert isinstance(share_again, perennial.AlreadyInTargetState), share_again
    assert isinstance(first_alone, perennial.Applied), first_alone
    assert before == perennial.Found(perennial.SharesProcess()), before
    assert after == perennial.Found(perennial.SharesProcess()), after
    assert isinstance(alone, perennial.Found) and isinstance(alone.value, perennial.RunsAlone), alone
    assert alone.value.cause == perennial.SetByOperator(reason='lost alone'), alone
    assert alone.value.runs_without_crash == 0, alone
    assert isinstance(nobody, perennial.NotRead), nobody
