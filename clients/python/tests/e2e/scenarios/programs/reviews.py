# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-04: fraud review, task cancels on runs that a durable function made.

Durable `review_case(CaseIn)` sends the task `notify_analyst` (it stands at the gate `notify:<case>` and, at a stop
request, records the cause and returns the stop request), on isolated seats also two tasks that ignore a stop request
(`hold_killed`: `KILL_AFTER_GRACE` with a short grace; `hold_left`: `LEAVE_TO_BODY`), then runs the step `score` (it
stands at the gate `score:<case>`) and returns. A run end hook task `archive_case` runs on the queue `ARCHIVE_QUEUE`,
which the scenario pauses, so that no worker claims the hook run.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app of that mode (locator
`tests.e2e.scenarios.programs.reviews:app_<mode>`; `blocking_app_<mode>` for the thread mode).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final, Never

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT, Mode, facts_of, mixed_worker, worker_app
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
KILL_GRACE: Final = timedelta(seconds=2)
"""The cancel grace of `hold_killed`: after it, the child process of a task that ignores its stop request is killed."""
LEFT_GRACE: Final = timedelta(seconds=1)
"""The cancel grace of `hold_left`, below `KILL_GRACE`: when the process of `hold_killed` is gone, the grace of
`hold_left` has passed, and `LEAVE_TO_BODY` says that its process is still not killed."""
ARCHIVE_QUEUE_NAME: Final = 'ctl04_archive'
ARCHIVE_QUEUE: Final = perennial.Queue(ARCHIVE_QUEUE_NAME, priority=50)
"""The queue of the hook task; the scenario pauses it, so the hook run stays waiting."""
ISOLATED_PROCESSES: Final = 8
SEATS_PER_SHARED_PROCESS: Final = 8


@dataclass(frozen=True)
class Reviewed:
    label: str


@dataclass(frozen=True)
class Archived:
    label: str


def _notify_sync(facts: ledger.AttemptFacts, attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
    ledger.record_start('notify', value.label, facts)
    closed = ledger.wait_gate_or_stop(
        f'notify:{value.label}', lambda: isinstance(attempt.stop_request(), perennial.StopRequested)
    )
    match closed:
        case ledger.GateTimedOut():
            raise RuntimeError(f'notify {value.label}: the gate {closed.gate} was never opened')
        case ledger.GateStopped():
            request = attempt.stop_request()
            match request:
                case perennial.StopRequested(cause=cause):
                    ledger.apply_effect('saw_stop', f'{value.label}:{cause.value}', facts)
                    return request
                case perennial.NoStopRequest():
                    raise RuntimeError(f'notify {value.label}: stopped with no stop request')
        case None:
            ledger.apply_effect('notify', value.label, facts)
            return perennial.Ok(Done(stage='notify', label=value.label))


async def _notify_async(
    facts: ledger.AttemptFacts, attempt: perennial.AsyncAttempt, value: Label
) -> perennial.TaskResult[Done]:
    await ledger.record_start_async('notify', value.label, facts)
    closed = await ledger.wait_gate_or_stop_async(
        f'notify:{value.label}', lambda: isinstance(attempt.stop_request(), perennial.StopRequested)
    )
    match closed:
        case ledger.GateTimedOut():
            raise RuntimeError(f'notify {value.label}: the gate {closed.gate} was never opened')
        case ledger.GateStopped():
            request = attempt.stop_request()
            match request:
                case perennial.StopRequested(cause=cause):
                    await ledger.apply_effect_async('saw_stop', f'{value.label}:{cause.value}', facts)
                    return request
                case perennial.NoStopRequest():
                    raise RuntimeError(f'notify {value.label}: stopped with no stop request')
        case None:
            await ledger.apply_effect_async('notify', value.label, facts)
            return perennial.Ok(Done(stage='notify', label=value.label))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    review_case: perennial.DurableFunction[Label, Reviewed, Never]
    score: perennial.Task[Label, Done, Any]
    notify_analyst: perennial.Task[Label, Done, Never]
    archive_case: perennial.Task[Any, Archived, Any]
    hold_killed: perennial.Task[Label, Done, Any] | None
    hold_left: perennial.Task[Label, Done, Any] | None

    @property
    def score_step(self) -> int:
        """The number of the step `score` of a run: after the sends (one send on shared seats, three on isolated)."""
        return 4 if self.mode is Mode.ISOLATED else 2


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    score: perennial.Task[Label, Done, Never] = gated_task('ctl04_score', 'score', mode)

    notify_analyst: perennial.Task[Label, Done, Never]
    archive_case: perennial.Task[perennial.RunEndHookInput[Label, Reviewed, Any], Archived, Never]
    if mode.blocking:

        @perennial.task('ctl04_notify_analyst', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def notify_analyst_sync(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            return _notify_sync(facts_of(attempt), attempt, value)

        @perennial.task('ctl04_archive_case', execution=execution, timeout=BODY_TIMEOUT, queue=ARCHIVE_QUEUE)
        def archive_case_sync(
            attempt: perennial.Attempt, value: perennial.RunEndHookInput[Label, Reviewed, Any]
        ) -> perennial.TaskResult[Archived]:
            ledger.record_start('archive', value.input.label, facts_of(attempt))
            ledger.apply_effect('archive', value.input.label, facts_of(attempt))
            return perennial.Ok(Archived(label=value.input.label))

        notify_analyst = notify_analyst_sync
        archive_case = archive_case_sync

    elif mode is Mode.ISOLATED:

        @perennial.task(
            'ctl04_notify_analyst', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT,
            on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY,
        )
        async def notify_analyst_isolated(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            return await _notify_async(facts_of(attempt), attempt, value)

        @perennial.task('ctl04_archive_case', execution=execution, timeout=BODY_TIMEOUT, queue=ARCHIVE_QUEUE)
        async def archive_case_isolated(
            attempt: perennial.AsyncAttempt, value: perennial.RunEndHookInput[Label, Reviewed, Any]
        ) -> perennial.TaskResult[Archived]:
            await ledger.record_start_async('archive', value.input.label, facts_of(attempt))
            await ledger.apply_effect_async('archive', value.input.label, facts_of(attempt))
            return perennial.Ok(Archived(label=value.input.label))

        notify_analyst = notify_analyst_isolated
        archive_case = archive_case_isolated

    else:

        @perennial.task('ctl04_notify_analyst', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT)
        async def notify_analyst_async(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            return await _notify_async(facts_of(attempt), attempt, value)

        @perennial.task('ctl04_archive_case', execution=execution, timeout=BODY_TIMEOUT, queue=ARCHIVE_QUEUE)
        async def archive_case_async(
            attempt: perennial.AsyncAttempt, value: perennial.RunEndHookInput[Label, Reviewed, Any]
        ) -> perennial.TaskResult[Archived]:
            await ledger.record_start_async('archive', value.input.label, facts_of(attempt))
            await ledger.apply_effect_async('archive', value.input.label, facts_of(attempt))
            return perennial.Ok(Archived(label=value.input.label))

        notify_analyst = notify_analyst_async
        archive_case = archive_case_async

    hold_killed: perennial.Task[Label, Done, Any] | None = None
    hold_left: perennial.Task[Label, Done, Any] | None = None
    if mode is Mode.ISOLATED:

        @perennial.task(
            'ctl04_hold_killed', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT,
            cancel_grace=KILL_GRACE, on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
        )
        def hold_killed_sync(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            """Ignores every stop request: it ends only when the gate opens, or when its process is killed."""
            ledger.record_start('hold_killed', value.label, facts_of(attempt))
            closed = ledger.wait_gate(f'hold_killed:{value.label}')
            if closed is not None:
                raise RuntimeError(f'hold_killed {value.label}: the gate {closed.gate} was never opened')
            ledger.apply_effect('hold_killed', value.label, facts_of(attempt))
            return perennial.Ok(Done(stage='hold_killed', label=value.label))

        @perennial.task(
            'ctl04_hold_left', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT,
            cancel_grace=LEFT_GRACE, on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY,
        )
        def hold_left_sync(attempt: perennial.Attempt, value: Label) -> perennial.TaskResult[Done]:
            """Ignores every stop request and is not killed: it ends when the gate opens."""
            ledger.record_start('hold_left', value.label, facts_of(attempt))
            closed = ledger.wait_gate(f'hold_left:{value.label}')
            if closed is not None:
                raise RuntimeError(f'hold_left {value.label}: the gate {closed.gate} was never opened')
            ledger.apply_effect('hold_left', value.label, facts_of(attempt))
            return perennial.Ok(Done(stage='hold_left', label=value.label))

        hold_killed = hold_killed_sync
        hold_left = hold_left_sync

    hooks = (perennial.EndHook.task(archive_case),)
    review_case: perennial.DurableFunction[Label, Reviewed, Never]
    if mode.blocking:

        @perennial.durable_function(
            'ctl04_review_case', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), end_hooks=hooks
        )
        def review_case_sync(ctx: perennial.WorkflowContext, value: Label) -> perennial.WorkflowResult[Reviewed, Any]:
            match ctx.send(notify_analyst, value):
                case perennial.Sent():
                    pass
                case perennial.NotSent() as failure:
                    return failure
            match ctx.run_step(score, value):
                case perennial.Completed():
                    return perennial.Ok(Reviewed(label=value.label))
                case perennial.NotCompleted() as failure:
                    return failure

        review_case = review_case_sync

    elif mode is Mode.ISOLATED:

        @perennial.durable_function(
            'ctl04_review_case', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), end_hooks=hooks
        )
        async def review_case_isolated(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Reviewed, Any]:
            match await ctx.send(notify_analyst, value):
                case perennial.Sent():
                    pass
                case perennial.NotSent() as failure:
                    return failure
            assert hold_killed is not None and hold_left is not None
            match await ctx.send(hold_killed, value):
                case perennial.Sent():
                    pass
                case perennial.NotSent() as failure:
                    return failure
            match await ctx.send(hold_left, value):
                case perennial.Sent():
                    pass
                case perennial.NotSent() as failure:
                    return failure
            match await ctx.run_step(score, value):
                case perennial.Completed():
                    return perennial.Ok(Reviewed(label=value.label))
                case perennial.NotCompleted() as failure:
                    return failure

        review_case = review_case_isolated

    else:

        @perennial.durable_function(
            'ctl04_review_case', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), end_hooks=hooks
        )
        async def review_case_async(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Reviewed, Any]:
            match await ctx.send(notify_analyst, value):
                case perennial.Sent():
                    pass
                case perennial.NotSent() as failure:
                    return failure
            match await ctx.run_step(score, value):
                case perennial.Completed():
                    return perennial.Ok(Reviewed(label=value.label))
                case perennial.NotCompleted() as failure:
                    return failure

        review_case = review_case_async

    extra = tuple(t for t in (hold_killed, hold_left) if t is not None)
    definitions = perennial.Definitions(tasks=(score, notify_analyst, archive_case, *extra), workflows=(review_case,))
    return Program(
        mode=mode, definitions=definitions, review_case=review_case, score=score, notify_analyst=notify_analyst,
        archive_case=archive_case, hold_killed=hold_killed, hold_left=hold_left,
    )

def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ctl04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def _blocking_app(mode: Mode) -> perennial.Perennial:
    from tests.e2e.scenarios.programs.common import blocking_worker_app

    worker = mixed_worker(f'ctl04-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)

