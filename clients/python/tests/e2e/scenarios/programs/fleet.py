# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CTL-06: a fleet supervisor, a durable function that commands other runs through recorded calls.

Durable `fleet_supervisor(Label)` starts three durable members and commands them. In order (each call is one step):
1 to 3 start the members; 4 pause the sweeper; 5 signal the listener `Wake`; 6 the inline step `checkpoint` (it stands at
the gate `checkpoint:<label>`); 7 resume the sweeper; 8 request the end of the idler (window `END_WINDOW`); 9 read the
state of the sweeper; 10 read the value that the listener published; 11 cancel the listener (STOP_RUNNING_STEPS).
- `fleet_sweeper` sleeps, then runs the step `tidy`.
- `fleet_listener` publishes `STATUS` `waiting`, waits for `Wake`, publishes `woken`, then runs the step `hold` (it
  stands at the gate `hold:<label>`; a loss of its attempt is retried).
- `fleet_idler` sleeps for far longer than the scenario.

`program(mode, ...)` builds the definitions on one seat mode (isolated or shared async); `locator_name` names the worker
app of a variant: the signal is sent by the supervisor or by the caller, the checkpoint is an inline or a queued step.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SWEEPER_SLEEP: Final = timedelta(seconds=1)
END_WINDOW: Final = timedelta(seconds=2)
IDLER_SLEEP: Final = timedelta(minutes=10)
WAKE_WINDOW: Final = timedelta(minutes=10)
"""The until bound of the wait of the listener: far above the scenario, so only a signal ends it."""
INLINE_GATED_TIMEOUT: Final = timedelta(seconds=45)
"""The timeout of the inline step: below the 60 s wake-up time limit (a configuration rule), far above its work."""
ISOLATED_PROCESSES: Final = 6
SEATS_PER_SHARED_PROCESS: Final = 8
STATUS: Final = perennial.PublishedValue('ctl06_status', str)

MEMBER_STEP_NUMBERS: Final = {'sweeper': 1, 'listener': 2, 'idler': 3}
"""The step of the supervisor that started each member."""
CHECKPOINT_STEP: Final = 6
STATE_STEP: Final = 9
PUBLISHED_STEP: Final = 10


@perennial.signal('ctl06_wake', buffer_limit=2)
@dataclass(frozen=True)
class Wake(perennial.Signal):
    note: str


@dataclass(frozen=True)
class Supervised:
    label: str
    listener_status: str
    pause_result: str
    signal_result: str
    resume_result: str
    end_request_result: str
    sweeper_state: str
    cancel_result: str


class StatusMissing(perennial.Error, code='LISTENER_STATUS_MISSING'):
    label: str


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    supervisor: perennial.DurableFunction[Label, Supervised, StatusMissing]
    sweeper: perennial.DurableFunction[Label, Done, Any]
    listener: perennial.DurableFunction[Label, Done, Any]
    idler: perennial.DurableFunction[Label, Done, Any]
    tidy: perennial.Task[Label, Done, Any]
    hold: perennial.Task[Label, Done, Any]
    checkpoint: perennial.Task[Label, Done, Any]


@functools.cache
def program(mode: Mode, *, supervisor_signals: bool, inline_checkpoint: bool) -> Program:
    """`supervisor_signals`: the supervisor signals the listener itself (as the scenario states). When it is False it
    makes no such call (the steps after it come one earlier), and the caller sends `Wake`. `inline_checkpoint`: the
    checkpoint is an inline step (as the scenario states); when it is False it is a queued step."""
    assert mode in (Mode.ISOLATED, Mode.SHARED_ASYNC), mode
    execution = mode.execution
    hold = gated_task(
        'ctl06_hold', 'hold', mode, retry=perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    )

    @perennial.task('ctl06_tidy', execution=execution, timeout=BODY_TIMEOUT)
    async def tidy(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
        await ledger.record_start_async('tidy', value.label, facts_of(attempt))
        await ledger.apply_effect_async('tidy', value.label, facts_of(attempt))
        return perennial.Ok(Done(stage='tidy', label=value.label))

    loss_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    if inline_checkpoint:

        @perennial.task(
            'ctl06_checkpoint', execution=perennial.Execution.SHARED, timeout=INLINE_GATED_TIMEOUT, retry=loss_retry
        )
        async def checkpoint(attempt: perennial.AsyncAttempt, value: Label) -> perennial.TaskResult[Done]:
            await ledger.record_start_async('checkpoint', value.label, facts_of(attempt))
            closed = await ledger.wait_gate_async(f'checkpoint:{value.label}')
            if closed is not None:
                raise RuntimeError(f'checkpoint {value.label}: the gate {closed.gate} was never opened')
            await ledger.apply_effect_async('checkpoint', value.label, facts_of(attempt))
            return perennial.Ok(Done(stage='checkpoint', label=value.label))

    else:
        checkpoint = gated_task('ctl06_checkpoint', 'checkpoint', mode, retry=loss_retry)

    @perennial.durable_function('ctl06_sweeper', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def sweeper(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
        await ctx.sleep(SWEEPER_SLEEP)
        match await ctx.run_step(tidy, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function(
        'ctl06_listener', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Wake,),
        published=(STATUS,),
    )
    async def listener(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
        await ctx.publish(STATUS, 'waiting')
        match await ctx.wait(Wake.arrival(), until=WAKE_WINDOW):
            case perennial.SignalReceived():
                pass
            case perennial.TimeReached():
                raise RuntimeError(f'{value.label}: no Wake within the bound')
        await ctx.publish(STATUS, 'woken')
        match await ctx.run_step(hold, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    @perennial.durable_function('ctl06_idler', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def idler(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Done, Any]:
        await ctx.sleep(IDLER_SLEEP)
        return perennial.Ok(Done(stage='idler', label=value.label))

    # The check scans the text of a durable body: the inline call and the queued call of the checkpoint are two
    # definitions of the supervisor, as the check of a task that one body runs inline and queued would refuse.
    if inline_checkpoint:

        @perennial.durable_function(
            'ctl06_supervisor', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            other_targets=(sweeper, listener, idler),
        )
        async def supervisor(
            ctx: perennial.AsyncWorkflowContext, value: Label
        ) -> perennial.WorkflowResult[Supervised, StatusMissing]:
            sweeping = await ctx.start(sweeper, Label(label=f'{value.label}:sweeper'))
            listening = await ctx.start(listener, Label(label=f'{value.label}:listener'))
            idling = await ctx.start(idler, Label(label=f'{value.label}:idler'))
            match sweeping:
                case perennial.Started(run=sweeper_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match listening:
                case perennial.Started(run=listener_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match idling:
                case perennial.Started(run=idler_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match await ctx.pause(sweeper_run, reason='fleet: pause the sweeper'):
                case perennial.Applied():
                    pause_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    pause_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            if supervisor_signals:
                match await ctx.signal(listener_run, Wake(note='fleet')):
                    case perennial.Signaled():
                        signal_result = 'SIGNALED'
                    case perennial.NotSignaled() as failure:
                        return failure
            else:
                signal_result = 'ABSENT'
            match await ctx.run_inline_step(checkpoint, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.resume(sweeper_run, reason='fleet: resume the sweeper'):
                case perennial.Applied():
                    resume_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    resume_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            match await ctx.request_end(idler_run, window=END_WINDOW, reason='fleet: end the idler'):
                case perennial.EndRequestRecorded():
                    end_request_result = 'END_REQUEST_RECORDED'
                case perennial.EarlierEndRequestKept():
                    end_request_result = 'EARLIER_END_REQUEST_KEPT'
                case perennial.NotApplied() as failure:
                    return failure
            match await ctx.state(sweeper_run):
                case perennial.Found() as found:
                    sweeper_state = str(found.value.state)
                case perennial.NotRead() as failure:
                    return failure
            match await ctx.published(listener_run, STATUS):
                case perennial.Published(value=status):
                    pass
                case perennial.NotPublishedYet():
                    return perennial.Err(StatusMissing(label=value.label))
                case perennial.NotRead() as failure:
                    return failure
            match await ctx.cancel(
                listener_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fleet: cancel the listener'
            ):
                case perennial.Applied():
                    cancel_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    cancel_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            return perennial.Ok(
                Supervised(
                    label=value.label, listener_status=status, pause_result=pause_result,
                    signal_result=signal_result, resume_result=resume_result,
                    end_request_result=end_request_result, sweeper_state=sweeper_state,
                    cancel_result=cancel_result,
                )
            )


    else:

        @perennial.durable_function(
            'ctl06_supervisor', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            other_targets=(sweeper, listener, idler),
        )
        async def supervisor(
            ctx: perennial.AsyncWorkflowContext, value: Label
        ) -> perennial.WorkflowResult[Supervised, StatusMissing]:
            sweeping = await ctx.start(sweeper, Label(label=f'{value.label}:sweeper'))
            listening = await ctx.start(listener, Label(label=f'{value.label}:listener'))
            idling = await ctx.start(idler, Label(label=f'{value.label}:idler'))
            match sweeping:
                case perennial.Started(run=sweeper_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match listening:
                case perennial.Started(run=listener_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match idling:
                case perennial.Started(run=idler_run):
                    pass
                case perennial.NotStarted() as failure:
                    return failure
            match await ctx.pause(sweeper_run, reason='fleet: pause the sweeper'):
                case perennial.Applied():
                    pause_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    pause_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            if supervisor_signals:
                match await ctx.signal(listener_run, Wake(note='fleet')):
                    case perennial.Signaled():
                        signal_result = 'SIGNALED'
                    case perennial.NotSignaled() as failure:
                        return failure
            else:
                signal_result = 'ABSENT'
            match await ctx.run_step(checkpoint, value):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.resume(sweeper_run, reason='fleet: resume the sweeper'):
                case perennial.Applied():
                    resume_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    resume_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            match await ctx.request_end(idler_run, window=END_WINDOW, reason='fleet: end the idler'):
                case perennial.EndRequestRecorded():
                    end_request_result = 'END_REQUEST_RECORDED'
                case perennial.EarlierEndRequestKept():
                    end_request_result = 'EARLIER_END_REQUEST_KEPT'
                case perennial.NotApplied() as failure:
                    return failure
            match await ctx.state(sweeper_run):
                case perennial.Found() as found:
                    sweeper_state = str(found.value.state)
                case perennial.NotRead() as failure:
                    return failure
            match await ctx.published(listener_run, STATUS):
                case perennial.Published(value=status):
                    pass
                case perennial.NotPublishedYet():
                    return perennial.Err(StatusMissing(label=value.label))
                case perennial.NotRead() as failure:
                    return failure
            match await ctx.cancel(
                listener_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='fleet: cancel the listener'
            ):
                case perennial.Applied():
                    cancel_result = 'APPLIED'
                case perennial.AlreadyInTargetState():
                    cancel_result = 'ALREADY_IN_TARGET_STATE'
                case perennial.NotApplied() as failure:
                    return failure
            return perennial.Ok(
                Supervised(
                    label=value.label, listener_status=status, pause_result=pause_result,
                    signal_result=signal_result, resume_result=resume_result,
                    end_request_result=end_request_result, sweeper_state=sweeper_state,
                    cancel_result=cancel_result,
                )
            )


    definitions = perennial.Definitions(
        tasks=(tidy, hold, checkpoint), workflows=(supervisor, sweeper, listener, idler)
    )
    return Program(
        mode=mode, definitions=definitions, supervisor=supervisor, sweeper=sweeper, listener=listener, idler=idler,
        tidy=tidy, hold=hold, checkpoint=checkpoint,
    )


def _app(mode: Mode, *, supervisor_signals: bool, inline_checkpoint: bool) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'ctl06-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    prog = program(mode, supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint)
    return worker_app(prog.definitions, worker)


def locator_name(mode: Mode, *, supervisor_signals: bool, inline_checkpoint: bool) -> str:
    """The attribute of this module that serves one variant of the program."""
    who = 'supervisor' if supervisor_signals else 'caller'
    kind = 'inline' if inline_checkpoint else 'queued'
    return f'app_{mode.value}__{who}__{kind}'


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        for supervisor_signals in (True, False):
            for inline_checkpoint in (True, False):
                if name == locator_name(mode, supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint):
                    return _app(mode, supervisor_signals=supervisor_signals, inline_checkpoint=inline_checkpoint)
    raise AttributeError(name)
