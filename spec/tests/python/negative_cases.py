# pyright: reportUnnecessaryTypeIgnoreComment=true
"""Negative tests of the v10 Python projection: each line marked NEG must fail the type check with the rule named in
its ignore comment. The file turns on `reportUnnecessaryTypeIgnoreComment`, so a marked line that passes fails the
check. Type-checked, never run. `run_negatives.py` checks each case alone and prints one line per case."""

from datetime import timedelta
from typing import assert_never

import perennial
from perennial import (
    AlreadySent,
    AsyncAttempt,
    AsyncDbConnection,
    AsyncPerennial,
    AsyncWorkflowContext,
    AttemptEnded,
    AttemptFacts,
    AttemptOpen,
    AttemptReleasedAtDrain,
    BuiltInCode,
    CallerTransactionCode,
    CallerTransactionFailed,
    ChangeOf,
    ChangeToken,
    Completed,
    CreatedByNoRun,
    EveryAttempt,
    FirstAttempt,
    DeclaredErrorCode,
    DeployCode,
    DeployError,
    DurableRunRef,
    EndHook,
    EndJoinNotMet,
    EndRequest,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    GraphRunRef,
    HeldSend,
    InvalidCall,
    InvalidCallCode,
    KeyConflict,
    KeyRunEndedInsideWindow,
    KeyRunEnding,
    KeyedRun,
    KeyedRunOpen,
    KeyedSendItem,
    LostReplyCallAgain,
    MaybeKeyedSent,
    MaybeSent,
    MaybeSignaled,
    MaybeSignaledOrStarted,
    NotCompleted,
    NotRead,
    NotSent,
    NotSignaledOrStarted,
    Ok,
    Once,
    OpenStepRun,
    PublishedValue,
    Quarantine,
    Queue,
    Reason,
    Retry,
    RunEndKind,
    RunEnded,
    RunFilter,
    RunLimitFull,
    SendHeld,
    SendItem,
    Sent,
    SentOnCommit,
    SignalReceived,
    SignalSent,
    SignaledOpenRun,
    StartItem,
    StartedWithSignal,
    StateChangeCause,
    StepEnded,
    StepFacts,
    StepHasNoRun,
    StepHasRun,
    StepKeptRunning,
    StepOpen,
    StepRun,
    StepRunNotMadeYet,
    StepSkipped,
    StillOpen,
    TaskResult,
    TaskRunEndedEvent,
    TaskRunId,
    TaskRunOpen,
    TaskRunRef,
    TaskRunState,
    TaskRunStateCode,
    TransientError,
    WorkflowResult,
    WorkflowRunEndedEvent,
    WorkflowRunFacts,
    WorkflowRunId,
    WorkflowRunQuarantinedEvent,
    ignore,
)
from perennial.sets import ChangeWaitOutcome, EndHooksReadOutcome

from fixtures import KEY, PROGRESS, QUEUE, UTC, Ack, Approval, Declined, In, MailRejected, Out, PayError, Ping, Unavailable, batch, notify, notify_with_error, order, pay

# --- Typing test N1 to N7 (the outcome shape)


async def n1a_missing_key_conflict(app: AsyncPerennial, data: In) -> None:
    match await app.send_keyed(pay, data, key=KEY):  # pyright: ignore[reportMatchNotExhaustive]  # NEG N1a: a match that leaves out KeyConflict
        case Sent() | AlreadySent():
            pass
        case NotSent() | MaybeKeyedSent():
            pass


async def n1b_missing_reason(app: AsyncPerennial, data: In) -> None:
    match await app.send(pay, data):  # pyright: ignore[reportMatchNotExhaustive]  # NEG N1b: a match over every reason that leaves RunLimitFull out
        case Sent():
            pass
        case NotSent(InvalidCall()) | NotSent(DeployError()) | NotSent(TransientError()):
            pass
        case MaybeSent():
            pass


def reply_for_send(outcome: Sent | NotSent | MaybeSent) -> int:
    match outcome:
        case Sent():
            return 202
        case NotSent():
            return 503
        case MaybeSent():
            return 202


async def n1c_answer_in_light_reply(app: AsyncPerennial, data: In) -> int:
    return reply_for_send(await app.send_keyed(pay, data, key=KEY))  # pyright: ignore[reportArgumentType]  # NEG N1c: KeyConflict has no answer in the unkeyed helper


async def n2a_one_arm_answer_and_failure(app: AsyncPerennial, data: In) -> None:
    match await app.send_keyed(pay, data, key=KEY):
        case Sent() | AlreadySent():
            pass
        case other:
            print(other.reason.retry)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]  # NEG N2a: an answer and a failure share no `reason`


async def n2b_reason_arm_takes_no_outcome(app: AsyncPerennial, data: In) -> None:
    match await app.send_keyed(pay, data, key=KEY):
        case Sent() | AlreadySent():
            pass
        case Reason():  # pyright: ignore[reportUnnecessaryComparison]  # NEG N2b: no outcome is a Reason, so a `case Reason()` arm never matches
            pass
        case KeyConflict() | NotSent() | MaybeKeyedSent():
            pass


async def n3a_dropped_send(app: AsyncPerennial, data: In) -> None:
    await app.send(pay, data)  # pyright: ignore[reportUnusedCallResult]  # NEG N3a: a dropped outcome


@perennial.durable_function("n3b", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=1)), published=(PROGRESS,))
async def n3b_dropped_step(ctx: AsyncWorkflowContext, to: str) -> WorkflowResult[str]:
    await ctx.publish(PROGRESS, 1)
    await ctx.run_step(notify, to)  # pyright: ignore[reportUnusedCallResult]  # NEG N3b: a dropped step outcome (the progress write beside it passes)
    return Ok("done")


@perennial.durable_function("n4", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=1)))
async def n4_short_form_new_error(ctx: AsyncWorkflowContext, to: str) -> WorkflowResult[str]:
    notice = await ctx.run_step(notify_with_error, to)
    if not isinstance(notice, Completed):
        return notice  # pyright: ignore[reportReturnType]  # NEG N4: the short form fails on a declared error of the step
    return Ok("done")


async def n5_request_end_on_graph_run(app: AsyncPerennial, run: GraphRunRef[In, Out]) -> None:
    ignore(await app.request_end(run, window=timedelta(hours=1), reason="stop"))  # pyright: ignore[reportArgumentType]  # NEG N5: a graph run takes no end request


async def n6a_keyed_item_in_send_batch(app: AsyncPerennial, data: In) -> None:
    ignore(await app.send_batch(pay, [KeyedSendItem(data, key=KEY)]))  # pyright: ignore[reportArgumentType]  # NEG N6a: a keyed item goes to send_batch_keyed


async def n6b_send_item_takes_no_key(app: AsyncPerennial, data: In) -> None:
    ignore(await app.send_batch(pay, [SendItem(data, key=KEY)]))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG N6b: an unkeyed item takes no key


def nothing_was_written(outcome: NotSent) -> str:
    return outcome.reason.retry


async def n7_maybe_where_not_required(app: AsyncPerennial, data: In) -> None:
    match await app.send(pay, data):
        case MaybeSent() as maybe:
            print(nothing_was_written(maybe))  # pyright: ignore[reportArgumentType]  # NEG N7: a Maybe is never a Not
        case _:
            pass


# --- v10 rules beyond the typing test


def v1_declared_error_is_an_error(x: In) -> TaskResult[Out, str]:  # pyright: ignore[reportInvalidTypeForm, reportUnknownParameterType]  # NEG V1: TaskResult takes only perennial.Error subclasses
    return Ok(Out(id=x.customer))


def v2_retry_takes_declared_errors() -> Retry:
    return Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(ValueError,))  # pyright: ignore[reportArgumentType]  # NEG V2: Retry.on takes only declared errors and built-in codes


def retry_names_a_code_that_perennial_writes() -> Retry:
    return Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(BuiltInCode.WORKER_CRASHED,))  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownArgumentType]  # NEG removed code: BuiltInCode holds only the codes that Perennial writes


def v3_ignore_takes_outcomes() -> None:
    ignore(3)  # pyright: ignore[reportArgumentType]  # NEG V3: ignore() takes an outcome or a declared error


async def v4_repeat_takes_no_unknowable_write(app: AsyncPerennial, held: MaybeKeyedSent[TaskRunRef[In, Out, PayError], perennial.OutcomeUnknowable]) -> None:
    ignore(await app.repeat(held))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG V4: only a lost reply is repeatable; the record of a held write that could tell is gone


async def v5_move_to_version_on_graph_run(app: AsyncPerennial, run: GraphRunRef[In, Out]) -> None:
    ignore(await app.move_to_version(run, version=2, reason="move"))  # pyright: ignore[reportArgumentType]  # NEG V5: a graph run takes no version move


@perennial.task("v6", execution=Execution.SHARED, timeout=timedelta(seconds=5), on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY)  # pyright: ignore[reportArgumentType]  # NEG V6: only an isolated task takes on_stop_request
async def v6_stop_request_choice_on_shared(attempt: AsyncAttempt, input: In) -> TaskResult[None]:
    return Ok(None)


async def v7_publish_gives_no_outcome(ctx: AsyncWorkflowContext) -> None:
    match await ctx.publish(PROGRESS, 1):
        case Ok():  # pyright: ignore[reportUnnecessaryComparison]  # NEG V7: a progress write gives no outcome to match
            pass
        case _:
            pass


class V8NoCode(perennial.Error):  # pyright: ignore[reportCallIssue, reportGeneralTypeIssues]  # NEG V8: a declared error names its code
    detail: str


def legacy_sent_has_no_replayed(sent: Sent) -> bool:
    return sent.replayed  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V9: the v9 field `replayed` is the outcome AlreadySent


async def step_never_answers_ok(ctx: AsyncWorkflowContext, data: In) -> None:
    match await ctx.run_step(pay, data):
        case Ok():  # pyright: ignore[reportUnnecessaryComparison]  # NEG V10: a step answers Completed, never Ok
            pass
        case _:
            pass


async def v11_caller_transaction_has_no_maybe(app: AsyncPerennial, conn: AsyncDbConnection, data: In) -> None:
    match await app.transaction(conn).now.send(pay, data):
        case SentOnCommit():
            pass
        case MaybeSent():  # pyright: ignore[reportUnnecessaryComparison]  # NEG V11: the commit of the caller decides, so a caller transaction has no Maybe
            pass
        case NotSent():
            pass


def v12_signal_ended_has_one_name() -> object:
    return perennial.SignalRefusedWorkflowRunEnded  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V12: RunAlreadyEnded is the one name for an ended run


async def v13_no_wait_app_has_no_wait(attempt: AsyncAttempt, run: TaskRunRef[In, Out, PayError]) -> None:
    ignore(await attempt.app.wait(run, max_wait=timedelta(seconds=1)))  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]  # NEG V13: a task body holds no seat to wait


async def v14_reply_signal_to_graph_run(app: AsyncPerennial, run: GraphRunRef[In, Out]) -> None:
    ignore(await app.signal(run, Approval(approved=True)))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG V14: a signal with a reply type goes only to a durable-function run


@perennial.durable_function("v15", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=1)))
async def v15_step_error_is_not_a_run_error(ctx: AsyncWorkflowContext, data: In) -> WorkflowResult[Out]:
    match await ctx.run_step(pay, data):
        case Completed(out):
            return Ok(out)
        case Declined() | Unavailable() as error:
            return Err(error)  # pyright: ignore[reportReturnType]  # NEG V15: a declared error of a step is not an error of the run; say what it means
        case NotCompleted() as failure:
            return failure


async def v16_exact_deploy_codes(app: AsyncPerennial, data: In) -> None:
    match await app.send(pay, data):
        case NotSent(DeployError(code=DeployCode.WORKER_HOST_NAME_INVALID)):  # pyright: ignore[reportUnnecessaryComparison]  # NEG V16: a send never gives a worker-start code
            pass
        case _:
            pass


async def v17_task_wait_never_end_join(app: AsyncPerennial, run: TaskRunRef[In, Out, PayError]) -> None:
    match await app.wait(run, max_wait=timedelta(seconds=1)):
        case NotCompleted(EndJoinNotMet()):  # pyright: ignore[reportUnnecessaryComparison]  # NEG V17: a task run never ends EndJoinNotMet
            pass
        case _:
            pass


async def v18_command_has_no_ok(app: AsyncPerennial, run: DurableRunRef[In, Out, PayError]) -> None:
    match await app.pause(run, reason="r"):
        case Ok():  # pyright: ignore[reportUnnecessaryComparison]  # NEG V18: a command answers Applied, never Ok
            pass
        case _:
            pass


# --- Reconcile step: run-state unions, per-verb held calls, repeat per Maybe kind


def v19_open_task_run_has_no_end_code() -> TaskRunOpen:
    return TaskRunOpen(code=TaskRunStateCode.ENDED)  # pyright: ignore[reportArgumentType]  # NEG V19: an open task run never has the code ENDED


def v20_open_task_run_has_no_end(status: TaskRunState) -> RunEndKind | None:
    match status:
        case TaskRunOpen():
            return status.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V20: the end exists only in RunEnded
        case RunEnded(end=end):
            return end


def v21_ended_state_has_no_quarantine(quarantine: Quarantine) -> RunEnded:
    return RunEnded(end=RunEndKind.FAILED, quarantine=quarantine)  # pyright: ignore[reportCallIssue]  # NEG V21: a quarantine exists only in a quarantined state


async def v22_held_send_never_answers_key_conflict(
    app: AsyncPerennial, held: SendHeld[TaskRunRef[In, Out, PayError], HeldSend[TaskRunRef[In, Out, PayError]]]
) -> None:
    match await app.held_answer(held.call):
        case KeyConflict():  # pyright: ignore[reportUnnecessaryComparison]  # NEG V22: a held unkeyed send answers with its own verb's outcomes, never KeyConflict
            pass
        case _:
            pass


async def v23_dedup_keyed_signal_has_no_unkeyed_maybe(app: AsyncPerennial, maybe: MaybeSignaled[SignalSent, LostReplyCallAgain]) -> None:
    ignore(await app.repeat(maybe))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG V23: a lost signal with a dedup key is MaybeKeyedSignaled; no call gives a MaybeSignaled with that reply


def v24_workflow_state_has_no_quarantine_field(state: WorkflowRunFacts) -> None:
    ignore(state.quarantine)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]  # NEG V24: a quarantine is read from the quarantined state, not a field of every state


def v25_open_keyed_run_has_no_end(keyed: KeyedRun[TaskRunRef[In, Out, PayError]]) -> RunEndKind | None:
    match keyed:
        case KeyedRunOpen():
            return keyed.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V25: an end read on an open keyed run; the end exists only in KeyedRunEnded
        case _:
            return keyed.end


def v26_open_step_has_no_end(step: StepFacts) -> RunEndKind | None:
    match step:
        case StepOpen():
            return step.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V26: an end read on an open step
        case StepEnded():
            return step.end
        case StepSkipped() | StepKeptRunning():
            return None


def v28_skipped_step_has_no_end(step: StepFacts) -> RunEndKind | None:
    match step:
        case StepSkipped():
            return step.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V28: an end read on a skipped step
        case StepEnded():
            return step.end
        case StepOpen() | StepKeptRunning():
            return None


def v31_step_with_no_run_has_no_run(run: StepRun) -> TaskRunId | WorkflowRunId:
    match run:
        case StepHasNoRun():
            return run.run  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V31: a run read on a step kind that has no run; the run exists only in StepHasRun
        case StepHasRun():
            return run.run_id


def v32_run_not_made_yet_has_no_run(run: OpenStepRun) -> TaskRunId | WorkflowRunId | None:
    match run:
        case StepRunNotMadeYet():
            return run.run  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V32: a run read on a step whose run is not made yet; the run exists only in StepHasRun
        case StepHasRun():
            return run.run_id
        case StepHasNoRun():
            return None


@perennial.task("v29", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def v29_task_returns_unkeyed_maybe(attempt: AsyncAttempt, input: In) -> TaskResult[Out]:
    match await attempt.app.send(pay, input):
        case Sent():
            return Ok(Out(id="sent"))
        case NotSent() as not_sent:
            return not_sent
        case MaybeSent() as maybe:
            return maybe  # pyright: ignore[reportReturnType]  # NEG V29: a task body returns no Maybe of an unkeyed call; the next attempt would send twice


@perennial.task("v30", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def v30_task_returns_keyed_maybe(attempt: AsyncAttempt, input: In) -> TaskResult[Out]:
    """Positive control of V29: the Maybe of a keyed call is safe to repeat, so a task body may return it."""
    match await attempt.app.send_keyed(pay, input, key=KEY):
        case Sent() | AlreadySent() | KeyConflict():
            return Ok(Out(id="sent"))
        case NotSent() as not_sent:
            return not_sent
        case MaybeKeyedSent() as maybe:
            return maybe


def v27_open_attempt_has_no_end(attempt: AttemptFacts) -> object:
    match attempt:
        case AttemptOpen():
            return attempt.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V27: an end read on an open attempt
        case AttemptReleasedAtDrain():
            return None
        case AttemptEnded():
            return attempt.end


def v33_released_attempt_has_no_end(attempt: AttemptFacts) -> object:
    match attempt:
        case AttemptReleasedAtDrain():
            return attempt.end  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG V33: an end read on an attempt that its worker released at a drain; the attempt is not ended
        case AttemptOpen():
            return None
        case AttemptEnded():
            return attempt.end


# --- v9 negative cases that still hold


@perennial.task("undeclared", execution=Execution.SHARED, timeout=timedelta(seconds=1))
async def undeclared_error(attempt: AsyncAttempt, input: In) -> TaskResult[Out]:
    return Err(Unavailable(provider="x"))  # pyright: ignore[reportReturnType]  # NEG P1: the body returns an error that its return type does not declare


async def wrong_values(attempt: AsyncAttempt, app: AsyncPerennial, data: In) -> None:
    await attempt.publish(PROGRESS, "fifty")  # pyright: ignore[reportArgumentType]  # NEG P2: a published value of the wrong type
    ignore(await app.send(pay, Out(id="x")))  # pyright: ignore[reportArgumentType]  # NEG P3: a send of the input of another task
    ignore(await app.start(order, "x"))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG P4: a start with the wrong input


def task_run_has_no_state_wait(task_run: TaskRunRef[In, Out, PayError]) -> None:
    ignore_member = ChangeOf.state(task_run)  # pyright: ignore[reportArgumentType]  # NEG P5: a task run has no state wait
    print(ignore_member)


async def task_run_has_no_caller_state_wait(app: AsyncPerennial, task_run: TaskRunRef[In, Out, PayError]) -> None:
    ignore(await app.wait_change(task_run, max_wait=timedelta(seconds=1)))  # pyright: ignore[reportArgumentType]  # NEG P6: a task run has no state wait


async def no_reply_signal(ctx: AsyncWorkflowContext, app: AsyncPerennial, run: DurableRunRef[In, Out, PayError]) -> None:
    match await ctx.wait(Ping.arrival(), until=timedelta(minutes=1)):
        case SignalReceived() as ping:
            await ctx.reply(ping, None)  # pyright: ignore[reportArgumentType]  # NEG P7: a reply to a signal with no reply type
        case _:
            pass
    match await app.signal(run, Ping(note="x")):
        case perennial.Signaled(sent):
            ignore(await app.wait_reply(sent, max_wait=timedelta(seconds=1)))  # pyright: ignore[reportArgumentType, reportUnknownArgumentType]  # NEG P8: a reply wait for a signal with no reply type
        case _:
            pass
    match await ctx.wait(Approval.arrival(), until=timedelta(minutes=1)):
        case SignalReceived() as approval:
            await ctx.reply(approval, "ok")  # pyright: ignore[reportArgumentType]  # NEG P9: a reply of the wrong type
        case _:
            pass


async def unkeyed_send_has_no_key_conflict(app: AsyncPerennial, data: In) -> None:
    match await app.send(pay, data):
        case KeyConflict():  # pyright: ignore[reportUnnecessaryComparison]  # NEG P10: an unkeyed send never answers KeyConflict
            pass
        case _:
            pass


def graph_end_request(g: GraphBuilder, input: In) -> GraphEnd[Out]:
    print(g.signal_wait("end", EndRequest, until=timedelta(minutes=1)))  # pyright: ignore[reportArgumentType, reportUnknownArgumentType]  # NEG P11: a graph cannot wait for the end request
    print(g.signal_wait("approve", Approval, until=timedelta(minutes=1)))  # pyright: ignore[reportArgumentType, reportUnknownArgumentType]  # NEG P12: a graph signal takes no reply
    node = g.task("n", pay, input)
    return g.end(output=node, completes_when=perennial.AllOf(node))


async def commands_need_their_arguments(app: AsyncPerennial, run: DurableRunRef[In, Out, PayError]) -> None:
    ignore(await app.request_end(run, window=timedelta(minutes=1)))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG P13: `reason` is required on every command
    ignore(await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason="r"))  # pyright: ignore[reportArgumentType]  # NEG P14: a workflow run cancel takes `running_steps`


def no_wrappers() -> None:
    print(perennial.Once("k", keep=1))  # pyright: ignore[reportArgumentType]  # NEG P15: a key window is a timedelta, never a bare number
    print(perennial.Queue("q", priority=1, cap=10))  # pyright: ignore[reportArgumentType]  # NEG P16: `cap` is a Cap, never a bare int
    print(perennial.Queue("q", priority=1, cap=None))  # pyright: ignore[reportArgumentType]  # NEG P17: no cap is Cap.UNLIMITED, never None
    print(perennial.Cluster(cluster_cap=10))  # pyright: ignore[reportArgumentType]  # NEG P18: `cluster_cap` is a Cap
    print(perennial.Cluster(cluster_cap=None))  # pyright: ignore[reportArgumentType]  # NEG P52: no cluster cap is Cap.UNLIMITED, never None
    print(perennial.RunLimit("l", initial_max_open=1, when_full="WAIT"))  # pyright: ignore[reportArgumentType]  # NEG P19: `when_full` is the closed enum WhenFull
    print(EveryAttempt(3600))  # pyright: ignore[reportArgumentType]  # NEG P20: a start bound is a timedelta or an aware datetime


def feed_events_carry_no_user_text(ended: TaskRunEndedEvent, quarantined: WorkflowRunQuarantinedEvent) -> None:
    if isinstance(ended.cause, DeclaredErrorCode):
        print(ended.cause.data)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]  # NEG P21: a declared error in an event has its code only
    print(quarantined.detail)  # pyright: ignore[reportAttributeAccessIssue, reportUnknownArgumentType, reportUnknownMemberType]  # NEG P22: a quarantined event has no detail


def batch_ref_takes_a_parsed_id() -> None:
    print(batch.ref("not an id"))  # pyright: ignore[reportArgumentType]  # NEG P23: a ref is made from a parsed id, never from text


@perennial.graph("bad_check", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(Out(id="x"),))  # pyright: ignore[reportArgumentType]  # NEG P24: check inputs of another type than the builder's input
def check_input_mismatch(g: GraphBuilder, input: In) -> GraphEnd[Out]:
    node = g.task("n", pay, input)
    return g.end(output=node, completes_when=perennial.AllOf(node))


async def bounds(ctx: AsyncWorkflowContext, app: AsyncPerennial, data: In) -> None:
    p = Ping.arrival()
    m = perennial.Named("ping", p)
    print(await ctx.wait_first(m, m, m, m, m, m, m, m, m, until=timedelta(minutes=1)))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG P25: a wait of 9 members (at most 8)
    print(ctx.new_segment(order, Out(id="x")))  # pyright: ignore[reportArgumentType]  # NEG P26: a new segment with another input
    print(ctx.new_segment(batch, data))  # pyright: ignore[reportArgumentType]  # NEG P27: a graph has no segments
    print(perennial.Schedule("s", pay, Out(id="x"), pattern=perennial.SchedulePattern.hourly(minute=0), timezone=UTC, catch_up=1))  # pyright: ignore[reportArgumentType, reportCallIssue]  # NEG P28: a schedule input of another type
    print(perennial.Schedule("s", order, data, pattern=perennial.SchedulePattern.hourly(minute=0), timezone=UTC, catch_up=1, priority=1))  # pyright: ignore[reportArgumentType]  # NEG P29: a workflow schedule takes no priority
    print(EndHook.workflow(order, start_within=timedelta(hours=1)))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG P30: a workflow end hook takes no start bound
    ignore(await app.start_batch(order, [StartItem(data, deadline=FirstAttempt(timedelta(hours=1)))]))  # pyright: ignore[reportArgumentType]  # NEG P31: the deadline of a start item is a length, not the start bound of a task
    print(StartItem(data, queue=QUEUE))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG P32: a start item has no queue
    ignore(await app.start_batch(order, [SendItem(data)]))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG P33: start_batch takes StartItem
    print(RunFilter.open_task_runs(states=frozenset({TaskRunStateCode.ENDED})))  # pyright: ignore[reportArgumentType]  # NEG P34: open_task_runs takes only the open states
    match await ctx.signal_or_start(order, data, Ping(note="x"), key=Once("k", keep=timedelta(days=1))):
        case NotSignaledOrStarted(DeployError()):  # pyright: ignore[reportUnnecessaryComparison]  # NEG P35: a recorded call never gives DeployError
            pass
        case _:
            pass


@perennial.graph("bad_signal", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, check_inputs=(In(customer="c", amount=1),), signals=(Approval,))  # pyright: ignore[reportArgumentType]  # NEG P36: graph signals declare no reply type
def reply_signal_on_graph(g: GraphBuilder, input: In) -> GraphEnd[Out]:
    node = g.task("n", pay, input)
    return g.end(output=node, completes_when=perennial.AllOf(node))


def workflow_end_cause_has_built_in_code(ended: WorkflowRunEndedEvent) -> str:
    match ended.cause:
        case None:
            return ""
        case BuiltInCode():
            return "built-in"
        case DeclaredErrorCode():
            return "declared"
        case _:
            assert_never(ended.cause)  # pyright: ignore[reportArgumentType]  # NEG P37: a workflow run end cause also holds the other causes


async def limit_key_is_a_closed_choice(app: AsyncPerennial, refused: DeployError) -> None:
    ignore(await app.limits.list_runs("l", key=perennial.FeedStart.NOW, page_size=1))  # pyright: ignore[reportArgumentType]  # NEG P38: the key is text, an int, a run id or CreatedByNoRun.NO_RUN
    ignore(await app.limits.list_runs("l", key=CreatedByNoRun, page_size=1))  # pyright: ignore[reportArgumentType]  # NEG P39: the member CreatedByNoRun.NO_RUN, never the class
    print(refused.code == InvalidCallCode.RUN_LIMIT_HAS_NO_KEY_FIELD)  # pyright: ignore[reportUnnecessaryComparison]  # NEG P40: a key refusal is an InvalidCall code, never a DeployError code


def quarantine_lift_cause_is_per_source(cause: StateChangeCause) -> bool:
    return cause == StateChangeCause.QUARANTINE_LIFTED_BY_CANCEL  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P41: the lift names its source


async def caller_transaction_fault_is_a_cause(app: AsyncPerennial, conn: AsyncDbConnection, data: In) -> None:
    match await app.transaction(conn).now.send(pay, data):
        case NotSent(CallerTransactionFailed(cause=CallerTransactionCode.TRANSACTION_ALREADY_ABORTED)):
            pass
        case NotSent(TransientError()):  # pyright: ignore[reportUnnecessaryComparison]  # NEG P42: a fault on the caller connection is a CallerTransactionFailed cause, never a TransientError of the call
            pass
        case _:
            pass


def settings_cause_is_a_deploy_code(refused: InvalidCall) -> bool:
    return refused.code == DeployCode.DATABASE_CONNECTION_SETTINGS_UNREADABLE  # pyright: ignore[reportUnnecessaryComparison]  # NEG P43: an unreadable setting is a DeployError code


def settings_cause_is_not_a_check_code() -> object:
    return perennial.CheckProblemCode.DATABASE_CONNECTION_SETTINGS_UNREADABLE  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P44: the live check has no such code


async def step_form_of_end_hooks_has_step_reasons(app: AsyncPerennial, run: DurableRunRef[In, Out, PayError]) -> None:
    run_answer: EndHooksReadOutcome = await app.end_hooks(run, step=1)  # pyright: ignore[reportAssignmentType]  # NEG P45: a step read can give a step reason
    print(run_answer)


async def token_form_of_wait_change(app: AsyncPerennial, run: DurableRunRef[In, Out, PayError], token: ChangeToken) -> None:
    plain: ChangeWaitOutcome = await app.wait_change(run, after=token, max_wait=timedelta(seconds=1))  # pyright: ignore[reportAssignmentType]  # NEG P46: a wait after a token can give TokenOfAnotherRun
    print(plain)


async def key_kept_forever_is_an_answer(app: AsyncPerennial, data: In) -> None:
    match await app.signal_or_start(order, data, Ping(note="n"), key=Once("k", keep=timedelta(days=1)), dedup_key="n"):  # pyright: ignore[reportMatchNotExhaustive]  # NEG P47: signal_or_start can give KeyRunEndedKeyKeptForever
        case SignaledOpenRun() | StartedWithSignal() | MaybeSignaledOrStarted():
            pass
        case NotSignaledOrStarted(KeyRunEnding()) | NotSignaledOrStarted(KeyRunEndedInsideWindow()):
            pass
        case NotSignaledOrStarted(RunLimitFull()) | NotSignaledOrStarted(perennial.SignalBufferFull()):
            pass
        case NotSignaledOrStarted(perennial.SignalDedupKeyConflict()) | NotSignaledOrStarted(InvalidCall()):
            pass
        case NotSignaledOrStarted(DeployError()) | NotSignaledOrStarted(TransientError()):
            pass


def key_kept_forever_has_no_window(kept: perennial.KeyRunEndedKeyKeptForever) -> object:
    return kept.window_ends_at  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P48: a key kept forever has no window end


def key_kept_forever_is_a_call_change_retry(kept: perennial.KeyRunEndedKeyKeptForever) -> bool:
    return kept.retry == perennial.RetryCondition.AFTER_TARGET_STATE_CHANGE  # pyright: ignore[reportUnnecessaryComparison]  # NEG P49: its retry is AFTER_CALL_CHANGE


def wait_still_open_is_a_state(outcome: StillOpen[TaskRunStateCode]) -> int:
    return outcome.state  # pyright: ignore[reportReturnType]  # NEG P50: StillOpen carries a state code, not a number


def read_failure_is_not_read(outcome: NotRead) -> NotSent:
    return outcome  # pyright: ignore[reportReturnType]  # NEG P51: a failed read is NotRead, never NotSent


async def signal_wait_read_on_a_durable_run(app: AsyncPerennial, run: DurableRunRef[In, Out, PayError]) -> None:
    ignore(await app.step(run, 1, Ping))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG P53: only a graph has signal wait nodes


async def signal_wait_read_gives_the_payload(app: AsyncPerennial, run: GraphRunRef[In, Out]) -> str | None:
    match await app.step(run, "ping", Ping):
        case perennial.Found(perennial.StepState(outcome=Completed(ping))):
            return ping.note
        case perennial.Found() | NotRead():
            return None


def lost_reply_has_a_text(maybe: perennial.MaybeSent[TaskRunRef[int, int, object], LostReplyCallAgain]) -> str:
    return maybe.to_text()


def unknowable_outcome_has_no_text(maybe: perennial.MaybeSent[TaskRunRef[int, int, object], perennial.OutcomeUnknowable]) -> str:
    return maybe.to_text()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P54: only a lost reply has a text


async def wait_on_steps_with_no_bound_gives_their_ends(
    ctx: AsyncWorkflowContext, blocking: perennial.WorkflowContext, first: perennial.Pending[int], second: perennial.Pending[str]
) -> tuple[tuple[int, str], tuple[int, str]]:
    return await ctx.wait_all(first, second), blocking.wait_all(first, second)


async def wait_on_another_run_needs_a_bound(ctx: AsyncWorkflowContext, run: TaskRunRef[int, int, object]) -> object:
    return await ctx.wait_all(ChangeOf.end(run))  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # NEG P55: a `ChangeOf` member needs `until`


def blocking_wait_on_another_run_needs_a_bound(ctx: perennial.WorkflowContext, run: TaskRunRef[int, int, object]) -> object:
    return ctx.wait_all(ChangeOf.end(run))  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # NEG P56: a `ChangeOf` member needs `until`


async def dedup_keyed_signal_or_start_has_no_repeat(
    app: AsyncPerennial, maybe: MaybeSignaledOrStarted[DurableRunRef[In, Out, PayError], SignalSent, LostReplyCallAgain]
) -> None:
    ignore(await app.repeat(maybe))  # pyright: ignore[reportArgumentType, reportCallIssue, reportUnknownArgumentType]  # NEG P57: a signal_or_start with a dedup key is repaired by the same call again, never by repeat



def code_schedules_and_cluster_settings_have_one_place(schedule: perennial.Schedule) -> None:
    print(perennial.Definitions(schedules=(schedule,)))  # pyright: ignore[reportArgumentType]  # NEG P58: a list of schedules has no owner; a `ScheduleSet` names one
    print(perennial.Worker("w", cluster=perennial.Cluster()))  # pyright: ignore[reportCallIssue]  # NEG P59: the settings of the database are not an option of one worker


def caller_transaction_has_no_verb(app: AsyncPerennial, conn: AsyncDbConnection) -> object:
    return app.transaction(conn).send  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P60: `tx.now` writes a send, `tx.after_commit` holds a keyed send


def keyed_start_is_never_written_now(app: AsyncPerennial, conn: AsyncDbConnection) -> object:
    return app.transaction(conn).now.start_keyed  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P61: a keyed start is held, so it is in `tx.after_commit`


def unkeyed_start_is_not_held_on_the_perennial_database(app: AsyncPerennial, conn: AsyncDbConnection) -> object:
    return app.transaction(conn).after_commit.start  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P64: an unkeyed start is written: `tx.now.start`


def unkeyed_send_is_not_held_on_the_perennial_database(app: AsyncPerennial, conn: AsyncDbConnection) -> object:
    return app.transaction(conn).after_commit.send  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P62: an unkeyed send is written: `tx.now.send`


def app_database_writes_no_call_now(app: AsyncPerennial, conn: AsyncDbConnection) -> object:
    return app.transaction(conn, database='orders').now  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P63: every call of an app database is held


async def passed_up_error_is_not_an_error_of_the_run(ctx: AsyncWorkflowContext, to: str) -> WorkflowResult[str]:
    match (await ctx.run_step(notify_with_error, to)).passed_up():
        case Completed():
            return Ok("sent")
        case failure:
            return failure  # pyright: ignore[reportReturnType]  # NEG P66: the errors of the run do not include `MailRejected`


async def passed_up_error_of_the_run(ctx: AsyncWorkflowContext, to: str) -> WorkflowResult[str, MailRejected]:
    match (await ctx.run_step(notify_with_error, to)).passed_up():
        case Completed():
            return Ok("sent")
        case failure:
            return failure


def unused_names() -> tuple[object, ...]:
    return (Ack, MailRejected, notify, Queue, PublishedValue)


async def list_of_changes_needs_until(ctx: AsyncWorkflowContext, run: DurableRunRef[In, Out, Unavailable]) -> object:
    return await ctx.wait_all_list([ChangeOf.end(run)])  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # NEG P57: a list with a `ChangeOf` member needs `until`


async def early_signal_of_a_list_needs_until(ctx: AsyncWorkflowContext, steps: list[perennial.Pending[Out]]) -> object:
    return await ctx.wait_all_list(steps, on_signal=[Ping.arrival()])  # pyright: ignore[reportCallIssue, reportUnknownVariableType]  # NEG P58: an early signal needs `until`


def graph_end_of_a_sleep(g: GraphBuilder) -> object:
    pause = g.sleep("pause", timedelta(seconds=5))
    return g.end(output=pause, completes_when=perennial.AllOf(pause))  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # NEG P59: a sleep has no value


def graph_end_of_a_join(g: GraphBuilder) -> object:
    gate = g.join("gate", perennial.AllOf(g.sleep("pause", timedelta(seconds=5))))
    return g.end(output=gate, completes_when=perennial.AllOf(gate))  # pyright: ignore[reportArgumentType, reportUnknownVariableType]  # NEG P60: a join has no value


async def send_takes_no_list_of_candidates(app: AsyncPerennial, data: In) -> object:
    return await app.send(pay, data, among=[pay])  # pyright: ignore[reportCallIssue, reportUnknownVariableType]  # NEG P67: a send names one task, so it takes no `among`


async def start_takes_no_list_of_candidates(app: AsyncPerennial, data: In) -> object:
    return await app.start(order, data, among=[order])  # pyright: ignore[reportCallIssue, reportUnknownVariableType]  # NEG P65: a start names one workflow, so it takes no `among`


async def named_waits(ctx: AsyncWorkflowContext, computed: str) -> None:
    ping, end = perennial.Named("ping", Ping.arrival()), perennial.Named("end", perennial.EndRequest.arrival())
    print(await ctx.wait_first(ping, until=timedelta(minutes=1)))  # pyright: ignore[reportCallIssue, reportUnknownArgumentType]  # NEG P68: a wait_first of one member (`wait` takes one)
    print(perennial.Named(computed, Ping.arrival()))  # pyright: ignore[reportArgumentType, reportUnknownArgumentType]  # NEG P69: the name of a member is a computed text
    match await ctx.wait_first(ping, end, until=timedelta(minutes=1)):
        case perennial.First("ping", _) | perennial.TimeReached():
            pass
        case forgotten:
            assert_never(forgotten)  # pyright: ignore[reportArgumentType]  # NEG P70: a match that forgets the member `end`


def run_of_an_attempt_is_an_id(attempt: AsyncAttempt) -> object:
    return attempt.run  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]  # NEG P71: a raw id is `run_id`; a field `run` is a run ref


async def start_with_none_as_its_deadline(app: AsyncPerennial, data: In) -> object:
    return await app.start(order, data, deadline=None)  # pyright: ignore[reportCallIssue, reportArgumentType, reportUnknownVariableType]  # NEG P72: a start takes a length, or no `deadline` for the one of the version


async def start_with_no_deadline(app: AsyncPerennial, data: In) -> object:
    return await app.start(order, data, deadline=perennial.RunDeadline.NO_DEADLINE)  # pyright: ignore[reportCallIssue, reportArgumentType, reportUnknownVariableType]  # NEG P73: only a definition says that its runs have no deadline


definition_with_none = perennial.durable_function("p74", version=1, execution=Execution.SHARED, deadline=None)  # pyright: ignore[reportArgumentType]  # NEG P74: no deadline has a name, `RunDeadline.NO_DEADLINE`

definition_with_a_bare_length = perennial.durable_function("p75", version=1, execution=Execution.SHARED, deadline=timedelta(hours=1))  # pyright: ignore[reportArgumentType]  # NEG P75: a definition names the kind of its deadline
