from collections.abc import Awaitable, Callable
from datetime import timedelta

from perennial import (
    AlreadyInTargetState,
    AlreadyRerun,
    Applied,
    AsyncPerennial,
    Err,
    Found,
    KeyConflict,
    MaybeApplied,
    MaybeKeyedRerun,
    NotApplied,
    NotRead,
    NotRerun,
    Ok,
    Once,
    Quarantine,
    Rerun,
    RerunOf,
    RunEnded,
    RunningSteps,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
)
from perennial.sets import UnblockOutcome, WorkflowCommandOutcome

from .claim_graph import process_insurance_claim
from .domain import (
    AlreadyInTargetStateView,
    CommandDoneView,
    OperatorActionFailed,
    OperatorCommandResult,
    RerunResult,
    RerunSourceNotRead,
    RerunSourceNotRecorded,
    RerunSourceRecorded,
    RerunSourceView,
    RerunStartedView,
)


def workflow_state_label(status: WorkflowRunState) -> str:
    """The state of a workflow run as text, for a reply or a log line."""
    match status:
        case WorkflowRunOpen(code=code) | WorkflowRunQuarantined(code=code):
            return code.value
        case WorkflowRunPaused():
            return "PAUSED"
        case WorkflowRunQuarantinedWhilePaused():
            return "QUARANTINED_WHILE_PAUSED"
        case RunEnded(end=end):
            return f"ENDED ({end.value})"


def current_quarantine(status: WorkflowRunState) -> Quarantine | None:
    """The quarantine of a workflow run in a quarantined state; None when the run is not quarantined."""
    match status:
        case WorkflowRunQuarantined(quarantine=quarantine) | WorkflowRunQuarantinedWhilePaused(quarantine=quarantine):
            return quarantine
        case WorkflowRunOpen() | WorkflowRunPaused() | RunEnded():
            return None

# A lost reply of a keyed rerun or of a command is repaired by the same call again. This bounds the tries.
SAME_CALL_TRIES = 3
RERUN_KEY_KEEP = timedelta(days=7)


async def rerun_failed_claim(
    app: AsyncPerennial,
    source_run_id_text: str,
    *,
    reason: str,
) -> RerunResult:
    match WorkflowRunId.parse(source_run_id_text):
        case Ok(source_id):
            pass
        case Err(invalid):
            return OperatorActionFailed(code=invalid.code, detail=invalid.detail)

    source_ref = process_insurance_claim.ref(source_id)
    rerun_key = Once(f"rerun:{source_id.to_text()}", keep=RERUN_KEY_KEEP)
    for _ in range(SAME_CALL_TRIES):
        match await app.rerun_keyed(source_ref, reason=reason, key=rerun_key):
            case Rerun(run=new_ref):
                return await _rerun_started(app, new_ref.id, False)
            case AlreadyRerun(run=new_ref):
                return await _rerun_started(app, new_ref.id, True)
            case KeyConflict(run=other_run):
                # KeyConflict is a failed rerun for the operator here too.
                return OperatorActionFailed(
                    code="RERUN_KEY_CONFLICT",
                    detail=f"the key names run {other_run.id.to_text()}, made from another request",
                )
            case NotRerun(refused):
                return OperatorActionFailed(code=refused.code, detail=refused.detail)
            case MaybeKeyedRerun():
                continue  # the key makes the same call again safe
    return OperatorActionFailed(
        code="RERUN_MAYBE_DONE",
        detail="the reply of the rerun was lost on every try; call again with the same reason",
    )


async def _rerun_started(app: AsyncPerennial, new_id: WorkflowRunId, replayed: bool) -> RerunStartedView:
    return RerunStartedView(new_run_id=new_id.to_text(), source=await _recorded_source(app, new_id), replayed=replayed)


async def _recorded_source(app: AsyncPerennial, new_id: WorkflowRunId) -> RerunSourceView:
    """The source that the new run records, as the database has it."""
    match await app.state(process_insurance_claim.ref(new_id)):
        case Found(wf_state):
            match wf_state.origin:
                case RerunOf(source=recorded_source):
                    return RerunSourceRecorded(run_id=recorded_source.to_text())
                case _:
                    return RerunSourceNotRecorded()
        case NotRead(refused):
            return RerunSourceNotRead(code=refused.code.value)


async def _issue_command(
    run_id: WorkflowRunId,
    issue: Callable[[], Awaitable[WorkflowCommandOutcome | UnblockOutcome]],
) -> OperatorCommandResult:
    """Issues a command. A command is the key of its own write, so a lost reply is repaired by the same call."""
    for _ in range(SAME_CALL_TRIES):
        match await issue():
            case Applied(applied_at=at):
                return CommandDoneView(run_id=run_id.to_text(), applied_at_iso=at.isoformat())
            case AlreadyInTargetState():
                return AlreadyInTargetStateView(run_id=run_id.to_text())
            case NotApplied(refused):
                return OperatorActionFailed(code=refused.code, detail=refused.detail)
            case MaybeApplied():
                continue
    return OperatorActionFailed(
        code="COMMAND_MAYBE_APPLIED",
        detail="the reply of the command was lost on every try; read the run state",
    )


async def fail_unfixable_claim(
    app: AsyncPerennial,
    run_id_text: str,
    *,
    reason: str,
) -> OperatorCommandResult:
    match WorkflowRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(invalid):
            return OperatorActionFailed(code=invalid.code, detail=invalid.detail)

    ref = process_insurance_claim.ref(run_id)
    return await _issue_command(
        run_id,
        lambda: app.fail(ref, running_steps=RunningSteps.STOP_RUNNING_STEPS, reason=reason),
    )


async def unblock_fixed_claim(
    app: AsyncPerennial,
    run_id_text: str,
    *,
    reason: str,
) -> OperatorCommandResult:
    match WorkflowRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(invalid):
            return OperatorActionFailed(code=invalid.code, detail=invalid.detail)

    ref = process_insurance_claim.ref(run_id)
    match await app.state(ref):
        case Found(wf_state):
            quarantine = current_quarantine(wf_state.state)
            if quarantine is None:
                return OperatorActionFailed(
                    code="NOT_QUARANTINED",
                    detail=f"run is in state {workflow_state_label(wf_state.state)}",
                )
            quarantine_id = quarantine.id
        case NotRead(refused):
            return OperatorActionFailed(code=refused.code, detail=refused.detail)

    return await _issue_command(
        run_id,
        lambda: app.unblock(ref, quarantine=quarantine_id, reason=reason),
    )
