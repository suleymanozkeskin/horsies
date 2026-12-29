from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Definitions,
    DeployCode,
    DeployError,
    EncodedError,
    EndJoinNotMet,
    Err,
    Found,
    InvalidConfig,
    NotCompleted,
    NotRead,
    Ok,
    Quarantine,
    RunEnded,
    StillOpen,
    ValueErased,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunFacts,
    WorkflowRunState,
)

from .domain import (
    DiagnosisResult,
    InspectionRefusal,
    QuarantineSummary,
    ReadableValue,
    StoredValueView,
    TicketRunDiagnosis,
    UnreadableValue,
)
from .step_inspector import EncodedWorkflowRef, error_data_text, inspect_failed_steps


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

OUTCOME_WAIT = timedelta(milliseconds=100)


def create_id_only_app(database_url: str) -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(Definitions(), database=Database(url=database_url))


async def resolve_workflow_run(
    app: AsyncPerennial, run_id: WorkflowRunId
) -> Ok[tuple[EncodedWorkflowRef, WorkflowRunFacts]] | Err[InspectionRefusal]:
    """The typed ref and the state of the workflow run that `run_id` names, whatever its form."""
    match await app.workflow_run(run_id):
        case Found(ref):
            pass
        case NotRead(reason):
            return Err(InspectionRefusal(run_id=run_id.to_text(), code=reason.code.value, detail=reason.detail))
    match await app.state(ref):
        case Found(state):
            return Ok((ref, state))
        case NotRead(reason):
            return Err(InspectionRefusal(run_id=run_id.to_text(), code=reason.code.value, detail=reason.detail))


async def _read_input_view(app: AsyncPerennial, ref: EncodedWorkflowRef) -> StoredValueView:
    match await app.input(ref):
        case Found(encoded):
            return ReadableValue(text=encoded.text, size_bytes=encoded.size_bytes)
        case NotRead(ValueErased()):
            return UnreadableValue(reason="not readable: value erased")
        case NotRead(DeployError() as err):
            if err.code in (DeployCode.RUN_VALUE_UNREADABLE, DeployCode.VALUE_CODEC_REFUSED):
                return UnreadableValue(reason=f"not readable: {err.code.value}")
            return UnreadableValue(reason=f"deploy error: {err.code.value}")
        case NotRead(reason):
            return UnreadableValue(reason=f"refused: {reason.code.value}")


async def _summarize_outcome(app: AsyncPerennial, ref: EncodedWorkflowRef) -> str:
    match await app.wait(ref, max_wait=OUTCOME_WAIT):
        case Completed(encoded):
            return f"COMPLETED ({encoded.size_bytes} bytes): {encoded.text}"
        case EncodedError(code=code, data=data):
            return f"FAILED ({code}): {error_data_text(data)}"
        case NotCompleted(EndJoinNotMet(not_completed=nodes, total=total)):
            return f"END_JOIN_NOT_MET ({total} missing): {', '.join(nodes)}"
        case NotCompleted(reason):
            return f"{reason.code.value}: {reason.detail}"
        case StillOpen(state=state):
            return f"NOT_ENDED ({state.value})"
        case NotRead(ValueErased()):
            return "NOT_READABLE (value erased)"
        case NotRead(DeployError() as err):
            if err.code in (
                DeployCode.RUN_VALUE_UNREADABLE,
                DeployCode.RUN_ERROR_CODE_UNKNOWN,
                DeployCode.VALUE_CODEC_REFUSED,
            ):
                return f"NOT_READABLE ({err.code.value}): {err.detail}"
            return f"DEPLOY_ERROR ({err.code.value}): {err.detail}"
        case NotRead(reason):
            return f"REFUSED ({reason.code.value}): {reason.detail}"


def _summarize_quarantine(state: WorkflowRunFacts) -> QuarantineSummary | None:
    quarantine = current_quarantine(state.state)
    if quarantine is None:
        return None
    return QuarantineSummary(
        quarantine_id=quarantine.id.to_text(),
        reason=quarantine.reason.value,
        what_to_fix=quarantine.detail,
        since_iso=quarantine.since.isoformat(),
    )


async def diagnose_ticket_run(app: AsyncPerennial, raw_run_id: str) -> DiagnosisResult:
    match WorkflowRunId.parse(raw_run_id):
        case Ok(wf_id):
            pass
        case Err(error):
            return InspectionRefusal(run_id=raw_run_id, code=error.code.value, detail=error.detail)

    match await resolve_workflow_run(app, wf_id):
        case Ok((wf_ref, wf_state)):
            pass
        case Err(refusal):
            return refusal

    return TicketRunDiagnosis(
        run_id=wf_id.to_text(),
        workflow_name=wf_state.workflow_name,
        workflow_version=wf_state.workflow_version,
        state=workflow_state_label(wf_state.state),
        outcome_summary=await _summarize_outcome(app, wf_ref),
        input_view=await _read_input_view(app, wf_ref),
        quarantine=_summarize_quarantine(wf_state),
        failed_steps=await inspect_failed_steps(app, wf_ref),
    )
