from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Cancelled,
    ChildStepKeptRunning,
    Completed,
    DeadlinePassed,
    EndJoinNotMet,
    Err,
    FailedOutcomeReturned,
    Found,
    NodeSkipped,
    NotCompleted,
    NotRead,
    Ok,
    Quarantine,
    RunEnded,
    StillOpen,
    SubjectNotEnded,
    BuiltInFailure,
    ValueErased,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunState,
)
from perennial.sets import RunEndReason

from .claim_graph import (
    ApprovalLedgerDownError,
    EstimateServiceDownError,
    PolicyInactiveError,
    approve_claim,
    check_policy,
    estimate_damage,
    process_insurance_claim,
)
from .domain import (
    ClaimApprovedView,
    ClaimFailedView,
    ClaimNotQuarantined,
    ClaimOutcomeView,
    ClaimPendingView,
    ClaimQuarantined,
    ClaimQuarantineNotRead,
    ClaimQuarantineView,
)


def current_quarantine(status: WorkflowRunState) -> Quarantine | None:
    """The quarantine of a workflow run in a quarantined state; None when the run is not quarantined."""
    match status:
        case WorkflowRunQuarantined(quarantine=quarantine) | WorkflowRunQuarantinedWhilePaused(quarantine=quarantine):
            return quarantine
        case WorkflowRunOpen() | WorkflowRunPaused() | RunEnded():
            return None

# A wait of length zero reads the current answer once: an ended run answers its end, an open run gives StillOpen.
READ_WAIT = timedelta(0)


def _not_completed_text(step_name: str, reason: RunEndReason) -> str | None:
    """The cause text of a node that ended with no output. None: the node is no cause of the failure."""
    match reason:
        case BuiltInFailure(code=code, detail=detail):
            return f"{step_name} system failure ({code.value}): {detail}"
        case Cancelled(code=cause):
            return f"{step_name} cancelled: {cause.value}"
        case DeadlinePassed(code=cause):
            return f"{step_name} deadline passed: {cause.value}"
        case FailedOutcomeReturned(code=code):
            return f"{step_name} returned a failed outcome ({code.value})"
        case NodeSkipped() | EndJoinNotMet() | ChildStepKeptRunning():
            return None


async def _find_claim_failure_cause(app: AsyncPerennial, run_id: WorkflowRunId) -> str:
    ref = process_insurance_claim.ref(run_id)
    not_read: list[str] = []

    match await app.step(ref, "check_policy", check_policy):
        case Found(step_state):
            match step_state.outcome:
                case PolicyInactiveError(policy_number=pol, reason=reason):
                    return f"policy {pol} inactive: {reason}"
                case NotCompleted(ended):
                    text = _not_completed_text("check_policy", ended)
                    if text is not None:
                        return text
                case Completed() | SubjectNotEnded():
                    pass
        case NotRead(refused):
            not_read.append(f"check_policy ({refused.code.value})")

    match await app.step(ref, "estimate_damage", estimate_damage):
        case Found(step_state):
            match step_state.outcome:
                case EstimateServiceDownError(detail=detail):
                    return f"estimate service down: {detail}"
                case NotCompleted(ended):
                    text = _not_completed_text("estimate_damage", ended)
                    if text is not None:
                        return text
                case Completed() | SubjectNotEnded():
                    pass
        case NotRead(refused):
            not_read.append(f"estimate_damage ({refused.code.value})")

    match await app.step(ref, "approve_claim", approve_claim):
        case Found(step_state):
            match step_state.outcome:
                case ApprovalLedgerDownError(detail=detail):
                    return f"approval ledger down: {detail}"
                case NotCompleted(ended):
                    text = _not_completed_text("approve_claim", ended)
                    if text is not None:
                        return text
                case Completed() | SubjectNotEnded():
                    pass
        case NotRead(refused):
            not_read.append(f"approve_claim ({refused.code.value})")

    if not_read:
        return f"cause not known: these steps were not read: {', '.join(not_read)}"
    return "required claim step did not complete"


async def _read_quarantine(app: AsyncPerennial, run_id: WorkflowRunId) -> ClaimQuarantineView:
    match await app.state(process_insurance_claim.ref(run_id)):
        case Found(wf_state):
            quarantine = current_quarantine(wf_state.state)
            if quarantine is None:
                return ClaimNotQuarantined()
            return ClaimQuarantined(reason=f"{quarantine.reason.value}: {quarantine.detail}")
        case NotRead(refused):
            return ClaimQuarantineNotRead(code=refused.code.value)


async def read_claim_outcome(app: AsyncPerennial, run_id_text: str) -> ClaimOutcomeView:
    match WorkflowRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(invalid):
            return ClaimFailedView(
                run_id=run_id_text,
                failed_nodes=(),
                root_cause=f"invalid run id ({invalid.code.value}): {invalid.detail}",
            )

    ref = process_insurance_claim.ref(run_id)
    match await app.wait(ref, max_wait=READ_WAIT):
        case Completed(decision):
            return ClaimApprovedView(run_id=run_id.to_text(), decision=decision)
        case NotCompleted(EndJoinNotMet(not_completed=nodes)):
            cause = await _find_claim_failure_cause(app, run_id)
            return ClaimFailedView(run_id=run_id.to_text(), failed_nodes=nodes, root_cause=cause)
        case NotCompleted(ended):
            return ClaimFailedView(
                run_id=run_id.to_text(),
                failed_nodes=(),
                root_cause=f"{ended.code.value}: {ended.detail}",
            )
        case StillOpen(state=state):
            return ClaimPendingView(
                run_id=run_id.to_text(),
                state=state.value,
                quarantine=await _read_quarantine(app, run_id),
            )
        case NotRead(ValueErased()):
            return ClaimFailedView(
                run_id=run_id.to_text(),
                failed_nodes=(),
                root_cause="claim result erased",
            )
        case NotRead(refused):
            return ClaimFailedView(
                run_id=run_id.to_text(),
                failed_nodes=(),
                root_cause=f"{refused.code.value}: {refused.detail}",
            )
