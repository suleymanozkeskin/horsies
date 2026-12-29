from perennial import (
    AlreadyInTargetState,
    AnyWorkflowRunRef,
    Applied,
    AsyncPerennial,
    DurableRunRef,
    Found,
    GraphRunRef,
    MaybeApplied,
    NotApplied,
    NotQuarantined,
    NotRead,
    Quarantine,
    QuarantineId,
    QuarantineNotCurrent,
    RunAlreadyEnded,
    RunEnded,
    RunForm,
    WorkflowRunId,
    WorkflowRunOpen,
    WorkflowRunPaused,
    WorkflowRunQuarantined,
    WorkflowRunQuarantinedEvent,
    WorkflowRunQuarantinedWhilePaused,
    WorkflowRunFacts,
    WorkflowRunState,
)

from .clients import TicketingClient
from .domain import (
    KnownFixRule,
    QuarantineTicket,
    TriageDecision,
    TriageOutcomeKind,
    match_known_fix,
)
from .escalation import (
    EscalationMaybeTold,
    EscalationNotice,
    EscalationNotTold,
    EscalationTold,
    QuarantineTicketOpened,
    notify_escalation_case,
)


def _notice_text(notice: EscalationNotice) -> str:
    match notice:
        case EscalationTold():
            return "told"
        case EscalationNotTold(code=code):
            return f"not told ({code})"
        case EscalationMaybeTold():
            return "not known"


def current_quarantine(status: WorkflowRunState) -> Quarantine | None:
    """The quarantine of a workflow run in a quarantined state; None when the run is not quarantined."""
    match status:
        case WorkflowRunQuarantined(quarantine=quarantine) | WorkflowRunQuarantinedWhilePaused(quarantine=quarantine):
            return quarantine
        case WorkflowRunOpen() | WorkflowRunPaused() | RunEnded():
            return None

# A lost reply of an unblock is repaired by the same call again. This bounds the tries.
SAME_CALL_TRIES = 3


async def _read_state(app: AsyncPerennial, run_id: WorkflowRunId) -> Found[WorkflowRunFacts] | NotRead:
    """The state of a run named by its id alone. The feed event does not say whether the run is a durable-function
    run or a graph run, so `app.workflow_run` finds the ref of its form first."""
    match await app.workflow_run(run_id):
        case Found(ref):
            return await app.state(ref)
        case NotRead() as failure:
            return failure


def _ref_of_form(run_id: WorkflowRunId, state: WorkflowRunFacts) -> AnyWorkflowRunRef:
    match state.form:
        case RunForm.GRAPH:
            return GraphRunRef.of_id(run_id)
        case RunForm.DURABLE_FUNCTION:
            return DurableRunRef.of_id(run_id)


async def _unblock_known_fix(
    app: AsyncPerennial,
    ref: AnyWorkflowRunRef,
    quarantine_id: QuarantineId,
    *,
    run_id_text: str,
    fix_ticket_id: str,
) -> TriageDecision:
    unblock_reason = f"known fix deployed ({fix_ticket_id})"
    for _ in range(SAME_CALL_TRIES):
        match await app.unblock(ref, quarantine=quarantine_id, reason=unblock_reason):
            case Applied() | AlreadyInTargetState():
                return TriageDecision(
                    kind=TriageOutcomeKind.UNBLOCKED,
                    run_id=run_id_text,
                    note=unblock_reason,
                )
            case NotApplied(NotQuarantined() | QuarantineNotCurrent() | RunAlreadyEnded()):
                return TriageDecision(
                    kind=TriageOutcomeKind.ALREADY_RESOLVED,
                    run_id=run_id_text,
                    note="quarantine already resolved on an earlier pass",
                )
            case NotApplied(refused):
                return TriageDecision(
                    kind=TriageOutcomeKind.DEFERRED_RETRY,
                    run_id=run_id_text,
                    note=f"unblock refused ({refused.code.value}): {refused.detail}",
                )
            case MaybeApplied():
                continue  # the command is the key of its own write: the same call again is safe
    return TriageDecision(
        kind=TriageOutcomeKind.DEFERRED_RETRY,
        run_id=run_id_text,
        note="unblock reply lost on every try",
    )


async def handle_quarantined_run(
    app: AsyncPerennial,
    tickets: TicketingClient,
    *,
    event: WorkflowRunQuarantinedEvent,
    known_fixes: tuple[KnownFixRule, ...],
    escalation_ref: AnyWorkflowRunRef | None,
) -> TriageDecision:
    run_id_text = event.run_id.to_text()
    # The event carries the quarantine id, reason and time but no detail and no workflow name, so one
    # state read gives the detail of the current quarantine and the name of the workflow.
    match await _read_state(app, event.run_id):
        case Found(state):
            pass
        case NotRead(refused):
            return TriageDecision(
                kind=TriageOutcomeKind.DEFERRED_RETRY,
                run_id=run_id_text,
                note=f"state read refused ({refused.code.value}): {refused.detail}",
            )
    quarantine = current_quarantine(state.state)
    if quarantine is None:
        return TriageDecision(
            kind=TriageOutcomeKind.ALREADY_RESOLVED,
            run_id=run_id_text,
            note="the run is not quarantined now",
        )

    matched_fix = match_known_fix(
        known_fixes,
        workflow_name=state.workflow_name,
        reason_code=event.reason.value,
        detail=quarantine.detail,
    )
    if matched_fix is not None:
        return await _unblock_known_fix(
            app,
            _ref_of_form(event.run_id, state),
            event.quarantine_id,
            run_id_text=run_id_text,
            fix_ticket_id=matched_fix.fix_ticket_id,
        )

    dedup = f"quarantine:{run_id_text}:{event.quarantine_id.to_text()}"
    ticket = QuarantineTicket(
        dedup_key=dedup,
        run_id=run_id_text,
        workflow_name=state.workflow_name,
        quarantine_id=event.quarantine_id.to_text(),
        reason_code=event.reason.value,
        detail=quarantine.detail,
        since_iso=event.since.isoformat(),
    )
    ticket_id = await tickets.open_quarantine_ticket(ticket)
    note = f"ticket={ticket_id} reason={event.reason.value}"
    if escalation_ref is not None:
        # The ticket is open either way, so the decision does not change. The note says what the escalation case knows.
        notice = await notify_escalation_case(
            app,
            escalation_ref,
            QuarantineTicketOpened(
                ticket_id=ticket_id,
                quarantined_run_id=run_id_text,
                reason_code=event.reason.value,
                detail=quarantine.detail,
            ),
            dedup_key=f"esc:{dedup}",
        )
        note = f"{note} escalation={_notice_text(notice)}"
    return TriageDecision(
        kind=TriageOutcomeKind.TICKET_OPENED,
        run_id=run_id_text,
        note=note,
    )
