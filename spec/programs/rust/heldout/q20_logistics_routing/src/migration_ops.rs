use perennial::{
    Client, DurableFunction, DurableRunRef, EncodedError, EncodedValue, PageRequest,
    QuarantineReason, Reason, VersionMoveOutcome, WorkflowRunEvent, WorkflowRunId,
    WorkflowRunState,
};

use crate::domain::{LogisticsOpsError, QuarantineSummary, VersionMoveStatus};
use crate::workflow::RouteShipmentV2;

const PAGE_SIZE: u32 = 200;

/// A run of `logistics.route_shipment` of any version, named by its id alone: no definition check.
type AnyRouteRun = DurableRunRef<EncodedValue, EncodedValue, EncodedError>;

fn to_ops_error(reason: &impl Reason) -> LogisticsOpsError {
    LogisticsOpsError {
        code: reason.code().to_string(),
        retry_guidance: reason.retry().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

fn quarantine_reason_label(reason: QuarantineReason) -> &'static str {
    match reason {
        QuarantineReason::WorkflowCodeRaised => "WORKFLOW_CODE_RAISED",
        QuarantineReason::JournalMismatch => "JOURNAL_MISMATCH",
        QuarantineReason::StepInputChanged => "STEP_INPUT_CHANGED",
        QuarantineReason::WakeUpCrashLimitReached => "WAKE_UP_CRASH_LIMIT_REACHED",
        QuarantineReason::StepNotInDefinitions => "STEP_NOT_IN_DEFINITIONS",
        QuarantineReason::SentRunNotInDefinitions => "SENT_RUN_NOT_IN_DEFINITIONS",
        QuarantineReason::ObservedRunNotInDefinitions => "OBSERVED_RUN_NOT_IN_DEFINITIONS",
        QuarantineReason::SegmentFull => "SEGMENT_FULL",
        QuarantineReason::RecordUnreadable => "RECORD_UNREADABLE",
        QuarantineReason::GraphBuildRefused => "GRAPH_BUILD_REFUSED",
        QuarantineReason::WakeUpEndNotRecorded => "WAKE_UP_END_NOT_RECORDED",
        QuarantineReason::EndHookTargetNotInDefinitions => "END_HOOK_TARGET_NOT_IN_DEFINITIONS",
        QuarantineReason::NewSegmentVersionNotRegistered => "NEW_SEGMENT_VERSION_NOT_REGISTERED",
        QuarantineReason::DurableSuspendSwallowed => "DURABLE_SUSPEND_SWALLOWED",
        QuarantineReason::StepStartDeploymentProblem => "STEP_START_DEPLOYMENT_PROBLEM",
        QuarantineReason::DatabaseStatementRefused => "DATABASE_STATEMENT_REFUSED",
        QuarantineReason::NewSegmentDropsBufferedSignal => "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL",
        QuarantineReason::NewSegmentChangesRunLimit => "NEW_SEGMENT_CHANGES_RUN_LIMIT",
        QuarantineReason::ReturnTypeMismatch => "RETURN_TYPE_MISMATCH",
        QuarantineReason::ReturnNotATaskResult => "RETURN_NOT_A_TASK_RESULT",
        QuarantineReason::ReturnValueNotStorable => "RETURN_VALUE_NOT_STORABLE",
        QuarantineReason::ReturnTextNotJson => "RETURN_TEXT_NOT_JSON",
        QuarantineReason::ResultDoesNotReadBack => "RESULT_DOES_NOT_READ_BACK",
        QuarantineReason::ResultRefusedByValueCodec => "RESULT_REFUSED_BY_VALUE_CODEC",
    }
}

fn route_run(run_id_text: &str) -> Result<AnyRouteRun, LogisticsOpsError> {
    let run_id: WorkflowRunId = run_id_text
        .parse()
        .map_err(|invalid| to_ops_error(&invalid))?;
    Ok(DurableRunRef::of_id(run_id))
}

/// Reads a quarantined run by its id: its current quarantine id, reason and detail.
pub async fn inspect_quarantined_run(
    app: &Client,
    run_id_text: &str,
) -> Result<QuarantineSummary, LogisticsOpsError> {
    let run_ref = route_run(run_id_text)?;
    let state = app
        .state(&run_ref)
        .await
        .map_err(|reason| to_ops_error(&reason))?;

    let quarantine = match state.state {
        WorkflowRunState::Quarantined(quarantined) => Some(quarantined.quarantine),
        WorkflowRunState::QuarantinedWhilePaused(quarantined) => Some(quarantined.quarantine),
        WorkflowRunState::Open(_) | WorkflowRunState::Paused(_) | WorkflowRunState::Ended(_) => {
            None
        }
    };
    let (quarantine_id_text, reason_label, detail) = match quarantine {
        Some(quarantine) => (
            Some(quarantine.id.to_string()),
            Some(quarantine_reason_label(quarantine.reason).to_string()),
            Some(quarantine.detail),
        ),
        None => (None, None, None),
    };

    Ok(QuarantineSummary {
        run_id_text: run_id_text.to_string(),
        workflow_version: state.workflow_version,
        quarantine_id_text,
        reason_label,
        detail,
    })
}

/// Asks to move an open v1 run to v2. Perennial checks the move by replay at the next wake-up; a record that does not
/// match v2 refuses the move with a diff, and the run stays as it was.
pub async fn request_move_to_v2(
    app: &Client,
    run_id_text: &str,
    reason: &str,
) -> Result<u16, LogisticsOpsError> {
    let run_ref = route_run(run_id_text)?;
    // A command is safe to make again: a lost reply is repaired by the same move.
    let first = app
        .move_to_version(&run_ref, RouteShipmentV2::VERSION, reason)
        .await;
    let outcome = match first {
        VersionMoveOutcome::MaybeApplied(_) => {
            app.move_to_version(&run_ref, RouteShipmentV2::VERSION, reason)
                .await
        }
        other => other,
    };
    match outcome {
        VersionMoveOutcome::VersionMoveRecorded(recorded) => Ok(recorded.version),
        VersionMoveOutcome::NotApplied(reason) => Err(to_ops_error(&reason)),
        VersionMoveOutcome::MaybeApplied(maybe) => Err(to_ops_error(&maybe.reason)),
    }
}

/// Reads whether a requested version move happened, waits for the next wake-up, or was refused with a replay diff.
pub async fn check_version_move_outcome(
    app: &Client,
    run_id_text: &str,
) -> Result<VersionMoveStatus, LogisticsOpsError> {
    let run_ref = route_run(run_id_text)?;

    let state = app
        .state(&run_ref)
        .await
        .map_err(|reason| to_ops_error(&reason))?;
    if let Some(target_version) = state.pending_version_move {
        return Ok(VersionMoveStatus::PendingNextWakeUp { target_version });
    }
    if state.workflow_version == RouteShipmentV2::VERSION {
        return Ok(VersionMoveStatus::Moved {
            active_version: state.workflow_version,
        });
    }

    let mut last_refusal: Option<(u16, String)> = None;
    let mut page_request = PageRequest::first(PAGE_SIZE);
    loop {
        let history = app
            .history(&run_ref, page_request)
            .await
            .map_err(|reason| to_ops_error(&reason))?;

        for row in history.items {
            match row.event {
                WorkflowRunEvent::VersionMoveRefused {
                    version, detail, ..
                } => {
                    last_refusal = Some((version, detail));
                }
                WorkflowRunEvent::VersionMoved { version, .. } => {
                    if version == RouteShipmentV2::VERSION {
                        return Ok(VersionMoveStatus::Moved {
                            active_version: version,
                        });
                    }
                }
                WorkflowRunEvent::Started { .. }
                | WorkflowRunEvent::Ended { .. }
                | WorkflowRunEvent::SignalAccepted { .. }
                | WorkflowRunEvent::SignalConsumed { .. }
                | WorkflowRunEvent::SignalNotConsumedAtEnd { .. }
                | WorkflowRunEvent::WakeUpEnded { .. }
                | WorkflowRunEvent::StateChanged { .. }
                | WorkflowRunEvent::Quarantined { .. }
                | WorkflowRunEvent::CommandApplied { .. }
                | WorkflowRunEvent::EndRequested { .. }
                | WorkflowRunEvent::EndHookNotStarted { .. }
                | WorkflowRunEvent::ChildStepKeptRunning { .. }
                | WorkflowRunEvent::StepRecorded { .. }
                | WorkflowRunEvent::DuplicateInboxItemDropped { .. } => {}
            }
        }

        match history.next_page {
            Some(cursor) => page_request = PageRequest::after(cursor, PAGE_SIZE),
            None => break,
        }
    }

    match last_refusal {
        Some((target_version, diff_detail)) => Ok(VersionMoveStatus::RefusedByReplay {
            target_version,
            diff_detail,
        }),
        None => Ok(VersionMoveStatus::Moved {
            active_version: state.workflow_version,
        }),
    }
}
