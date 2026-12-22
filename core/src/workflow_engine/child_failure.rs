//! The end that a parent records for its child step when the child run ended
//! failed, cancelled or expired: the state of the step, and the failure that is
//! its outcome. Both engines (a graph child node and a durable child call) record
//! it the same way.

use uuid::Uuid;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{RunEndKind, WorkflowRunState};
use crate::db::{Transaction, WorkDeadline};
use crate::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_step_error_envelope, is_step_error_envelope,
};
use crate::workflow_engine::hooks::end_cause::{
    read_run_ending_event_in, run_end_cause, ResolvedEndCause,
};
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;

/// The error code and the stored error envelope that the parent's step
/// records for its ended child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChildRunFailure {
    pub(crate) code: String,
    pub(crate) envelope: Vec<u8>,
}

/// The facts of the child's row that the parent read in its transaction.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EndedChild<'row> {
    pub(crate) run: WorkflowRunLocation,
    /// The child's state code.
    pub(crate) state: i16,
    /// The child's `result_or_error`.
    pub(crate) stored: Option<&'row [u8]>,
}

/// Whether a child run in the state `child_state` ended with its parent: it ended
/// cancelled, and the parent, in the state `parent_state`, is in its ending. The
/// step of such a child is cancelled, as the open task steps of that ending are.
/// Every other child that ended with no output fails its step. Pure.
pub(crate) const fn child_ended_with_its_parent(child_state: i16, parent_state: i16) -> bool {
    child_state == WorkflowRunState::Cancelled.to_db_code()
        && parent_state == WorkflowRunState::Ending.to_db_code()
}

/// The failure of the ended child `child`, from its stored error, or else
/// from the cause of its ending event. Reads only.
///
/// - A stored error (only a failed child stores one: CHECK
///   `horsies_workflow_runs_outcome_by_state`) is the failure as stored.
/// - A cancelled or expired child, and a child failed by a fail command,
///   take the cause of their ending event as the code.
///
/// Errors: [`BrokerError`] for a statement that failed;
/// [`BrokerError::HistoryReadContract`] naming the child for a state that is
/// no failed end (8, 9, 10), a stored error that is no error envelope or does
/// not decode, a child whose leaves the parent's transaction cannot find
/// (the parent read its row there), and a child failed by its own end with no
/// stored error (its end stores its error: CHECK
/// `horsies_workflow_runs_outcome_by_state` and `horsies_end_workflow_run`).
pub(crate) async fn child_run_failure_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    child: EndedChild<'_>,
    deadline: WorkDeadline,
) -> Result<ChildRunFailure, BrokerError> {
    let child_id = child.run.workflow_run_id;
    let end = failed_end_of(child_id, child.state)?;
    if let Some(stored) = child.stored {
        return stored_failure(child_id, stored);
    }
    let Some(leaves) = workflow_run_leaves_in(tx, log, child.run, deadline).await? else {
        return Err(child_contract(
            child_id,
            "its leaves are gone while the parent's transaction read its row",
        ));
    };
    let event = read_run_ending_event_in(tx, log, &leaves.events, child.run, deadline).await?;
    let (code, message) = match run_end_cause(child_id, end, event)? {
        ResolvedEndCause::Cancel(cause) => (cause.as_str().to_owned(), None),
        ResolvedEndCause::Deadline(cause) => (cause.as_str().to_owned(), None),
        ResolvedEndCause::FailedByCommand { issuer, reason } => {
            (issuer.failure_cause().as_str().to_owned(), Some(reason))
        }
        ResolvedEndCause::StoredError => {
            return Err(child_contract(
                child_id,
                "it failed by its own end and stores no error",
            ))
        }
        // `run_end_cause` answers no cause only for a completed end.
        ResolvedEndCause::NoCause => {
            return Err(child_contract(
                child_id,
                "its failed end resolves to no cause",
            ))
        }
    };
    let envelope = encode_step_error_envelope(&code, message.as_deref(), None);
    Ok(ChildRunFailure { code, envelope })
}

/// The end kind of a child in `state`, which must be a failed end. Pure.
fn failed_end_of(child_id: Uuid, state: i16) -> Result<RunEndKind, BrokerError> {
    match WorkflowRunState::from_db_code(state) {
        Some(WorkflowRunState::Failed) => Ok(RunEndKind::Failed),
        Some(WorkflowRunState::Cancelled) => Ok(RunEndKind::Cancelled),
        Some(WorkflowRunState::Expired) => Ok(RunEndKind::DeadlinePassed),
        Some(
            WorkflowRunState::Completed
            | WorkflowRunState::Active
            | WorkflowRunState::Paused
            | WorkflowRunState::Quarantined
            | WorkflowRunState::Ending
            | WorkflowRunState::QuarantinedWhileEnding
            | WorkflowRunState::QuarantinedWhilePaused,
        )
        | None => Err(child_contract(
            child_id,
            &format!("its state {state} is no failed end"),
        )),
    }
}

/// The failure that the child stores in `stored`. Pure.
fn stored_failure(child_id: Uuid, stored: &[u8]) -> Result<ChildRunFailure, BrokerError> {
    if !is_step_error_envelope(stored) {
        return Err(child_contract(
            child_id,
            "its stored error is no error envelope",
        ));
    }
    let decoded = decode_step_error_envelope(stored).map_err(|cause| {
        child_contract(
            child_id,
            &format!("its stored error envelope does not decode: {cause}"),
        )
    })?;
    Ok(ChildRunFailure {
        code: decoded.code,
        envelope: stored.to_vec(),
    })
}

/// The contract error of the child `child_id`: `what` says what breaks it.
/// Pure.
fn child_contract(child_id: Uuid, what: &str) -> BrokerError {
    BrokerError::HistoryReadContract(format!(
        "the ended child workflow run {child_id} has no failure to record: {what}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn child() -> Uuid {
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001)
    }

    #[test]
    fn a_child_state_that_is_no_failed_end_is_a_contract_error_never_a_made_up_code() {
        for state in [1, 2, 3, 4, 5, 6, 7, 11, 0, -1] {
            assert!(
                matches!(
                    failed_end_of(child(), state),
                    Err(BrokerError::HistoryReadContract(_))
                ),
                "state {state}"
            );
        }
        assert_eq!(failed_end_of(child(), 8).ok(), Some(RunEndKind::Failed));
        assert_eq!(failed_end_of(child(), 9).ok(), Some(RunEndKind::Cancelled));
        assert_eq!(
            failed_end_of(child(), 10).ok(),
            Some(RunEndKind::DeadlinePassed)
        );
    }

    #[test]
    fn only_a_cancelled_child_of_an_ending_parent_ended_with_it() {
        let (failed, cancelled, expired) = (8, 9, 10);
        let (active, paused, ending) = (1, 2, 4);
        assert!(child_ended_with_its_parent(cancelled, ending));
        for (child, parent) in [
            (cancelled, active),
            (cancelled, paused),
            (failed, ending),
            (expired, ending),
        ] {
            assert!(
                !child_ended_with_its_parent(child, parent),
                "child {child}, parent {parent}"
            );
        }
    }

    #[test]
    fn a_stored_error_envelope_is_the_failure_as_stored() {
        let envelope = encode_step_error_envelope("PAYMENT_DECLINED", Some("card"), None);
        let failure = stored_failure(child(), &envelope).expect("an envelope reads");
        assert_eq!(failure.code, "PAYMENT_DECLINED");
        assert_eq!(failure.envelope, envelope);
    }

    #[test]
    fn a_stored_value_that_is_no_error_envelope_is_a_contract_error_never_a_made_up_code() {
        assert!(matches!(
            stored_failure(child(), b"\x00null"),
            Err(BrokerError::HistoryReadContract(_))
        ));
    }
}
