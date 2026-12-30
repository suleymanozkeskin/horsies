//! The end that a parent records for its child step when the child run ended
//! failed, cancelled or expired: the state of the step, and the failure that is
//! its outcome. Both engines (a graph child node and a durable child call) record
//! it the same way.

use uuid::Uuid;

use crate::broker::claims::is_undefined_table;
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_step_error_envelope, is_step_error_envelope,
};
use crate::workflow_engine::hooks::end_cause::{
    read_run_ending_event_in, run_end_cause, ResolvedEndCause,
};
use crate::workflow_engine::leaf_answer::LeafAnswer;
use crate::workflow_engine::signals::target_run::workflow_run_leaves_in;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};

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
///   `perennial_workflow_runs_outcome_by_state`) is the failure as stored.
/// - A cancelled or expired child, and a child failed by a fail command,
///   take the cause of their ending event as the code.
///
/// [`LeafAnswer::LeafGone`]: the leaf of the events, which holds that event, is gone. The
/// runs of one tree have one leaf of each table, so it is a leaf of the parent too.
///
/// Errors: [`BrokerError`] for a statement that failed;
/// [`BrokerError::ReadContract`] naming the child for a state that is
/// no failed end (8, 9, 10), a stored error that is no error envelope or does
/// not decode, a child whose leaves the parent's transaction cannot find
/// (the parent read its row there), and a child failed by its own end with no
/// stored error (its end stores its error: CHECK
/// `perennial_workflow_runs_outcome_by_state` and `perennial_end_workflow_run`).
pub(crate) async fn child_run_failure_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    child: EndedChild<'_>,
    deadline: WorkDeadline,
) -> Result<LeafAnswer<ChildRunFailure>, BrokerError> {
    let child_id = child.run.workflow_run_id;
    let end = failed_end_of(child_id, child.state)?;
    if let Some(stored) = child.stored {
        return Ok(LeafAnswer::Answered(stored_failure(child_id, stored)?));
    }
    let Some(leaves) = workflow_run_leaves_in(tx, log, child.run, deadline).await? else {
        let what = "its leaves are gone while the parent's transaction read its row";
        return Err(broken_end_of(child_id, what).into());
    };
    let read = read_run_ending_event_in(tx, log, &leaves.events, child.run, deadline);
    let event = match read.await {
        Ok(event) => event,
        // The leaf of the events is gone: the end of the child has no cause to read.
        Err(BrokerError::Statement(failure)) if is_undefined_table(&failure) => {
            return Ok(LeafAnswer::LeafGone)
        }
        Err(error) => return Err(error),
    };
    let (code, message) = match run_end_cause(child_id, end, event)? {
        ResolvedEndCause::Cancel(cause) => (cause.as_str().to_owned(), None),
        ResolvedEndCause::Deadline(cause) => (cause.as_str().to_owned(), None),
        ResolvedEndCause::FailedByCommand { issuer, reason } => {
            (issuer.failure_cause().as_str().to_owned(), Some(reason))
        }
        ResolvedEndCause::StoredError => {
            let what = "it failed by its own end and stores no error";
            return Err(broken_end_of(child_id, what).into());
        }
        // `run_end_cause` answers no cause only for a completed end.
        ResolvedEndCause::NoCause => {
            return Err(broken_end_of(child_id, "its failed end resolves to no cause").into())
        }
    };
    let envelope = encode_step_error_envelope(&code, message.as_deref(), None);
    Ok(LeafAnswer::Answered(ChildRunFailure { code, envelope }))
}

/// The end kind of a child in `state`. Pure.
///
/// Errors: the state is no failed end.
fn failed_end_of(child_id: Uuid, state: i16) -> Result<RunEndKind, ContractBreach> {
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
        | None => {
            let what = format!("its state {state} is no failed end");
            Err(broken_end_of(child_id, &what))
        }
    }
}

/// The failure that the child stores in `stored`. Pure.
///
/// Errors: `stored` is no error envelope.
fn stored_failure(child_id: Uuid, stored: &[u8]) -> Result<ChildRunFailure, ContractBreach> {
    if !is_step_error_envelope(stored) {
        return Err(broken_end_of(
            child_id,
            "its stored error is no error envelope",
        ));
    }
    let decoded = decode_step_error_envelope(stored).map_err(|cause| {
        let error = format!("the stored error of the child workflow run {child_id}");
        ContractBreach::does_not_decode(error, cause)
    })?;
    Ok(ChildRunFailure {
        code: decoded.code,
        envelope: stored.to_vec(),
    })
}

/// The breach of the child `child_id`, whose end gives no failure to record for
/// `what`. Pure.
fn broken_end_of(child_id: Uuid, what: &str) -> ContractBreach {
    ContractBreach::impossible(
        format!("the end of the child workflow run {child_id}"),
        what,
    )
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
            let refused = failed_end_of(child(), state).expect_err("no failed end");
            assert_eq!(
                refused.to_string(),
                format!(
                    "the end of the child workflow run {} breaks its contract: its state {state} \
                     is no failed end",
                    child()
                )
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
        let refused = stored_failure(child(), b"\x00null").expect_err("no error envelope");
        assert!(
            refused.to_string().contains(&child().to_string()),
            "{refused}"
        );
    }
}
