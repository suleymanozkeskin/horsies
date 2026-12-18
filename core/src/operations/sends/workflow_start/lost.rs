//! The record of a lost workflow start or start batch, and the refusals of the
//! steps that run before a start is dispatched.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::registries::WorkflowForm;
use crate::broker::repeat::{
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch, RepeatOutcome, TextFormError,
};
use crate::catalog::InvalidCallCode;
use crate::operations::{CallName, LostCallKeying, LostCallRecord, LostCallText};
use crate::refusal::{
    BoundedRunIds, CallField, Failure, NonEmptyRunIds, RefusalKind, RunId, RunsToReconcile,
    WorkflowRunId,
};
use crate::workflow_engine::start::{PreparedWorkflowStart, PreparedWorkflowStartBatch};

/// The workflow run ids of the starts, in item order.
fn run_ids_of(starts: &[PreparedWorkflowStart]) -> Vec<RunId> {
    starts
        .iter()
        .map(|start| RunId::Workflow(WorkflowRunId::new(start.workflow_run_id)))
        .collect()
}

/// The failure of a lost call text that cannot be written.
fn text_failure(error: &TextFormError) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: error.invalid_call_code(),
            field: CallField::Input,
        },
        &error.to_string(),
    )
}

/// The lost call record of one prepared start.
///
/// Errors: an invalid-call failure when the text form of the start is over its
/// size bound.
pub(crate) fn start_record(
    start: &PreparedWorkflowStart,
    form: WorkflowForm,
) -> Result<LostCallRecord, Failure> {
    let text = OutcomeUnknownWorkflowStart {
        start: start.clone(),
        form,
    }
    .to_text()
    .map_err(|error| text_failure(&error))?;
    record_of(CallName::Start, std::slice::from_ref(start), text)
}

/// The lost call record of one prepared start batch.
///
/// Errors: as [`start_record`].
pub(crate) fn batch_record(
    batch: &PreparedWorkflowStartBatch,
    form: WorkflowForm,
) -> Result<LostCallRecord, Failure> {
    let text = OutcomeUnknownWorkflowStartBatch {
        batch: batch.clone(),
        form,
    }
    .to_text()
    .map_err(|error| text_failure(&error))?;
    record_of(CallName::StartBatch, &batch.items, text)
}

fn record_of(
    call: CallName,
    starts: &[PreparedWorkflowStart],
    text: String,
) -> Result<LostCallRecord, Failure> {
    let text = LostCallText::new(text).map_err(|refused| {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextSizeOutOfRange,
                field: CallField::Input,
            },
            &refused.to_string(),
        )
    })?;
    let ids = BoundedRunIds::new(run_ids_of(starts)).map_err(|refused| {
        Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::CountOutOfRange,
                field: CallField::Items,
            },
            &refused.to_string(),
        )
    })?;
    let keying = LostCallKeying::of_once_keys(starts.iter().map(|start| &start.once));
    Ok(LostCallRecord::new(call, ids, text, keying))
}

/// The answer of a repeat of a call whose record is `record`, as the answer of
/// the call, or the failure that the repeat answers.
pub(crate) fn repeat_answer<A>(
    outcome: RepeatOutcome<A>,
    record: &LostCallRecord,
) -> Result<(A, bool), Failure> {
    match outcome {
        RepeatOutcome::Repaired {
            first_call_committed,
            answer,
        } => Ok((answer, first_call_committed)),
        RepeatOutcome::RefusedFirstCallNotCommitted { .. } => Err(Failure::refused(
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
            "the first call did not commit, and its id window is closed",
        )),
        RepeatOutcome::OutcomeUnknowable { .. } => {
            let run_ids = NonEmptyRunIds::new(record.new_runs().ids().to_vec()).map_err(|_| {
                crate::refusal::convert::database::defect(
                    crate::refusal::DefectCause::ContractBroken {
                        what: crate::refusal::ContractDefect::RepeatRecordHasNoRun,
                    },
                    crate::refusal::CoreComponent::Conversion,
                )
            })?;
            Err(Failure::refused(
                RefusalKind::OutcomeUnknowable {
                    run_ids: RunsToReconcile::Runs(run_ids),
                },
                "retention removed the record that proves whether the first call committed",
            ))
        }
    }
}
