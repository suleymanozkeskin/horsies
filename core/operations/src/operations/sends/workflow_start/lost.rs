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

use crate::operations::{CallName, LostCallKeying, LostCallRecord, LostCallText};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::{CheckedTextForm, TextFormError};
use perennial_core_model::refusal::{
    BoundedRunIds, CallField, Failure, NonEmptyRunIds, RefusalKind, RunId, RunsToReconcile,
    WorkflowRunId,
};
use perennial_core_store::broker::repeat::{
    LeftOutOptions, NotCommittedCause, OutcomeUnknownWorkflowStart,
    OutcomeUnknownWorkflowStartBatch, RepeatOutcome, NOT_COMMITTED_AND_OPTIONS_DIFFER,
};
use perennial_core_store::workflow_engine::start::{
    PreparedWorkflowStart, PreparedWorkflowStartBatch,
};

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

/// The lost call record of one prepared start. `class` says whether its retention
/// class was remembered and not compared.
///
/// Errors: an invalid-call failure when the text form of the start is over its
/// size bound.
pub(crate) fn start_record(
    start: &PreparedWorkflowStart,
    form: WorkflowForm,
    class: LeftOutOptions,
) -> Result<LostCallRecord, Failure> {
    let text = OutcomeUnknownWorkflowStart::checked_text_of(start, form, class)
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
    let text = OutcomeUnknownWorkflowStartBatch::checked_text_of(batch, form)
        .map_err(|error| text_failure(&error))?;
    record_of(CallName::StartBatch, &batch.items, text)
}

fn record_of(
    call: CallName,
    starts: &[PreparedWorkflowStart],
    text: CheckedTextForm,
) -> Result<LostCallRecord, Failure> {
    let text = LostCallText::of_checked(text);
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
        RepeatOutcome::RefusedFirstCallNotCommitted { cause } => Err(Failure::refused(
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
            match cause {
                NotCommittedCause::RangeClosed { .. } => {
                    "the first call did not commit, and its id window is closed"
                }
                NotCommittedCause::OptionsOfDefinitionDiffer => NOT_COMMITTED_AND_OPTIONS_DIFFER,
            },
        )),
        RepeatOutcome::OutcomeUnknowable { .. } => {
            let run_ids = NonEmptyRunIds::new(record.new_runs().ids().to_vec()).map_err(|_| {
                crate::client_calls::refusal_of::database::defect(
                    perennial_core_model::refusal::DefectCause::ContractBroken {
                        what: perennial_core_model::refusal::ContractDefect::RepeatRecordHasNoRun,
                    },
                    perennial_core_model::refusal::CoreComponent::Conversion,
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
