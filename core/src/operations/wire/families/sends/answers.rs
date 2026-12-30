//! The answers of the sends, the starts, the reruns and the signals on the
//! wire. Each record mirrors the answer of the core one member for one field;
//! an enum is a tagged union whose member `kind` names the variant.
//!
//! v9 reads them as `Sent` and `Started` (`run`, `replayed`), `BatchSent`,
//! `Repaired` (the `copy` of a repeat), `SignalSent` and `SignaledOrStarted`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::sends::workflow_start::{Answered, CopyOutcome};
use perennial_core_store::history::rerun::WorkflowRerunAnswer;

use perennial_core_model::{unit_union, wire_answer, wire_answer_rw, wire_union};
use perennial_core_store::workflow_engine::start_statement::{
    StartWorkflowAnswer, StartWorkflowBatchAnswer,
};

unit_union!(CopyOutcome, {
    CopyOutcome::FirstCopy => "first_copy",
    CopyOutcome::FirstCallHadCommitted => "first_call_had_committed",
    CopyOutcome::RepeatCommittedIt => "repeat_committed_it",
});

wire_answer_rw!(Answered<StartWorkflowAnswer> {
    answer: StartWorkflowAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });

wire_answer_rw!(Answered<StartWorkflowBatchAnswer> {
    answer: StartWorkflowBatchAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });

wire_answer_rw!(Answered<WorkflowRerunAnswer> {
    answer: WorkflowRerunAnswer = |answered| answered.answer.clone(),
    copy: CopyOutcome = |answered| answered.copy,
} reads Answered { answer, copy });
