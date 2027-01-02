//! The answers of `run_for_key` and `call_answer` on the wire, and the
//! held call record that the calls in a caller's transaction answer.
//!
//! v9 reads them as `KeyedRun` and `NoKeyRow`; `CallNotCommittedYet`,
//! `CallNotYetApplied`, `CallNotCommitted` and the applied answer of the
//! call; and `DeferredCall` (its text form and the facts it holds).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::broker::outbox::AppliedCommandOutcome;

use crate::operations::sends::keyed::CallAnswerState;

use perennial_core_model::wire::write::WriteWire;

use perennial_core_model::wire_union_rw;

wire_union_rw!(CallAnswerState, "kind", {
    CallAnswerState::Applied(outcome) => "applied" {
        outcome: AppliedCommandOutcome = outcome.clone(),
    } => CallAnswerState::Applied(outcome),
    CallAnswerState::NotYetApplied => "not_yet_applied" {} => CallAnswerState::NotYetApplied,
    CallAnswerState::NotCommittedYet => "not_committed_yet" {} => CallAnswerState::NotCommittedYet,
    CallAnswerState::NotCommitted => "not_committed" {} => CallAnswerState::NotCommitted,
});
