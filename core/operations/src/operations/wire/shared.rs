//! The wire form of core answers that more than one family answers: the
//! answer of a command (also `ops.drain_worker`), a listed run (also
//! `ops.list_runs`), a feed position (also the feed calls), the states and
//! ends of runs, and a quarantine.
//!
//! Each type states its shape once here, on the core type itself, so two
//! families cannot write one fact in two forms.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
pub use perennial_core_model::wire::forms::shared::INT8_MAXIMUM;
pub use perennial_core_store::broker::wire_forms::shared::{
    cursor_text, INT2_MAXIMUM, INT4_MAXIMUM,
};
use perennial_core_store::broker::wire_forms::shared::{run_of, subject_of};

use perennial_core_model::catalog::{
    PauseReason, QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunStateCode,
};
use perennial_core_model::core::defaults::{DEFINITION_NAME_MAX_BYTES, QUARANTINE_DETAIL_MAXIMUM};
use perennial_core_store::broker::ops::list_runs::{RunForm, RunState};
use perennial_core_store::broker::public_state::PublicQuarantine;

use crate::operations::commands::types::{
    AppliedByRepeat, CommandApplied, CommandCommitted, CommandEffect,
};
use crate::operations::ops::public_runs::PublicRunSummary;
use perennial_core_store::broker::wire_forms::sends_answers::int2_of;

use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, RunId,
};
use perennial_core_model::wire::read::ShapeCause;
use perennial_core_model::wire::scalars::{Decimal, Int, Text};
use perennial_core_model::wire::shape::{WireShape, WireType};

use perennial_core_model::{wire_answer, wire_answer_rw, wire_choice, wire_union, wire_union_rw};

wire_choice!(CommandEffect {
    CommandEffect::Applied => "APPLIED",
    CommandEffect::AlreadyApplied => "ALREADY_APPLIED",
    CommandEffect::AlreadyInTargetState => "ALREADY_IN_TARGET_STATE",
});

wire_choice!(AppliedByRepeat {
    AppliedByRepeat::ThisCall => "APPLIED",
    AppliedByRepeat::FirstCopyFound => "ALREADY_APPLIED",
});

wire_union_rw!(CommandApplied, "kind", {
    CommandApplied::Applied { applied_at, repeat } => "applied" {
        applied_at: DateTime<Utc> = *applied_at,
        effect: AppliedByRepeat = *repeat,
    } => CommandApplied::Applied { applied_at, repeat: effect },
    CommandApplied::AlreadyInTargetState => "already_in_target_state" {}
        => CommandApplied::AlreadyInTargetState,
});

wire_answer_rw!(CommandCommitted {
    applied_at: DateTime<Utc> = |answer| answer.applied_at,
    effect: AppliedByRepeat = |answer| answer.repeat,
} reads CommandCommitted {
    applied_at,
    repeat: effect,
});

wire_answer_rw!(PublicRunSummary {
    run: RunId = |summary| run_of(summary.subject),
    form: RunForm = |summary| summary.form,
    pause_reason: Option<PauseReason> = |summary| summary.pause_reason,
    retention_class_id: Int<1, INT2_MAXIMUM> = |summary| Int(i64::from(summary.retention_class_id)),
    name: Text<DEFINITION_NAME_MAX_BYTES> = |summary| Text(summary.name.clone()),
    workflow_version: Option<Int<1, INT2_MAXIMUM>> =
        |summary| summary.workflow_version.map(|version| Int(i64::from(version))),
    state: RunState = |summary| summary.state,
    sent_at: DateTime<Utc> = |summary| summary.sent_at,
    end: Option<RunEndKind> = |summary| summary.end,
    quarantine: Option<PublicQuarantine> = |summary| summary.quarantine.clone(),
} reads PublicRunSummary {
    subject: subject_of(run),
    form,
    pause_reason,
    retention_class_id: int2_of(retention_class_id),
    name: name.0,
    workflow_version: workflow_version.map(int2_of),
    state,
    sent_at,
    end,
    quarantine,
});

/// A count that a row count gives, as decimal text: the type can pass
/// `2^53 - 1`. A count above the `bigint` range raises the defect of an
/// unwritable answer.
pub fn count_text(count: u64) -> Decimal<0, INT8_MAXIMUM> {
    match i64::try_from(count) {
        Ok(count) => Decimal(count),
        Err(_) => {
            tracing::error!(count, "a count of an answer is above the bigint range");
            PerennialDefect {
                subject: DefectSubject::Component(CoreComponent::Dispatch),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::WireAnswerNotWritable,
                },
            }
            .raise()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The texts that a client accepts for `T`.
    fn accepted<T: WireShape>() -> &'static [&'static str] {
        let WireType::Choice(texts) = T::SHAPE else {
            panic!("a catalog enum is a closed choice");
        };
        texts
    }

    /// A client refuses an answer with a text outside its choice, so a run in a
    /// state that the choice lacks could not be read at all.
    #[test]
    fn a_client_accepts_every_code_that_an_answer_can_hold() {
        assert_eq!(
            accepted::<RunEndKind>(),
            RunEndKind::ALL.map(|code| code.as_str())
        );
        assert_eq!(
            accepted::<TaskRunStateCode>(),
            TaskRunStateCode::ALL.map(|code| code.as_str())
        );
        assert_eq!(
            accepted::<WorkflowRunStateCode>(),
            WorkflowRunStateCode::ALL.map(|code| code.as_str())
        );
        assert_eq!(
            accepted::<QuarantineReason>(),
            QuarantineReason::ALL.map(|code| code.as_str())
        );
        assert_eq!(
            accepted::<PauseReason>(),
            PauseReason::ALL.map(|code| code.as_str())
        );
    }
}
