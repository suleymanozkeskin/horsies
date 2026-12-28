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
use serde_json::Value;

use crate::broker::ops::list_runs::{RunForm, RunState, RunSubject};
use crate::broker::repeat::{FeedPositionText, TextFormError};
use crate::catalog::{
    PauseReason, QuarantineReason, RunEndKind, TaskRunStateCode, WorkflowRunStateCode,
};
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, QUARANTINE_DETAIL_MAXIMUM, TEXT_FORM_MAX_FEED_POSITION,
    TEXT_FORM_MAX_PAGE_CURSOR,
};
use crate::operations::commands::types::{
    AppliedByRepeat, CommandApplied, CommandCommitted, CommandEffect,
};
use crate::operations::ops::public_runs::PublicRunSummary;
use crate::operations::reads::public_state::PublicQuarantine;
use crate::operations::wire::families::sends::answers::{int2_of, raise_unreadable};
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Decimal, Int, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect, RunId, TaskRunId,
    WorkflowRunId,
};
use crate::workflow_engine::quarantine::QuarantineId;
use crate::{wire_answer, wire_answer_rw, wire_choice, wire_union, wire_union_rw};

/// The largest value of a stored `smallint` column (a registry id of a
/// retention class, a workflow version).
pub const INT2_MAXIMUM: i64 = i16::MAX as i64;

/// The largest value of a stored `integer` column (a registry id of a name, a
/// count of skipped fire times).
pub const INT4_MAXIMUM: i64 = i32::MAX as i64;

/// The largest value of a stored `bigint` column (a place, an arrival
/// number, an event seq) and of a count that a row count gives.
pub const INT8_MAXIMUM: i64 = i64::MAX;

/// States a catalog enum with `ALL` and a `const fn as_str` as a closed
/// choice of its texts: the texts and their count come from the catalog, so
/// they cannot drift from it.
macro_rules! wire_catalog_choice {
    ($ty:ty, $texts:ident) => {
        const $texts: [&str; <$ty>::ALL.len()] = {
            let mut texts = [""; <$ty>::ALL.len()];
            let mut index = 0;
            while index < texts.len() {
                texts[index] = <$ty>::ALL[index].as_str();
                index += 1;
            }
            texts
        };

        impl WireShape for $ty {
            const SHAPE: WireType = WireType::Choice(&$texts);
        }

        impl ReadWire for $ty {
            fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
                let text = from.text()?;
                <$ty>::ALL
                    .iter()
                    .copied()
                    .find(|code| code.as_str() == text)
                    .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))
            }
        }

        impl WriteWire for $ty {
            fn write(&self, _out: &mut WireOut) -> Value {
                Value::String(self.as_str().to_owned())
            }
        }
    };
}

wire_catalog_choice!(RunEndKind, RUN_END_TEXTS);
wire_catalog_choice!(TaskRunStateCode, TASK_RUN_STATE_TEXTS);
wire_catalog_choice!(WorkflowRunStateCode, WORKFLOW_RUN_STATE_TEXTS);
wire_catalog_choice!(QuarantineReason, QUARANTINE_REASON_TEXTS);
wire_catalog_choice!(PauseReason, PAUSE_REASON_TEXTS);

wire_choice!(RunForm {
    RunForm::Task => "TASK",
    RunForm::DurableFunction => "DURABLE_FUNCTION",
    RunForm::Graph => "GRAPH",
});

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

/// Raises the defect of an answer whose text form cannot be written: every
/// text form that the core reads back from its own rows fits its bound.
pub fn unwritable_text(error: &TextFormError) -> ! {
    tracing::error!(%error, "an answer holds a text form that cannot be written: {error}");
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

/// The text of a page cursor, at most [`TEXT_FORM_MAX_PAGE_CURSOR`] bytes.
/// A cursor that does not write raises the defect of an unwritable answer.
pub fn cursor_text(text: Result<String, TextFormError>) -> Text<TEXT_FORM_MAX_PAGE_CURSOR> {
    match text {
        Ok(text) => Text(text),
        Err(error) => unwritable_text(&error),
    }
}

impl WireShape for FeedPositionText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_FEED_POSITION,
    };
}

impl ReadWire for FeedPositionText {
    /// The text form of a feed position. Errors: the code of the text form
    /// refusal (malformed, another kind, a newer format, too large).
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_FEED_POSITION>::read(from)?;
        FeedPositionText::parse(&text.0)
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for FeedPositionText {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.to_text() {
            Ok(text) => Value::String(text),
            Err(error) => unwritable_text(&error),
        }
    }
}

/// A quarantine id: the decimal text of the seq of its "quarantined" event,
/// as the refusal record writes it.
impl WireShape for QuarantineId {
    const SHAPE: WireType = WireType::DecimalText {
        min: 1,
        max: INT8_MAXIMUM,
    };
}

impl ReadWire for QuarantineId {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        Decimal::<1, INT8_MAXIMUM>::read(from).map(|seq| QuarantineId::from_event_seq(seq.0))
    }
}

impl WriteWire for QuarantineId {
    fn write(&self, _out: &mut WireOut) -> Value {
        Value::String(self.event_seq().to_string())
    }
}

wire_union_rw!(RunState, "kind", {
    RunState::Task(code) => "task" { state: TaskRunStateCode = *code } => RunState::Task(state),
    RunState::Workflow(code) => "workflow" {
        state: WorkflowRunStateCode = *code,
    } => RunState::Workflow(state),
});

/// The run of a listed subject.
pub(crate) fn run_of(subject: RunSubject) -> RunId {
    match subject {
        RunSubject::TaskRun(id) => RunId::Task(TaskRunId::new(id)),
        RunSubject::WorkflowRun(id) => RunId::Workflow(WorkflowRunId::new(id)),
    }
}

/// The subject of a run id.
pub(crate) fn subject_of(run: RunId) -> RunSubject {
    match run {
        RunId::Task(id) => RunSubject::TaskRun(id.uuid()),
        RunId::Workflow(id) => RunSubject::WorkflowRun(id.uuid()),
    }
}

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

/// The count that a decimal text of a count holds.
pub(crate) fn count_of_text(count: Decimal<0, INT8_MAXIMUM>) -> u64 {
    match u64::try_from(count.0) {
        Ok(count) => count,
        Err(_) => raise_unreadable(),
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
