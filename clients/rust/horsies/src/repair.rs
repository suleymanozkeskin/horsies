//! How the answer of a repeat becomes the success value of the lost call.
//!
//! A call that may answer `OutcomeUnknown<S>` knows `S`. It gives the refusal map a [`Repair`] for it. `repeat` runs
//! the lost call again through the core and hands the answer of the first call to the repair.

use std::sync::Arc;

use horsies_core::operations::repeat::{FirstCall, RepeatAnswer, RepeatedAnswer};

use crate::results::CallName;
use crate::runs::{
    CommandApplied, EndRequestRecorded, MaxOpenChanged, Repaired, VersionMoveRecorded,
};

/// The conversion of the answer of a repeat to the success value `S`.
pub(crate) struct Repair<S>(Arc<dyn Fn(RepeatedAnswer) -> S + Send + Sync>);

impl<S> Clone for Repair<S> {
    fn clone(&self) -> Self {
        Repair(Arc::clone(&self.0))
    }
}

impl<S> Repair<S> {
    pub(crate) fn new(convert: impl Fn(RepeatedAnswer) -> S + Send + Sync + 'static) -> Repair<S> {
        Repair(Arc::new(convert))
    }

    /// The repaired value of the answer of a repeat.
    pub(crate) fn repaired(&self, answer: RepeatAnswer) -> Repaired<S> {
        Repaired {
            answer: (self.0)(answer.answer),
            first_call_committed: matches!(answer.first_call, FirstCall::Committed),
        }
    }
}

fn unexpected(call: CallName, answer: &RepeatedAnswer) -> ! {
    crate::link::defect(
        format!("{call:?}"),
        format!("the repeat of the lost call answered another call: {answer:?}"),
    )
}

/// A command that answers `CommandApplied`.
pub(crate) fn applied(call: CallName) -> Repair<CommandApplied> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::CancelTaskRun(applied)
        | RepeatedAnswer::CancelWorkflowRun(applied)
        | RepeatedAnswer::PauseWorkflowRun(applied)
        | RepeatedAnswer::ResumeWorkflowRun(applied)
        | RepeatedAnswer::UnblockWorkflowRun(applied)
        | RepeatedAnswer::FailWorkflowRun(applied)
        | RepeatedAnswer::PauseQueue(applied)
        | RepeatedAnswer::ResumeQueue(applied)
        | RepeatedAnswer::ChangeSchedule(applied)
        | RepeatedAnswer::RemoveSchedule(applied)
        | RepeatedAnswer::PauseSchedule(applied)
        | RepeatedAnswer::ResumeSchedule(applied)
        | RepeatedAnswer::DrainWorker(applied) => CommandApplied {
            applied_at: applied.applied_at,
        },
        other => unexpected(call, &other),
    })
}

pub(crate) fn end_request(call: CallName) -> Repair<EndRequestRecorded> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::RequestWorkflowEnd(recorded) => EndRequestRecorded {
            window_ends_at: recorded.window_ends_at,
            earlier_request_kept: recorded.earlier_request_kept,
        },
        other => unexpected(call, &other),
    })
}

pub(crate) fn version_move(call: CallName) -> Repair<VersionMoveRecorded> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::MoveWorkflowToVersion(recorded) => VersionMoveRecorded {
            version: recorded.version.get(),
        },
        other => unexpected(call, &other),
    })
}

pub(crate) fn max_open_changed(call: CallName) -> Repair<MaxOpenChanged> {
    Repair::new(move |answer| match answer {
        RepeatedAnswer::SetMaxOpen(changed) => MaxOpenChanged {
            max_open: changed.max_open.get(),
            holders_above: crate::wire::count_u32(call, "holders_above", changed.holders_above),
        },
        other => unexpected(call, &other),
    })
}
