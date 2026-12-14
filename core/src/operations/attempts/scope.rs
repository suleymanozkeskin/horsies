//! The attempt that a call runs for: the check of the origin of the call
//! against the run that the call names.
//!
//! An attempt write is valid from a queued attempt only. An inline step has
//! no queue entry and no output stream; the app is no attempt. Each wrong
//! origin is a defect of the caller, never a refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::value_codec::CodecRoot;

use crate::operations::{CallName, CallOrigin, QueuedAttempt};
use crate::refusal::{
    ContractDefect, DefectCause, DefectSubject, Failure, HorsiesDefect, TaskRunId,
};

/// What an attempt does that an inline step cannot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum QueuedOnly {
    /// The write of an output chunk.
    Output,
    /// The publish of a value.
    Publish,
}

impl QueuedOnly {
    const fn inline_step_defect(self) -> DefectCause {
        match self {
            Self::Output => DefectCause::AttemptOutputInInlineStep,
            Self::Publish => DefectCause::AttemptPublishInInlineStep,
        }
    }
}

fn defect_of(call: CallName, cause: DefectCause) -> Failure {
    Failure::Defect(HorsiesDefect {
        subject: DefectSubject::Call(call),
        cause,
    })
}

fn contract(call: CallName, what: ContractDefect) -> Failure {
    defect_of(call, DefectCause::ContractBroken { what })
}

/// The queued attempt (its fence and its tree root) that makes the write
/// `what` of `call` to `run`.
///
/// Errors (all defects): an inline step (its own cause), the app, or a fence
/// of another run than `run`.
pub(super) fn queued_attempt(
    call: CallName,
    origin: CallOrigin,
    what: QueuedOnly,
    run: TaskRunId,
) -> Result<QueuedAttempt, Failure> {
    match origin {
        CallOrigin::Attempt(attempt) => match attempt.fence.task_run_id == run.uuid() {
            true => Ok(attempt),
            false => Err(contract(call, ContractDefect::AttemptCallOfAnotherRun)),
        },
        CallOrigin::InlineStep(_) => Err(defect_of(call, what.inline_step_defect())),
        CallOrigin::App => Err(contract(call, ContractDefect::AttemptCallOutsideAttempt)),
    }
}

/// The task run whose values `run` names, checked against the attempt of
/// `origin`: the run of the queued attempt, or the task run of the inline
/// step.
///
/// Errors (all defects): the app, or a run other than the run of the attempt.
pub(super) fn own_run(
    call: CallName,
    origin: CallOrigin,
    run: TaskRunId,
) -> Result<TaskRunId, Failure> {
    let own = match origin {
        CallOrigin::Attempt(attempt) => TaskRunId::new(attempt.fence.task_run_id),
        CallOrigin::InlineStep(fence) => fence.step_task_run,
        CallOrigin::App => {
            return Err(contract(call, ContractDefect::AttemptCallOutsideAttempt));
        }
    };
    match own == run {
        true => Ok(run),
        false => Err(contract(call, ContractDefect::AttemptCallOfAnotherRun)),
    }
}

/// The codec root of the run tree that `origin` carries: a queued attempt
/// carries it, so a call of the attempt needs no read of the root. An inline
/// step carries none (`None`: the call reads it).
pub(super) fn carried_tree_root(origin: CallOrigin) -> Option<CodecRoot> {
    match origin {
        CallOrigin::Attempt(attempt) => Some(attempt.tree_root),
        CallOrigin::InlineStep(_) | CallOrigin::App => None,
    }
}
