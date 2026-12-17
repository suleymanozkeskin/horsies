//! The text forms of the lost calls that `app.repeat` repairs.
//!
//! Every lost call that creates runs or sends a signal keeps its request in
//! the `OutcomeUnknown` text form. The form holds one subtag byte
//! ([`LostCallSubtag`]) and the request of the call. The four subtags of the
//! sends and the starts are encoded in `broker::repeat`; the others have a
//! module here, one for each subtag.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod convert;
pub mod signal;
pub mod signal_or_start;
pub mod task_rerun;
pub mod workflow_rerun;

// The text forms of the ids, positions, tokens and cursors of v9 (`to_text`,
// `parse`), and the error of a text form.
pub use crate::broker::repeat::{
    ChangeTokenText, DeferredCallText, FeedPositionText, FeedPositionWithin, PageCursorText,
    QuarantineIdText, TaskRunIdText, TextFormError, TextFormKind, WorkerIdText, WorkflowRunIdText,
    TEXT_FORM_FORMAT_VERSION,
};

use crate::broker::repeat::{
    decode_text_form, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch,
};
use crate::refusal::{TaskRunId, WorkflowRunId};
use signal::OutcomeUnknownSignal;
use signal_or_start::OutcomeUnknownSignalOrStart;
use task_rerun::OutcomeUnknownTaskRerun;
use workflow_rerun::LostWorkflowRerun;

/// The operation that a lost call text holds: the first byte of its payload.
/// Closed: a new repeatable operation is a new subtag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LostCallSubtag {
    TaskSend,
    TaskSendBatch,
    WorkflowStart,
    WorkflowStartBatch,
    Signal,
    SignalOrStart,
    TaskRerun,
    WorkflowRerun,
}

impl LostCallSubtag {
    /// Every subtag, in the order of its byte.
    pub const ALL: [Self; 8] = [
        Self::TaskSend,
        Self::TaskSendBatch,
        Self::WorkflowStart,
        Self::WorkflowStartBatch,
        Self::Signal,
        Self::SignalOrStart,
        Self::TaskRerun,
        Self::WorkflowRerun,
    ];

    /// The byte of the subtag in the payload.
    pub const fn byte(self) -> u8 {
        match self {
            Self::TaskSend => 1,
            Self::TaskSendBatch => 2,
            Self::WorkflowStart => 3,
            Self::WorkflowStartBatch => 4,
            Self::Signal => 5,
            Self::SignalOrStart => 6,
            Self::TaskRerun => 7,
            Self::WorkflowRerun => 8,
        }
    }

    /// The subtag of `byte`, or `None` for a byte that no subtag has.
    pub const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::TaskSend),
            2 => Some(Self::TaskSendBatch),
            3 => Some(Self::WorkflowStart),
            4 => Some(Self::WorkflowStartBatch),
            5 => Some(Self::Signal),
            6 => Some(Self::SignalOrStart),
            7 => Some(Self::TaskRerun),
            8 => Some(Self::WorkflowRerun),
            _ => None,
        }
    }
}

/// The subtag of the lost call text `text`: the operation that `app.repeat`
/// runs again. Reads one byte after the checks of the text form (its prefix,
/// its byte cap and its checksum).
///
/// Errors: [`TextFormError`] for a text that is not a well-formed
/// `OutcomeUnknown` text form, or whose first payload byte is no subtag.
pub fn subtag_of_text(text: &str) -> Result<LostCallSubtag, TextFormError> {
    let payload = decode_text_form(TextFormKind::OutcomeUnknown, text)?;
    payload
        .first()
        .copied()
        .and_then(LostCallSubtag::from_byte)
        .ok_or(TextFormError::Malformed {
            expected: TextFormKind::OutcomeUnknown,
            reason: "unknown OutcomeUnknown operation tag",
        })
}

/// The runs that a lost call names: the runs that its first copy created or
/// the run that it signaled. Closed: a lost call names task runs or workflow
/// runs, never both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LostCallRuns {
    /// The task runs of a send, a batch or a rerun, in call order.
    Task(Vec<TaskRunId>),
    /// The workflow runs of a start, a batch, a rerun or a signal or start
    /// (its start's run), or the run that a signal named, in call order.
    Workflow(Vec<WorkflowRunId>),
}

/// The runs that the lost call text `text` names. Pure: reads the text only.
///
/// Errors: [`TextFormError`] for a text that is not a well-formed
/// `OutcomeUnknown` text form of one of the eight subtags, or a rerun text
/// that holds no new run id.
pub fn runs_of_text(text: &str) -> Result<LostCallRuns, TextFormError> {
    let workflow = |ids: Vec<uuid::Uuid>| {
        Ok(LostCallRuns::Workflow(
            ids.into_iter().map(WorkflowRunId::new).collect(),
        ))
    };
    let task = |ids: Vec<uuid::Uuid>| {
        Ok(LostCallRuns::Task(
            ids.into_iter().map(TaskRunId::new).collect(),
        ))
    };
    match subtag_of_text(text)? {
        LostCallSubtag::TaskSend => {
            task(vec![OutcomeUnknownTaskSend::parse(text)?.send.task_run_id])
        }
        LostCallSubtag::TaskSendBatch => task(
            OutcomeUnknownTaskSendBatch::parse(text)?
                .batch
                .items
                .iter()
                .map(|item| item.task_run_id)
                .collect(),
        ),
        LostCallSubtag::WorkflowStart => workflow(vec![
            OutcomeUnknownWorkflowStart::parse(text)?
                .start
                .workflow_run_id,
        ]),
        LostCallSubtag::WorkflowStartBatch => workflow(
            OutcomeUnknownWorkflowStartBatch::parse(text)?
                .batch
                .items
                .iter()
                .map(|item| item.workflow_run_id)
                .collect(),
        ),
        LostCallSubtag::Signal => workflow(vec![
            OutcomeUnknownSignal::parse(text)?
                .signal
                .target()
                .workflow_run_id,
        ]),
        LostCallSubtag::SignalOrStart => workflow(vec![
            OutcomeUnknownSignalOrStart::parse(text)?
                .start
                .workflow_run_id,
        ]),
        LostCallSubtag::TaskRerun => {
            let request = OutcomeUnknownTaskRerun::parse(text)?.request;
            match request.new_task_run_id.or(request.command_id) {
                Some(run) => task(vec![run]),
                None => Err(TextFormError::Malformed {
                    expected: TextFormKind::OutcomeUnknown,
                    reason: "a lost task rerun text holds no new run id",
                }),
            }
        }
        LostCallSubtag::WorkflowRerun => {
            workflow(vec![LostWorkflowRerun::parse(text)?.request.command_id])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LostCallSubtag;

    #[test]
    fn each_subtag_has_its_own_byte_and_reads_back() {
        for subtag in LostCallSubtag::ALL {
            assert_eq!(LostCallSubtag::from_byte(subtag.byte()), Some(subtag));
        }
        let mut bytes: Vec<u8> = LostCallSubtag::ALL.iter().map(|s| s.byte()).collect();
        bytes.dedup();
        assert_eq!(bytes.len(), LostCallSubtag::ALL.len());
    }

    #[test]
    fn a_byte_without_a_subtag_reads_as_none() {
        assert_eq!(LostCallSubtag::from_byte(0), None);
        assert_eq!(LostCallSubtag::from_byte(9), None);
    }
}

#[cfg(test)]
mod runs_tests;
