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

use crate::broker::repeat::decode_text_form;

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
