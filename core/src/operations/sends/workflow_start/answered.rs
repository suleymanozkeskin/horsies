//! The answer of a start or a rerun, with how this copy of the call ran.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// How the copy of the call that answered relates to the first call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyOutcome {
    /// The first copy of the call ran and answered.
    FirstCopy,
    /// A repeat found that the first call had committed, and answered its
    /// stored answer.
    FirstCallHadCommitted,
    /// A repeat applied the call now: the first call had not committed.
    RepeatCommittedIt,
}

/// The answer `answer` of a call and the copy that gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answered<A> {
    pub answer: A,
    pub copy: CopyOutcome,
}

impl<A> Answered<A> {
    /// The answer of the first copy.
    pub fn first_copy(answer: A) -> Self {
        Self {
            answer,
            copy: CopyOutcome::FirstCopy,
        }
    }

    /// The answer of a repeat; `first_call_committed` says whether the first
    /// call had committed.
    pub fn repeated(answer: A, first_call_committed: bool) -> Self {
        let copy = match first_call_committed {
            true => CopyOutcome::FirstCallHadCommitted,
            false => CopyOutcome::RepeatCommittedIt,
        };
        Self { answer, copy }
    }
}
