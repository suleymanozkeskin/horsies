//! What a refusal is about: the call, and the run or the registered name
//! that the call targets.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::operations::CallName;
use crate::refusal::ids::RunId;

/// Why a text is not a registered name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RegisteredNameRefused {
    /// The text is empty.
    #[error("a registered name is at least 1 byte")]
    Empty,
    /// The text is longer than a registered name.
    #[error(
        "a registered name is at most {DEFINITION_NAME_MAX_BYTES} bytes; the text has {given}"
    )]
    AboveMaximum { given: usize },
}

/// The name of a task, a workflow, a schedule, a queue, a run limit or a
/// signal: 1 to [`DEFINITION_NAME_MAX_BYTES`] bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RegisteredName(String);

impl RegisteredName {
    /// The registered name `text`.
    ///
    /// Errors: [`RegisteredNameRefused`] for an empty text or a text above
    /// the bound.
    pub fn new(text: String) -> Result<Self, RegisteredNameRefused> {
        match text.len() {
            0 => Err(RegisteredNameRefused::Empty),
            given if given > DEFINITION_NAME_MAX_BYTES => {
                Err(RegisteredNameRefused::AboveMaximum { given })
            }
            _ => Ok(Self(text)),
        }
    }

    /// The name text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a registered name names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NameKind {
    Task,
    Workflow,
    Schedule,
    Queue,
    RunLimit,
}

/// A target that a call names by its registered name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NamedTarget {
    pub kind: NameKind,
    pub name: RegisteredName,
}

/// What a call targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubjectTarget {
    /// The call names no target.
    NoTarget,
    /// The call targets one run.
    Run(RunId),
    /// The call targets a registered name.
    Named(NamedTarget),
}

/// What was refused: the call and its target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalSubject {
    pub call: CallName,
    pub target: SubjectTarget,
}
