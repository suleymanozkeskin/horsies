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

use serde::{Deserialize, Serialize};

use crate::catalog::InvalidCallCode;
use crate::core::call_name::CallName;
use crate::core::defaults::DEFINITION_NAME_MAX_BYTES;
use crate::refusal::ids::RunId;
use crate::refusal::TextHasNul;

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
    /// The text has a NUL character.
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl RegisteredNameRefused {
    /// The `InvalidCall` code of the refusal: `NAME_INVALID` for the length,
    /// `TEXT_HAS_NUL` for a NUL character. Pure.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        match self {
            Self::Empty | Self::AboveMaximum { .. } => InvalidCallCode::NameInvalid,
            Self::HasNul(refused) => refused.invalid_call(),
        }
    }
}

/// The name of a task, a workflow, a schedule, a queue, a run limit or a
/// signal: 1 to [`DEFINITION_NAME_MAX_BYTES`] bytes. Its stored text form is
/// the name text; reading it applies the bounds of [`RegisteredName::new`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RegisteredName(String);

impl TryFrom<String> for RegisteredName {
    type Error = RegisteredNameRefused;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        Self::new(text)
    }
}

impl From<RegisteredName> for String {
    fn from(name: RegisteredName) -> Self {
        name.0
    }
}

impl std::borrow::Borrow<str> for RegisteredName {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl RegisteredName {
    /// Checks the bounds and NUL rules of a registered name without allocating.
    ///
    /// Errors: [`RegisteredNameRefused`] for an empty text, a text above the
    /// bound, or a text with a NUL character.
    pub fn check(text: &str) -> Result<(), RegisteredNameRefused> {
        match text.len() {
            0 => Err(RegisteredNameRefused::Empty),
            given if given > DEFINITION_NAME_MAX_BYTES => {
                Err(RegisteredNameRefused::AboveMaximum { given })
            }
            _ => match TextHasNul::check(text) {
                Ok(()) => Ok(()),
                Err(refused) => Err(RegisteredNameRefused::HasNul(refused)),
            },
        }
    }

    /// The registered name `text`.
    ///
    /// Errors: [`RegisteredNameRefused`] for an empty text, a text above the
    /// bound, or a text with a NUL character.
    pub fn new(text: String) -> Result<Self, RegisteredNameRefused> {
        Self::check(&text)?;
        Ok(Self(text))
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

/// The schema versions carried as the target of a schema refusal
/// (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`,
/// `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`, or `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaVersions {
    /// Highest schema version recorded in the database ledger.
    pub found: i64,
    /// Schema version of this build.
    pub build: i64,
    /// Oldest build schema version served by the database (or required by the
    /// blocked migration); `None` when the database is older than this build.
    pub oldest_served: Option<i64>,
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
    /// The refusal is a schema version refusal and carries the version numbers.
    SchemaVersions(SchemaVersions),
}

impl SubjectTarget {
    /// The target of a call on the registered name `name` of `kind`.
    pub fn named(kind: NameKind, name: &RegisteredName) -> Self {
        Self::Named(NamedTarget {
            kind,
            name: name.clone(),
        })
    }
}

/// What was refused: the call and its target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalSubject {
    pub call: CallName,
    pub target: SubjectTarget,
}
