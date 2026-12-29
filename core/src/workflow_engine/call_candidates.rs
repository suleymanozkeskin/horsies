//! The definitions that the code of one step or child call can start, as the
//! call declares them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The definitions that the code of one step or child call can start, as the
/// call itself declares them (`among`). Not recorded, and no part of the
/// identity of a step: a changed list is no journal mismatch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum CallCandidates {
    /// The call declares no list: only the version's `step_definitions` hold.
    #[default]
    NotDeclared,
    /// The names of the definitions that the call can start.
    Among(Vec<String>),
}

impl CallCandidates {
    /// Whether the call can start the definition `name`. Pure.
    pub(crate) fn hold(&self, name: &str) -> bool {
        match self {
            Self::NotDeclared => true,
            Self::Among(names) => names.iter().any(|candidate| candidate == name),
        }
    }
}
